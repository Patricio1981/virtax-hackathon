//! rqlite, asked over virtax's own channel into each machine.
//!
//! No port of the group is opened to the outside, and a node cut off from its network can still be
//! asked.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_stream::StreamExt;
use virtax::{Client, TunnelTo};

use crate::host::{Failure, Result};

const PORT: u16 = 4001;

/// Who leads, as one node sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Leadership {
    pub leader: String,
    pub term: u64,
}

/// How a write is asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Answered once a majority has it.
    Normal,
    /// Answered before it is stored: rqlite's documentation says that a crash may lose it.
    Queued,
}

/// What a check asks of the database in a group, one machine at a time.
#[allow(async_fn_in_trait)]
pub trait Database {
    async fn leadership(&self, machine: &str) -> Result<Leadership>;
    async fn create_table(&self, machine: &str) -> Result<()>;
    /// Writes a row. An error means only that nothing was promised: the row may be there or not.
    async fn write(&self, machine: &str, id: u64, value: &str, mode: Mode) -> Result<()>;
    /// Every row, read through the leader and a majority, whichever machine is asked.
    async fn rows(&self, machine: &str) -> Result<Vec<(u64, String)>>;
    /// Every row this machine has itself, whatever the others have.
    async fn own_rows(&self, machine: &str) -> Result<Vec<(u64, String)>>;
}

pub struct Rqlite {
    pub client: Client,
    /// How long an answer is waited for.
    pub patience: Duration,
}

impl Database for Rqlite {
    async fn leadership(&self, machine: &str) -> Result<Leadership> {
        leadership(&self.ask(machine, "GET", "/status", None).await?)
    }

    async fn create_table(&self, machine: &str) -> Result<()> {
        let table = "CREATE TABLE promises (id INTEGER NOT NULL, value TEXT NOT NULL)";
        let answer = self
            .ask(machine, "POST", "/db/execute", Some(json!([table])))
            .await?;
        written(&answer, Mode::Normal)
    }

    async fn write(&self, machine: &str, id: u64, value: &str, mode: Mode) -> Result<()> {
        let path = match mode {
            Mode::Normal => "/db/execute",
            Mode::Queued => "/db/execute?queue",
        };
        let body = json!([["INSERT INTO promises (id, value) VALUES (?, ?)", id, value]]);
        written(&self.ask(machine, "POST", path, Some(body)).await?, mode)
    }

    async fn rows(&self, machine: &str) -> Result<Vec<(u64, String)>> {
        self.read(machine, "strong").await
    }

    async fn own_rows(&self, machine: &str) -> Result<Vec<(u64, String)>> {
        self.read(machine, "none").await
    }
}

impl Rqlite {
    /// Reads every row at one of rqlite's levels of consistency.
    async fn read(&self, machine: &str, level: &str) -> Result<Vec<(u64, String)>> {
        let path = format!("/db/query?level={level}");
        let body = json!(["SELECT id, value FROM promises ORDER BY id, value"]);
        rows(&self.ask(machine, "POST", &path, Some(body)).await?)
    }

    async fn ask(
        &self,
        machine: &str,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value> {
        let asked = self.exchange(machine, request(method, path, body));
        let late = |_| {
            let patience = self.patience;
            Failure(format!("{method} {path} was not answered in {patience:?}"))
        };
        parse(
            &tokio::time::timeout(self.patience, asked)
                .await
                .map_err(late)??,
        )
    }

    async fn exchange(&self, machine: &str, request: Vec<u8>) -> Result<Vec<u8>> {
        let to = TunnelTo::Port {
            port: PORT,
            address: None,
        };
        // The sending side stays open: a server that sees it end takes the caller for gone and may
        // drop the request.
        let sent = tokio_stream::once(request).chain(tokio_stream::pending());
        let mut came = self.client.machine(machine).tunnel(to, sent).await?;
        let mut answer = Vec::new();
        while let Some(bytes) = came.next().await {
            answer.extend(bytes?);
        }
        Ok(answer)
    }
}

/// HTTP/1.0, so that the answer comes whole and ends with the connection.
fn request(method: &str, path: &str, body: Option<Value>) -> Vec<u8> {
    let body = body.map(|body| body.to_string()).unwrap_or_default();
    format!(
        "{method} {path} HTTP/1.0\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

fn parse(answer: &[u8]) -> Result<Value> {
    let text = String::from_utf8_lossy(answer);
    let (head, body) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| Failure("the answer was cut short".into()))?;
    let status = head.split(' ').nth(1).unwrap_or_default();
    if status != "200" {
        return Err(Failure(format!(
            "rqlite answered {status}: {}",
            body.trim()
        )));
    }
    serde_json::from_str(body)
        .map_err(|error| Failure(format!("rqlite's answer does not parse: {error}")))
}

/// The first result of an answer, unless it says it failed.
fn result(answer: &Value) -> Result<&Value> {
    let result = answer
        .pointer("/results/0")
        .ok_or_else(|| Failure(format!("rqlite gave no result: {answer}")))?;
    match result.get("error") {
        Some(error) => Err(Failure(format!("rqlite said: {error}"))),
        None => Ok(result),
    }
}

fn written(answer: &Value, mode: Mode) -> Result<()> {
    match mode {
        Mode::Normal => result(answer).map(drop),
        Mode::Queued if answer.get("sequence_number").is_some() => Ok(()),
        Mode::Queued => Err(Failure(format!("rqlite did not queue the write: {answer}"))),
    }
}

fn rows(answer: &Value) -> Result<Vec<(u64, String)>> {
    let strange = || Failure("rqlite gave rows of another shape".into());
    // A table with no rows is answered without `values`.
    let Some(values) = result(answer)?.get("values") else {
        return Ok(Vec::new());
    };
    let row = |row: &Value| Some((row.get(0)?.as_u64()?, row.get(1)?.as_str()?.to_owned()));
    let values = values.as_array().ok_or_else(strange)?;
    values
        .iter()
        .map(|value| row(value).ok_or_else(strange))
        .collect()
}

fn leadership(status: &Value) -> Result<Leadership> {
    let leader = status
        .pointer("/store/leader/node_id")
        .and_then(Value::as_str);
    let term = status
        .pointer("/store/raft/term")
        .and_then(|term| term.as_u64().or_else(|| term.as_str()?.parse().ok()));
    match (leader, term) {
        (Some(leader), Some(term)) if !leader.is_empty() => Ok(Leadership {
            leader: leader.to_owned(),
            term,
        }),
        _ => Err(Failure("the node knows of no leader".into())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(status: &str, body: &str) -> Vec<u8> {
        let head = format!("HTTP/1.0 {status}\r\nContent-Type: application/json");
        format!("{head}\r\n\r\n{body}").into_bytes()
    }

    #[test]
    fn only_a_clear_yes_is_a_promise() {
        let normal = |bytes: &[u8]| parse(bytes).and_then(|said| written(&said, Mode::Normal));
        let yes = r#"{"results":[{"last_insert_id":1,"rows_affected":1}]}"#;
        assert!(normal(&answer("200 OK", yes)).is_ok());
        for no in [
            answer(
                "200 OK",
                r#"{"results":[{"error":"leadership lost while committing log"}]}"#,
            ),
            answer("200 OK", r#"{"results":[]}"#),
            answer("200 OK", r#"{"results":[{"last_ins"#),
            answer("503 Service Unavailable", "leader not found"),
            b"HTTP/1.0 200 OK\r\n".to_vec(),
            Vec::new(),
        ] {
            assert!(normal(&no).is_err(), "{}", String::from_utf8_lossy(&no));
        }
    }

    #[test]
    fn a_queued_write_is_known_by_its_number() {
        assert!(written(&json!({"results": [], "sequence_number": 7}), Mode::Queued).is_ok());
        assert!(written(&json!({"results": []}), Mode::Queued).is_err());
    }

    #[test]
    fn rows_are_read_whole_or_not_at_all() {
        let table = |values: Value| json!({"results": [{"values": values}]});
        let two = rows(&table(json!([[1, "a"], [2, "b"]]))).unwrap();
        assert_eq!(two, [(1, "a".into()), (2, "b".into())]);
        assert_eq!(
            rows(&json!({"results": [{"columns": ["id"]}]})).unwrap(),
            []
        );
        assert!(rows(&table(json!([[1, "a"], [2]]))).is_err());
        assert!(rows(&json!({"results": [{"error": "no such table"}]})).is_err());
    }

    #[test]
    fn a_node_without_a_leader_is_not_read_as_one_with() {
        let status = |leader: &str, term: Value| json!({"store": {"leader": {"node_id": leader}, "raft": {"term": term}}});
        let led = Leadership {
            leader: "n1".into(),
            term: 2,
        };
        assert_eq!(leadership(&status("n1", json!(2))).unwrap(), led);
        assert_eq!(leadership(&status("n1", json!("2"))).unwrap(), led);
        assert!(leadership(&status("", json!(2))).is_err());
        assert!(leadership(&json!({})).is_err());
    }
}
