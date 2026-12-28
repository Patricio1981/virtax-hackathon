//! What the client was told, kept outside the machines under test.
//!
//! Every write is recorded twice: before it is sent, and once it is acknowledged. A write that was sent and never
//! acknowledged may or may not be there afterwards; only an acknowledged one is a promise.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::path::Path;

use serde::{Deserialize, Serialize};

/// One line of the ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum Entry {
    /// About to be sent.
    Sent { id: u64, value: String },
    /// The system under test said it is done.
    Acknowledged { id: u64 },
}

/// A ledger being written. Each entry is on disk before the call returns, so a crash of the client cannot make the
/// checker forget a promise.
pub struct Ledger {
    file: File,
}

impl Ledger {
    /// Starts a new ledger, and fails if there is one at `path` already.
    pub fn create(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .append(true)
            .create_new(true)
            .open(path)?;
        Ok(Self { file })
    }

    pub fn sent(&mut self, id: u64, value: impl Into<String>) -> io::Result<()> {
        self.append(&Entry::Sent {
            id,
            value: value.into(),
        })
    }

    pub fn acknowledged(&mut self, id: u64) -> io::Result<()> {
        self.append(&Entry::Acknowledged { id })
    }

    fn append(&mut self, entry: &Entry) -> io::Result<()> {
        let mut line = serde_json::to_vec(entry)?;
        line.push(b'\n');
        self.file.write_all(&line)?;
        self.file.sync_data()
    }
}

/// A write as the client knows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attempt {
    pub value: String,
    pub acknowledged: bool,
}

/// Everything the client tried, by id.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct History {
    pub attempts: BTreeMap<u64, Attempt>,
}

impl History {
    /// Adds a write that was sent.
    pub fn sent(&mut self, id: u64, value: impl Into<String>) {
        let value = value.into();
        self.attempts.insert(
            id,
            Attempt {
                value,
                acknowledged: false,
            },
        );
    }

    /// Marks a write that was sent as acknowledged.
    pub fn acknowledged(&mut self, id: u64) {
        if let Some(attempt) = self.attempts.get_mut(&id) {
            attempt.acknowledged = true;
        }
    }

    pub fn read(path: &Path) -> io::Result<Self> {
        Self::parse(BufReader::new(File::open(path)?))
    }

    /// Reads a ledger. A line that does not parse is an error, not a skipped line: a checker that ignores part of the
    /// evidence can call a lossy run clean.
    pub fn parse(lines: impl BufRead) -> io::Result<Self> {
        let mut history = Self::default();
        for (at, line) in lines.lines().enumerate() {
            let wrong = |what: String| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("line {}: {what}", at + 1),
                )
            };
            match serde_json::from_str(&line?).map_err(|error| wrong(error.to_string()))? {
                Entry::Sent { id, value } => {
                    let attempt = Attempt {
                        value,
                        acknowledged: false,
                    };
                    if history.attempts.insert(id, attempt).is_some() {
                        return Err(wrong(format!("write {id} was sent twice")));
                    }
                }
                Entry::Acknowledged { id } => match history.attempts.get_mut(&id) {
                    Some(attempt) => attempt.acknowledged = true,
                    None => {
                        return Err(wrong(format!("write {id} was acknowledged and never sent")));
                    }
                },
            }
        }
        Ok(history)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_is_written_is_read_back() {
        let path = std::env::temp_dir().join(format!("midsentence-ledger-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let mut ledger = Ledger::create(&path).unwrap();
        ledger.sent(1, "a").unwrap();
        ledger.acknowledged(1).unwrap();
        ledger.sent(2, "b").unwrap();
        assert!(
            Ledger::create(&path).is_err(),
            "a ledger is never overwritten"
        );
        let history = History::read(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(history.attempts[&1].acknowledged);
        assert!(!history.attempts[&2].acknowledged);
    }

    #[test]
    fn damaged_evidence_is_refused() {
        for bad in [
            "{\"event\":\"sent\",\"id\":1,\"val",
            "{\"event\":\"acknowledged\",\"id\":7}",
            "{\"event\":\"sent\",\"id\":1,\"value\":\"a\"}\n{\"event\":\"sent\",\"id\":1,\"value\":\"b\"}",
        ] {
            assert!(History::parse(bad.as_bytes()).is_err(), "{bad}");
        }
    }
}
