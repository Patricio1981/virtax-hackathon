//! Whether a copy is the group it was made from, and not one that broke in the making.
//!
//! This is the control every fault needs: what a copy with no fault loses or changes was done by the copying.

use std::time::Duration;

use futures_util::future::join_all;
use serde::Serialize;

use crate::host::{Failure, Result};
use crate::ledger::{History, Ledger};
use crate::rqlite::{Database, Leadership, Mode};
use crate::verdict::{Verdict, judge};

/// How often a question that changes nothing is asked again before its failure is believed. The way to the server may
/// drop for a moment, and that is not the copy's doing.
const ASKED: u32 = 5;
const BETWEEN: Duration = Duration::from_secs(2);
/// How long a machine that is behind the others is given to catch up.
const CATCH_UP: Duration = Duration::from_secs(30);

pub(crate) async fn again<T>(mut ask: impl AsyncFnMut() -> Result<T>) -> Result<T> {
    for _ in 1..ASKED {
        if let Ok(answer) = ask().await {
            return Ok(answer);
        }
        tokio::time::sleep(BETWEEN).await;
    }
    ask().await
}

/// What every machine says of who leads, when they all say the same.
pub async fn agreed(database: &impl Database, machines: &[String]) -> Result<Leadership> {
    let said = join_all(
        machines
            .iter()
            .map(|machine| again(async || database.leadership(machine).await)),
    )
    .await;
    let mut said = said.into_iter().collect::<Result<Vec<_>>>()?;
    said.dedup();
    match said.as_slice() {
        [one] => Ok(one.clone()),
        [] => Err(Failure("there is no machine to ask".into())),
        _ => Err(Failure(format!(
            "the machines do not agree on who leads: {said:?}"
        ))),
    }
}

/// The rows the group answers with, and which of the machines, by their place in `machines`, have others of their own.
///
/// A machine may be behind for a moment, and a write nobody answered may still arrive, so all of them are read again
/// until they are the same or have had time enough to be.
pub async fn settled(
    database: &impl Database,
    machines: &[String],
) -> Result<(Vec<(u64, String)>, Vec<usize>)> {
    let first = machines
        .first()
        .ok_or_else(|| Failure("there is no machine to ask".into()))?;
    let until = tokio::time::Instant::now() + CATCH_UP;
    loop {
        let rows = again(async || database.rows(first).await).await?;
        let own = machines
            .iter()
            .map(|machine| again(async || database.own_rows(machine).await));
        let own = join_all(own)
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()?;
        let apart: Vec<usize> = (0..own.len()).filter(|at| own[*at] != rows).collect();
        if apart.is_empty() || tokio::time::Instant::now() >= until {
            return Ok((rows, apart));
        }
        tokio::time::sleep(BETWEEN).await;
    }
}

/// Writes `count` rows and records each in the ledger, `together` at a time. Every one has to be acknowledged: this is
/// the healthy group, before anything is done to it.
pub async fn fill(
    database: &impl Database,
    machine: &str,
    ledger: &mut Ledger,
    count: u64,
    together: usize,
) -> Result<()> {
    let recorded =
        |error: std::io::Error| Failure(format!("the ledger cannot be written: {error}"));
    let ids: Vec<u64> = (1..=count).collect();
    for ids in ids.chunks(together.max(1)) {
        for id in ids {
            ledger.sent(*id, value(*id)).map_err(recorded)?;
        }
        let writes = ids.iter().map(async |id| {
            database
                .write(machine, *id, &value(*id), Mode::Normal)
                .await
        });
        let mut refused = Ok(());
        for (id, written) in ids.iter().zip(join_all(writes).await) {
            match written {
                Ok(()) => ledger.acknowledged(*id).map_err(recorded)?,
                Err(why) => {
                    let why = Failure(format!("write {id} was not acknowledged: {why}"));
                    refused = refused.and(Err(why));
                }
            }
        }
        refused?;
    }
    Ok(())
}

pub fn value(id: u64) -> String {
    format!("promise {id}")
}

/// What was found in a copy.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Found {
    /// Who led once the copy ran, and after it was left alone for a while.
    pub led_first: Option<Leadership>,
    pub led_later: Option<Leadership>,
    /// What each machine's rows were worth, in the order the machines were given; nothing for one that gave none.
    pub verdicts: Vec<Option<Verdict>>,
    /// Everything that is not as it was, in words. Empty means the copy is faithful.
    pub wrong: Vec<String>,
}

impl Found {
    fn told<T>(&mut self, answer: Result<T>) -> Option<T> {
        answer.map_err(|Failure(why)| self.wrong.push(why)).ok()
    }

    fn led(
        &mut self,
        when: &str,
        answer: Result<Leadership>,
        was: &Leadership,
    ) -> Option<Leadership> {
        let led = self.told(answer)?;
        if led != *was {
            self.wrong.push(format!(
                "{when}, {} led in term {}, and before the copy {} did in term {}",
                led.leader, led.term, was.leader, was.term
            ));
        }
        Some(led)
    }
}

/// Checks a copy nothing was done to: the same leader in the same term, at once and after `settle`; every promise
/// kept, read through every machine; the same rows in each machine's own database; and a new write taken.
pub async fn control(
    database: &impl Database,
    machines: &[String],
    history: &History,
    was: &Leadership,
    settle: Duration,
) -> Found {
    let mut found = Found::default();
    let first = agreed(database, machines).await;
    found.led_first = found.led("at once", first, was);
    tokio::time::sleep(settle).await;

    let mut history = history.clone();
    let id = history
        .attempts
        .keys()
        .next_back()
        .map_or(1, |last| last + 1);
    let Some(machine) = machines.first() else {
        return found;
    };
    // Asked once: a write that is sent again may be there twice, and that would look like the copy's fault.
    let written = database.write(machine, id, &value(id), Mode::Normal).await;
    history.sent(id, value(id));
    if found
        .told(written.map_err(|why| Failure(format!("a new write was not taken: {why}"))))
        .is_some()
    {
        history.acknowledged(id);
    }

    for machine in machines {
        let Some(rows) = found.told(again(async || database.rows(machine).await).await) else {
            found.verdicts.push(None);
            continue;
        };
        let verdict = judge(&history, &rows);
        if !verdict.kept() {
            found.wrong.push(format!(
                "read through {machine}: {} lost, {} changed, {} repeated, {} invented",
                verdict.lost.len(),
                verdict.changed.len(),
                verdict.repeated.len(),
                verdict.invented.len()
            ));
        }
        found.verdicts.push(Some(verdict));
    }
    if let Some((_, apart)) = found.told(settled(database, machines).await) {
        for at in apart {
            let why = format!("{} has other rows than the group", machines[at]);
            found.wrong.push(why);
        }
    }
    let later = agreed(database, machines).await;
    found.led_later = found.led("later", later, was);
    found
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};

    use super::*;

    /// Three machines over one table, as a healthy cluster looks from outside.
    struct Healthy {
        rows: RefCell<Vec<(u64, String)>>,
        term: Cell<u64>,
        /// How many of the next questions fail, as when the way there drops.
        drops: Cell<u32>,
        takes_writes: bool,
        /// How many more times m2 is read without its last row.
        behind: Cell<u32>,
    }

    impl Healthy {
        fn with(count: u64) -> (Self, History) {
            let mut history = History::default();
            for id in 1..=count {
                history.sent(id, value(id));
                history.acknowledged(id);
            }
            let rows = RefCell::new((1..=count).map(|id| (id, value(id))).collect());
            (
                Self {
                    rows,
                    term: Cell::new(2),
                    drops: Cell::new(0),
                    takes_writes: true,
                    behind: Cell::new(0),
                },
                history,
            )
        }

        fn reached(&self) -> Result<()> {
            match self.drops.get() {
                0 => Ok(()),
                left => {
                    self.drops.set(left - 1);
                    Err(Failure("the way there dropped".into()))
                }
            }
        }
    }

    impl Database for Healthy {
        async fn leadership(&self, _: &str) -> Result<Leadership> {
            self.reached()?;
            Ok(Leadership {
                leader: "node-3".into(),
                term: self.term.get(),
            })
        }
        async fn create_table(&self, _: &str) -> Result<()> {
            Ok(())
        }
        async fn write(&self, _: &str, id: u64, value: &str, _: Mode) -> Result<()> {
            if !self.takes_writes {
                return Err(Failure("no leader".into()));
            }
            self.rows.borrow_mut().push((id, value.into()));
            Ok(())
        }
        async fn rows(&self, _: &str) -> Result<Vec<(u64, String)>> {
            self.reached()?;
            Ok(self.rows.borrow().clone())
        }
        async fn own_rows(&self, machine: &str) -> Result<Vec<(u64, String)>> {
            let mut rows = self.rows(machine).await?;
            if machine == "m2" && self.behind.get() > 0 {
                self.behind.set(self.behind.get() - 1);
                rows.pop();
            }
            Ok(rows)
        }
    }

    async fn check(database: &Healthy, history: &History) -> Found {
        let machines = ["m1", "m2", "m3"].map(String::from);
        let was = Leadership {
            leader: "node-3".into(),
            term: 2,
        };
        control(database, &machines, history, &was, Duration::from_secs(30)).await
    }

    #[tokio::test(start_paused = true)]
    async fn a_faithful_copy_has_nothing_wrong() {
        let (database, history) = Healthy::with(20);
        let found = check(&database, &history).await;
        assert_eq!(found.wrong, Vec::<String>::new());
        assert_eq!(found.verdicts.len(), 3);
        assert_eq!(
            found.verdicts[0].as_ref().unwrap().promises,
            21,
            "the new write is a promise too"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_way_that_drops_for_a_moment_is_not_the_copys_fault() {
        let (database, history) = Healthy::with(20);
        database.drops.set(4);
        assert!(check(&database, &history).await.wrong.is_empty());
        let (database, history) = Healthy::with(20);
        database.drops.set(u32::MAX);
        assert!(
            !check(&database, &history).await.wrong.is_empty(),
            "one that never answers is"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_machine_may_be_behind_and_may_not_stay_there() {
        let (database, history) = Healthy::with(20);
        database.behind.set(3);
        assert!(check(&database, &history).await.wrong.is_empty());
        let (database, history) = Healthy::with(20);
        database.behind.set(u32::MAX);
        let found = check(&database, &history).await;
        assert_eq!(found.wrong, ["m2 has other rows than the group"]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_election_a_lost_row_and_a_refused_write_are_each_told() {
        let (database, history) = Healthy::with(20);
        database.term.set(3);
        assert!(check(&database, &history).await.wrong[0].contains("term 3"));

        let (database, history) = Healthy::with(20);
        database.rows.borrow_mut().remove(4);
        let found = check(&database, &history).await;
        assert_eq!(found.verdicts[0].as_ref().unwrap().lost, [5]);
        assert_eq!(found.wrong.len(), 3, "each machine's rows are judged");

        let (mut database, history) = Healthy::with(20);
        database.takes_writes = false;
        let found = check(&database, &history).await;
        assert_eq!(found.wrong, ["a new write was not taken: no leader"]);
    }

    #[tokio::test]
    async fn filling_records_every_write() {
        let (database, _) = Healthy::with(0);
        let path = std::env::temp_dir().join(format!("midsentence-fill-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let mut ledger = Ledger::create(&path).unwrap();
        fill(&database, "m1", &mut ledger, 10, 4).await.unwrap();
        let history = History::read(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(history.attempts.len(), 10);
        assert!(judge(&history, &database.rows.borrow()).kept());
    }
}
