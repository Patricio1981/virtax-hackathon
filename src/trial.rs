//! One fault on one copy, with a client writing all along.

use std::cell::Cell;
use std::time::Duration;

use serde::Serialize;

use crate::check::{again, agreed, value};
use crate::fault::Fault;
use crate::host::{Failure, Host, Member, Result};
use crate::ledger::{History, Ledger};
use crate::rqlite::{Database, Leadership, Mode};
use crate::verdict::{Verdict, judge};

#[derive(Debug, Clone, Copy)]
pub struct Plan {
    pub fault: Fault,
    pub mode: Mode,
    /// How long the client writes before the fault, and how long the fault lasts.
    pub before: Duration,
    pub lasts: Duration,
    /// How long the group is given to agree on a leader once the fault has ended.
    pub recovery: Duration,
    /// Between one write and the next.
    pub every: Duration,
}

/// What came of a fault.
#[derive(Debug, Clone, Serialize)]
pub struct Tried {
    pub fault: Fault,
    pub queued: bool,
    /// The machine the fault was done to.
    pub leader: String,
    /// Who led once the group had recovered.
    pub led_after: Leadership,
    /// Writes sent during the trial, and how many of them were acknowledged. The rest promise nothing.
    pub sent: u64,
    pub acknowledged: u64,
    pub verdict: Verdict,
}

/// Does the fault to the leader of a copy, ends it, and looks for every promise: the ones the copy was made with and
/// the ones made during the trial, which go to `ledger` as they are made.
///
/// An error means the trial says nothing about the group: the copy was not faithful, or the fault could not be done.
pub async fn trial(
    host: &impl Host,
    database: &impl Database,
    group: &[Member],
    history: &History,
    was: &Leadership,
    ledger: &mut Ledger,
    plan: Plan,
) -> Result<Tried> {
    let machines: Vec<String> = group.iter().map(|member| member.id.clone()).collect();
    let led = agreed(database, &machines).await?;
    if led != *was {
        return Err(Failure(format!(
            "the copy was not faithful before the fault: {} leads in term {}",
            led.leader, led.term
        )));
    }
    let leader = group
        .iter()
        .find(|member| member.name == led.leader)
        .ok_or_else(|| Failure(format!("no machine of the group is called {}", led.leader)))?;
    // A queued write waits in the machine that took it, so only the leader's own can go down with it. A normal write
    // has to outlive the leader, so it is asked of the machines that stay.
    let asked: Vec<&str> = match plan.mode {
        Mode::Queued => vec![&leader.id],
        Mode::Normal => {
            let stay = machines.iter().filter(|machine| **machine != leader.id);
            stay.map(String::as_str).collect()
        }
    };

    let mut history = history.clone();
    let mut counts = (0, 0);
    let over = Cell::new(false);
    let writing = async {
        let mut id = history.attempts.keys().next_back().copied().unwrap_or(0);
        for machine in asked.iter().cycle() {
            if over.get() {
                break;
            }
            id += 1;
            let recorded =
                |error: std::io::Error| Failure(format!("the ledger cannot be written: {error}"));
            ledger.sent(id, value(id)).map_err(recorded)?;
            history.sent(id, value(id));
            counts.0 += 1;
            if database
                .write(machine, id, &value(id), plan.mode)
                .await
                .is_ok()
            {
                ledger.acknowledged(id).map_err(recorded)?;
                history.acknowledged(id);
                counts.1 += 1;
            }
            tokio::time::sleep(plan.every).await;
        }
        Ok(())
    };
    let breaking = async {
        tokio::time::sleep(plan.before).await;
        let done = async {
            plan.fault.begin(host, &leader.id, group).await?;
            tokio::time::sleep(plan.lasts).await;
            plan.fault.end(host, &leader.id, group).await
        };
        let done = done.await;
        over.set(true);
        done
    };
    let (written, broken): (Result<()>, Result<()>) = tokio::join!(writing, breaking);
    broken?;
    written?;

    let recovered = async {
        loop {
            if let Ok(led) = agreed(database, &machines).await {
                return led;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    };
    let led_after = tokio::time::timeout(plan.recovery, recovered)
        .await
        .map_err(|_| {
            Failure(format!(
                "the group did not agree on a leader within {:?}",
                plan.recovery
            ))
        })?;
    let rows = again(async || database.rows(&machines[0]).await).await?;
    Ok(Tried {
        fault: plan.fault,
        queued: plan.mode == Mode::Queued,
        leader: led.leader,
        led_after,
        sent: counts.0,
        acknowledged: counts.1,
        verdict: judge(&history, &rows),
    })
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;
    use crate::group::tests::Fake;

    /// A cluster over the fake server that keeps queued writes in memory until they are stored, and loses the ones
    /// still there when the leader crashes.
    struct Cluster<'a> {
        host: &'a Fake,
        stored: RefCell<Vec<(u64, String)>>,
        waiting: RefCell<Vec<(u64, String)>>,
        term: u64,
        /// Forgets one stored row, as a broken database would.
        forgets: Option<u64>,
    }

    impl<'a> Cluster<'a> {
        fn over(host: &'a Fake) -> Self {
            Self {
                host,
                stored: RefCell::default(),
                waiting: RefCell::default(),
                term: 2,
                forgets: None,
            }
        }

        fn crashed(&self) -> bool {
            self.host
                .asked
                .borrow()
                .iter()
                .any(|call| call.starts_with("crash"))
        }
    }

    impl Database for Cluster<'_> {
        async fn leadership(&self, _: &str) -> Result<Leadership> {
            Ok(Leadership {
                leader: "node-2".into(),
                term: self.term,
            })
        }
        async fn create_table(&self, _: &str) -> Result<()> {
            Ok(())
        }
        async fn write(&self, machine: &str, id: u64, value: &str, mode: Mode) -> Result<()> {
            match mode {
                Mode::Normal => self.stored.borrow_mut().push((id, value.into())),
                Mode::Queued if self.crashed() => {
                    self.waiting.borrow_mut().clear();
                    return Err(Failure(format!("{machine} does not answer")));
                }
                Mode::Queued => {
                    let mut waiting = self.waiting.borrow_mut();
                    waiting.push((id, value.into()));
                    if waiting.len() == 4 {
                        self.stored.borrow_mut().append(&mut waiting);
                    }
                }
            }
            Ok(())
        }
        async fn rows(&self, _: &str) -> Result<Vec<(u64, String)>> {
            let rows = self.stored.borrow().clone();
            Ok(rows
                .into_iter()
                .filter(|(id, _)| Some(*id) != self.forgets)
                .collect())
        }
    }

    async fn run(host: &Fake, cluster: &Cluster<'_>, fault: Fault, mode: Mode) -> Result<Tried> {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let next = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("groupfork-trial-{}-{next}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let mut ledger = Ledger::create(&path).unwrap();
        let group = host.members("g").await.unwrap();
        let was = Leadership {
            leader: "node-2".into(),
            term: 2,
        };
        let plan = Plan {
            fault,
            mode,
            before: Duration::from_millis(5_050),
            lasts: Duration::from_secs(40),
            recovery: Duration::from_secs(60),
            every: Duration::from_millis(100),
        };
        let mut history = History::default();
        history.sent(1, value(1));
        history.acknowledged(1);
        cluster.stored.borrow_mut().push((1, value(1)));
        let tried = trial(host, cluster, &group, &history, &was, &mut ledger, plan).await;
        std::fs::remove_file(&path).unwrap();
        tried
    }

    #[tokio::test(start_paused = true)]
    async fn a_database_that_keeps_its_word_loses_nothing() {
        for fault in [Fault::Pause, Fault::Crash, Fault::Cut] {
            let host = Fake::with_three_nodes();
            let tried = run(&host, &Cluster::over(&host), fault, Mode::Normal)
                .await
                .unwrap();
            assert!(tried.verdict.kept(), "{fault:?}");
            assert!(
                tried.sent > 400,
                "the client writes during the fault: {}",
                tried.sent
            );
            assert_eq!(tried.verdict.promises as u64, tried.acknowledged + 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_lost_promise_is_found() {
        let host = Fake::with_three_nodes();
        let mut cluster = Cluster::over(&host);
        cluster.forgets = Some(77);
        let tried = run(&host, &cluster, Fault::Pause, Mode::Normal)
            .await
            .unwrap();
        assert_eq!(tried.verdict.lost, [77]);
    }

    #[tokio::test(start_paused = true)]
    async fn queued_writes_that_go_down_with_the_leader_are_found() {
        let host = Fake::with_three_nodes();
        let tried = run(&host, &Cluster::over(&host), Fault::Crash, Mode::Queued)
            .await
            .unwrap();
        assert!(!tried.verdict.lost.is_empty());
        assert!(tried.verdict.lost.len() < 4);
        assert!(tried.acknowledged < tried.sent);
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_is_concluded_from_a_copy_that_was_not_faithful() {
        let host = Fake::with_three_nodes();
        let mut cluster = Cluster::over(&host);
        cluster.term = 3;
        assert!(
            run(&host, &cluster, Fault::Crash, Mode::Normal)
                .await
                .is_err()
        );
        assert!(host.asked.borrow().is_empty(), "no fault is done to it");
    }

    #[tokio::test(start_paused = true)]
    async fn a_fault_that_cannot_be_done_is_not_a_result() {
        let host = Fake::with_three_nodes().failing("crash m2");
        assert!(
            run(&host, &Cluster::over(&host), Fault::Crash, Mode::Normal)
                .await
                .is_err()
        );
    }
}
