//! One fault on one copy, with a client writing all along.

use std::cell::{Cell, RefCell};
use std::time::Duration;

use futures_util::future::join_all;
use serde::Serialize;

use crate::check::{agreed, settled, value};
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
    /// How many clients write at once. One alone waits for each answer, so it leaves next to nothing under way for a
    /// fault to catch.
    pub clients: usize,
    /// How many more write to the leader itself, the fault notwithstanding. A leader that is cut off and says yes makes
    /// a promise that the others know nothing of.
    pub to_leader: usize,
    /// How long a client waits for an answer before it goes on without one.
    pub patience: Duration,
    /// Between one write of a client and its next, and after one that was not acknowledged.
    pub every: Duration,
    pub after_failure: Duration,
}

/// What came of a fault.
#[derive(Debug, Clone, Serialize)]
pub struct Tried {
    pub fault: Fault,
    pub queued: bool,
    /// The machine the fault was done to.
    pub leader: String,
    /// Who led once the group had recovered, or nothing when it did not agree on a leader in the time it was given.
    pub led_after: Option<Leadership>,
    /// Writes sent during the trial, and how many of them were acknowledged. The rest promise nothing.
    pub sent: u64,
    pub acknowledged: u64,
    /// Of those, the ones sent to the leader while the fault lasted, and how many it acknowledged before it ended.
    pub leader_sent: u64,
    pub leader_acknowledged: u64,
    /// Nothing when the group did not recover: no row can be read from it then, so none can be called lost.
    pub verdict: Option<Verdict>,
    /// Why the rows of a group that did recover could not be read. There is no verdict then either.
    pub unread: Option<String>,
}

impl Tried {
    /// Whether the group recovered and kept every promise.
    pub fn kept(&self) -> bool {
        self.verdict.as_ref().is_some_and(Verdict::kept)
    }
}

/// What the clients of a trial have written between them.
struct Written<'a> {
    ledger: &'a mut Ledger,
    history: History,
    last: u64,
    sent: u64,
    acknowledged: u64,
    leader_sent: u64,
    leader_acknowledged: u64,
}

fn unrecorded(error: std::io::Error) -> Failure {
    Failure(format!("the ledger cannot be written: {error}"))
}

impl Written<'_> {
    /// The next write, recorded before it is sent.
    fn next(&mut self) -> Result<u64> {
        self.last += 1;
        let id = self.last;
        self.ledger.sent(id, value(id)).map_err(unrecorded)?;
        self.history.sent(id, value(id));
        self.sent += 1;
        Ok(id)
    }

    fn acknowledge(&mut self, id: u64) -> Result<()> {
        self.ledger.acknowledged(id).map_err(unrecorded)?;
        self.history.acknowledged(id);
        self.acknowledged += 1;
        Ok(())
    }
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
    // has to outlive the leader, so most are asked of the machines that stay.
    let asked: Vec<&str> = match plan.mode {
        Mode::Queued => vec![&leader.id],
        Mode::Normal => {
            let stay = machines.iter().filter(|machine| **machine != leader.id);
            stay.map(String::as_str).collect()
        }
    };

    let last = history.attempts.keys().next_back().copied().unwrap_or(0);
    let written = RefCell::new(Written {
        ledger,
        history: history.clone(),
        last,
        sent: 0,
        acknowledged: 0,
        leader_sent: 0,
        leader_acknowledged: 0,
    });
    let over = Cell::new(false);
    let lasting = Cell::new(false);
    // The borrows end before anything is waited for, so the clients never find the ledger taken.
    let client = async |asked: &[&str], number: usize| -> Result<()> {
        for machine in asked.iter().cycle().skip(number) {
            if over.get() {
                break;
            }
            let id = written.borrow_mut().next()?;
            let text = value(id);
            let alone = *machine == leader.id && lasting.get();
            written.borrow_mut().leader_sent += u64::from(alone);
            let write = database.write(machine, id, &text, plan.mode);
            if matches!(tokio::time::timeout(plan.patience, write).await, Ok(Ok(()))) {
                written.borrow_mut().acknowledge(id)?;
                written.borrow_mut().leader_acknowledged += u64::from(alone && lasting.get());
                tokio::time::sleep(plan.every).await;
            } else {
                tokio::time::sleep(plan.after_failure).await;
            }
        }
        Ok(())
    };
    let only_leader = [leader.id.as_str()];
    let clients = (0..plan.clients).map(|number| client(&asked, number));
    let stubborn = (0..plan.to_leader).map(|number| client(&only_leader, number));
    let writing = join_all(clients.chain(stubborn));
    let breaking = async {
        tokio::time::sleep(plan.before).await;
        let done = async {
            plan.fault.begin(host, &leader.id, group).await?;
            lasting.set(true);
            tokio::time::sleep(plan.lasts).await;
            lasting.set(false);
            plan.fault.end(host, &leader.id, group).await
        };
        let done = done.await;
        over.set(true);
        done
    };
    let (wrote, broken): (Vec<Result<()>>, Result<()>) = tokio::join!(writing, breaking);
    broken?;
    wrote.into_iter().collect::<Result<()>>()?;
    let written = written.into_inner();

    let recovered = async {
        loop {
            if let Ok(led) = agreed(database, &machines).await {
                return led;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    };
    let led_after = tokio::time::timeout(plan.recovery, recovered).await.ok();
    let (mut verdict, mut unread) = (None, None);
    if led_after.is_some() {
        // The fault was done, so that its rows cannot be read is a result too.
        match settled(database, &machines).await {
            Ok((rows, apart)) => {
                let mut judged = judge(&written.history, &rows);
                judged.apart = apart.iter().map(|at| group[*at].name.clone()).collect();
                verdict = Some(judged);
            }
            Err(Failure(why)) => unread = Some(why),
        }
    }
    Ok(Tried {
        fault: plan.fault,
        queued: plan.mode == Mode::Queued,
        leader: led.leader,
        led_after,
        sent: written.sent,
        acknowledged: written.acknowledged,
        leader_sent: written.leader_sent,
        leader_acknowledged: written.leader_acknowledged,
        verdict,
        unread,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::group::tests::Fake;

    /// A cluster over the fake server that keeps queued writes in memory until they are stored, and loses the ones
    /// still there when the leader crashes.
    struct Cluster<'a> {
        host: &'a Fake,
        stored: RefCell<Vec<(u64, String)>>,
        waiting: RefCell<Vec<(u64, String)>>,
        term: u64,
        /// Answers no write while the leader is paused.
        hangs: bool,
        /// Has no leader any more once the one it had crashed.
        stays_down: bool,
        /// Forgets one stored row, as a broken database would.
        forgets: Option<u64>,
        /// Says yes to what a leader that is cut off is asked, and stores it nowhere else.
        split: bool,
        /// Its own rows in the first machine lack the first one.
        strays: bool,
        /// Answers no question for rows.
        mute: bool,
    }

    impl<'a> Cluster<'a> {
        fn over(host: &'a Fake) -> Self {
            Self {
                host,
                stored: RefCell::default(),
                waiting: RefCell::default(),
                term: 2,
                hangs: false,
                stays_down: false,
                forgets: None,
                split: false,
                strays: false,
                mute: false,
            }
        }

        fn paused(&self) -> bool {
            let asked = self.host.asked.borrow();
            let last = asked.iter().rev().find(|call| call.ends_with(" m2"));
            last.is_some_and(|call| call.starts_with("pause"))
        }

        fn is_cut(&self) -> bool {
            let asked = self.host.asked.borrow();
            asked.last().is_some_and(|call| call.contains("route add"))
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
            if self.stays_down && self.crashed() {
                return Err(Failure("no leader".into()));
            }
            Ok(Leadership {
                leader: "node-2".into(),
                term: self.term,
            })
        }
        async fn create_table(&self, _: &str) -> Result<()> {
            Ok(())
        }
        async fn write(&self, machine: &str, id: u64, value: &str, mode: Mode) -> Result<()> {
            if self.hangs && self.paused() {
                std::future::pending::<()>().await;
            }
            if self.split && machine == "m2" && self.is_cut() {
                return Ok(());
            }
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
            if self.mute {
                return Err(Failure("no rows".into()));
            }
            let rows = self.stored.borrow().clone();
            Ok(rows
                .into_iter()
                .filter(|(id, _)| Some(*id) != self.forgets)
                .collect())
        }
        async fn own_rows(&self, machine: &str) -> Result<Vec<(u64, String)>> {
            let rows = self.rows(machine).await?;
            let without = usize::from(self.strays && machine == "m1");
            Ok(rows.into_iter().skip(without).collect())
        }
    }

    async fn run(host: &Fake, cluster: &Cluster<'_>, fault: Fault, mode: Mode) -> Result<Tried> {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let next = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("midsentence-trial-{}-{next}", std::process::id()));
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
            clients: 3,
            to_leader: if mode == Mode::Normal { 1 } else { 0 },
            patience: Duration::from_secs(5),
            every: Duration::from_millis(100),
            after_failure: Duration::from_millis(500),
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
            assert!(tried.kept(), "{fault:?}");
            assert!(
                tried.sent > 400,
                "the client writes during the fault: {}",
                tried.sent
            );
            assert_eq!(
                tried.verdict.unwrap().promises as u64,
                tried.acknowledged + 1
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn clients_go_on_writing_while_no_answer_comes() {
        let host = Fake::with_three_nodes();
        let mut cluster = Cluster::over(&host);
        cluster.hangs = true;
        let tried = run(&host, &cluster, Fault::Pause, Mode::Normal)
            .await
            .unwrap();
        let unanswered = tried.sent - tried.acknowledged;
        assert!(
            (24..=32).contains(&unanswered),
            "four clients, 40 s, 5.5 s each: {unanswered}"
        );
        assert!(tried.kept(), "what was not answered promised nothing");
    }

    #[tokio::test(start_paused = true)]
    async fn a_lost_promise_is_found() {
        let host = Fake::with_three_nodes();
        let mut cluster = Cluster::over(&host);
        cluster.forgets = Some(77);
        let tried = run(&host, &cluster, Fault::Pause, Mode::Normal)
            .await
            .unwrap();
        assert_eq!(tried.verdict.unwrap().lost, [77]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_leader_that_says_yes_while_it_is_cut_off_is_found() {
        let host = Fake::with_three_nodes();
        let mut cluster = Cluster::over(&host);
        cluster.split = true;
        let tried = run(&host, &cluster, Fault::Cut, Mode::Normal)
            .await
            .unwrap();
        assert!(tried.leader_acknowledged > 100, "{tried:?}");
        let lost = tried.verdict.unwrap().lost.len() as u64;
        assert!(lost >= tried.leader_acknowledged, "{lost}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_machine_that_stays_apart_is_named() {
        let host = Fake::with_three_nodes();
        let mut cluster = Cluster::over(&host);
        cluster.strays = true;
        let tried = run(&host, &cluster, Fault::Pause, Mode::Normal)
            .await
            .unwrap();
        assert!(!tried.kept());
        let verdict = tried.verdict.unwrap();
        assert_eq!(verdict.apart, ["node-1"]);
        assert!(verdict.lost.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn queued_writes_that_go_down_with_the_leader_are_found() {
        let host = Fake::with_three_nodes();
        let tried = run(&host, &Cluster::over(&host), Fault::Crash, Mode::Queued)
            .await
            .unwrap();
        assert!(tried.acknowledged < tried.sent);
        let lost = tried.verdict.unwrap().lost;
        assert!((1..4).contains(&lost.len()), "{lost:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_group_that_does_not_recover_is_a_finding_and_no_loss_is_claimed() {
        let host = Fake::with_three_nodes();
        let mut cluster = Cluster::over(&host);
        cluster.stays_down = true;
        let tried = run(&host, &cluster, Fault::Crash, Mode::Normal)
            .await
            .unwrap();
        assert!(!tried.kept());
        assert_eq!((tried.led_after, tried.verdict), (None, None));
    }

    #[tokio::test(start_paused = true)]
    async fn rows_that_cannot_be_read_after_a_fault_are_a_finding() {
        let host = Fake::with_three_nodes();
        let mut cluster = Cluster::over(&host);
        cluster.mute = true;
        let tried = run(&host, &cluster, Fault::Pause, Mode::Normal)
            .await
            .unwrap();
        assert!(!tried.kept() && tried.led_after.is_some());
        assert_eq!(tried.unread.as_deref(), Some("no rows"));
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
