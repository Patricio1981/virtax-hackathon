use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use midsentence::check::{self, Found};
use midsentence::demo::{self, Limits};
use midsentence::fault::{self, Fault};
use midsentence::group::{self, Frozen};
use midsentence::host::{Failure, Host, Result, Virtax};
use midsentence::kept::{Finding, Kept};
use midsentence::ledger::{History, Ledger};
use midsentence::lock::{self, Alone};
use midsentence::rqlite::{Database, Leadership, Mode, Rqlite};
use midsentence::swap::{self, Back};
use midsentence::trial::{Plan, Tried, trial};
use midsentence::verdict::{Verdict, judge};
use serde::Serialize;
use virtax::Client;

/// Copy a running group of virtax machines without cutting its connections.
///
/// The API and its key are read from VIRTAX_API and VIRTAX_API_KEY, as vx reads them.
#[derive(Parser)]
#[command(version)]
struct Cli {
    /// The group: every machine, point, disk and network it is about carries this name as a label. It is
    /// midsentence-demo when none is given; `open` takes the one that is in its file.
    #[arg(long, global = true)]
    group: Option<String>,
    #[command(subcommand)]
    what: What,
}

#[derive(Subcommand)]
enum What {
    /// Make a group of three rqlite nodes.
    Up {
        /// The block its addresses are taken from.
        #[arg(long, default_value = "10.77.0.0/24")]
        range: String,
        /// Seconds for rqlite's heartbeat and election limits.
        #[arg(long, default_value_t = 5.0)]
        limit: f64,
        /// Seconds for rqlite's leader lease. The same as the limit when it is not given.
        #[arg(long)]
        lease: Option<f64>,
    },
    /// Fill the group with writes, freeze it, and check copy after copy of it. The originals are removed.
    Check {
        #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u32).range(1..))]
        copies: u32,
        #[arg(long, default_value_t = 2000)]
        writes: u64,
        /// Seconds each copy is left alone before it is looked at again.
        #[arg(long, default_value_t = 30)]
        settle: u64,
        /// A new folder for the ledger and the results.
        #[arg(long)]
        out: PathBuf,
    },
    /// Do one fault to the leader of each copy, with clients writing, and look for lost writes. The originals are
    /// removed.
    Break {
        /// The faults to try, each on a copy of its own. One named more than once is tried that often, always from the
        /// same instant.
        #[arg(
            long,
            value_enum,
            value_delimiter = ',',
            default_value = "pause,crash,cut"
        )]
        faults: Vec<Fault>,
        /// Write in rqlite's queued mode, which answers before it stores: here a crash is expected to lose writes.
        #[arg(long)]
        queued: bool,
        #[arg(long, default_value_t = 2000)]
        writes: u64,
        /// A new folder for the ledgers and the results.
        #[arg(long)]
        out: PathBuf,
    },
    /// Freeze a group of any machines at one instant and let it run on. `open` starts copies of that instant.
    Freeze {
        /// The new file that says how to start them.
        #[arg(long)]
        out: PathBuf,
    },
    /// Start a copy of a group that `freeze` or `break` kept, in the place of the machines the group has now, which are
    /// removed once the copy runs. One that `break` kept is judged again.
    Open {
        /// The file that was written about it. The ledgers of a `break` have to be beside it.
        kept: PathBuf,
    },
    /// End a run that was cut short while a copy took the group's place: the group gets its machines back, or, if the
    /// copy ran already, they are removed.
    Back,
    /// Remove everything that carries the group's name, the copies that were kept too.
    Down,
}

/// One line of the results.
#[derive(Serialize)]
struct Copy {
    copy: u32,
    /// Seconds from asking for the copies to all of them running.
    started_in: f64,
    /// Seconds until every machine of the original was paused. One that is paused late runs on for a while without the
    /// others, and what it does then is in every copy.
    still_in: Option<f64>,
    frozen_in: f64,
    faithful: bool,
    found: Found,
}

fn io(path: &Path) -> impl Fn(std::io::Error) -> Failure {
    move |error| Failure(format!("{}: {error}", path.display()))
}

fn seconds(given: f64) -> Result<Duration> {
    Duration::try_from_secs_f64(given)
        .map_err(|error| Failure(format!("{given} is not a number of seconds: {error}")))
}

/// Waits until every machine says the same one leads.
async fn led(database: &impl Database, machines: &[String]) -> Result<Leadership> {
    let mut last = Failure("they did not answer".into());
    let agreeing = async {
        loop {
            match check::agreed(database, machines).await {
                Ok(led) => return led,
                Err(failure) => last = failure,
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    };
    let agreed = tokio::time::timeout(Duration::from_secs(120), agreeing).await;
    agreed.map_err(|_| last)
}

/// Takes a group for this command alone.
fn alone(group: &str) -> Result<Alone> {
    let cluster = std::env::var("VIRTAX_API").unwrap_or_default();
    lock::alone(&std::env::temp_dir(), &cluster, group)
}

/// Everything of a verdict but the losses.
fn tell_rest(verdict: &Verdict) {
    let others = [
        ("changed", &verdict.changed),
        ("there twice", &verdict.repeated),
        ("never sent", &verdict.invented),
    ];
    for (what, ids) in others.iter().filter(|(_, ids)| !ids.is_empty()) {
        println!("  {} rows {what}: {ids:?}", ids.len());
    }
    if verdict.apart.is_empty() {
        println!("  every node has the same rows of its own");
    } else {
        println!(
            "  NOT the same rows as the group: {}",
            verdict.apart.join(", ")
        );
    }
}

/// Prints and keeps one result, on disk before the copy it is about is removed.
struct Results {
    file: std::fs::File,
    path: PathBuf,
}

impl Results {
    fn create(path: PathBuf) -> Result<Self> {
        let file = std::fs::File::create_new(&path).map_err(io(&path))?;
        Ok(Self { file, path })
    }

    fn add(&mut self, result: &impl Serialize) -> Result<()> {
        let mut line = serde_json::to_vec(result).map_err(|error| Failure(error.to_string()))?;
        line.push(b'\n');
        let written = self.file.write_all(&line);
        written
            .and_then(|()| self.file.sync_data())
            .map_err(io(&self.path))
    }
}

/// A group that was filled and frozen, and what is needed to judge copies of it.
struct Session {
    host: Virtax,
    database: Rqlite,
    out: PathBuf,
    results: Results,
    frozen: Frozen,
    history: History,
    was: Leadership,
    /// Seconds from asking for the pauses until every point was ready.
    frozen_in: f64,
    /// Whether a copy took the place of the originals already.
    replaced: bool,
}

/// How often a copy that is not faithful is made again before a fault is given up.
const COPIES: u32 = 3;

/// One line of the results: a copy that a fault was going to be tried on, as it was before.
#[derive(Serialize)]
struct Before<'a> {
    before: &'a str,
    /// Seconds from asking for the copies to all of them running.
    started_in: f64,
    still_in: Option<f64>,
    frozen_in: f64,
    faithful: bool,
    /// What was not as it should be. No fault is tried on such a copy.
    wrong: Option<String>,
}

impl Session {
    async fn begin(client: Client, name: &str, writes: u64, out: PathBuf) -> Result<Self> {
        let host = Virtax {
            client: client.clone(),
        };
        let database = Rqlite {
            client,
            patience: Duration::from_secs(20),
        };
        if out.exists() {
            return Err(Failure(format!(
                "{} is there already; name a new folder with --out",
                out.display()
            )));
        }
        let members = host.members(name).await?;
        let ids: Vec<String> = members.iter().map(|member| member.id.clone()).collect();
        let first = ids
            .first()
            .ok_or_else(|| Failure(format!("group {name} has no machines; make it with up")))?;
        led(&database, &ids).await?;
        // Made only now, so that a run that could not begin can be tried again as it was.
        std::fs::create_dir(&out).map_err(io(&out))?;
        let results = Results::create(out.join("copies.jsonl"))?;
        if let Err(failure) = database.create_table(first).await {
            // Nothing was written yet, so the same command can be given again.
            let removed = std::fs::remove_dir_all(&out).map_err(io(&out));
            return Err(group::after(failure, removed));
        }
        let path = out.join("ledger.jsonl");
        let mut ledger = Ledger::create(&path).map_err(io(&path))?;
        let filled = check::fill(&database, first, &mut ledger, writes, 8).await;
        filled.map_err(|why| {
            Failure(format!(
                "{why}; the group has part of the writes now, so begin again with a new one"
            ))
        })?;
        let history = History::read(&path).map_err(io(&path))?;
        let was = led(&database, &ids).await?;
        println!(
            "{writes} writes acknowledged; {} leads in term {}",
            was.leader, was.term
        );

        let began = Instant::now();
        let frozen = group::freeze(&host, name).await?;
        let frozen_in = began.elapsed().as_secs_f64();
        println!("frozen in {frozen_in:.1} s");
        Ok(Self {
            host,
            database,
            out,
            results,
            frozen,
            history,
            was,
            frozen_in,
            replaced: false,
        })
    }

    /// The next copy, in the place of the originals or of the copy before it, and the seconds it took to run.
    async fn copy(&mut self) -> Result<(Vec<String>, f64)> {
        if !self.replaced {
            let (machines, took) = swap::replace(&self.host, &self.frozen).await?;
            self.replaced = true;
            return Ok((machines, took.as_secs_f64()));
        }
        // What runs now is a copy, and can be made again.
        group::clear(&self.host, &self.frozen.group).await?;
        let began = Instant::now();
        let machines = group::copy(&self.host, &self.frozen).await?;
        Ok((machines, began.elapsed().as_secs_f64()))
    }

    async fn control(&mut self, copy: u32, settle: Duration) -> Result<bool> {
        let (machines, started_in) = self.copy().await?;
        let found =
            check::control(&self.database, &machines, &self.history, &self.was, settle).await;
        let faithful = found.wrong.is_empty();
        let said = if faithful { "faithful" } else { "NOT faithful" };
        println!("copy {copy}: {said} (running in {started_in:.1} s)");
        for wrong in &found.wrong {
            println!("  {wrong}");
        }
        let still_in = self.still_in();
        if let (false, Some(took)) = (faithful, still_in) {
            println!("  the originals were all paused after {took:.1} s");
        }
        self.results.add(&Copy {
            copy,
            started_in,
            still_in,
            frozen_in: self.frozen_in,
            faithful,
            found,
        })?;
        Ok(faithful)
    }

    fn still_in(&self) -> Option<f64> {
        self.frozen.still_in.map(|took| took.as_secs_f64())
    }

    /// A copy to try a fault on. One that is not faithful is written down and made again: what it would lose could be the
    /// copying's own doing.
    async fn faithful_copy(&mut self, said: &str) -> Result<()> {
        for _ in 0..COPIES {
            let (machines, started_in) = self.copy().await?;
            let wrong = match check::agreed(&self.database, &machines).await {
                Ok(led) if led == self.was => None,
                Ok(led) => Some(format!("{} leads in term {}", led.leader, led.term)),
                Err(Failure(why)) => Some(why),
            };
            if let Some(wrong) = &wrong {
                println!("the copy for {said} is NOT faithful, so another is made: {wrong}");
            }
            let faithful = wrong.is_none();
            self.results.add(&Before {
                before: said,
                started_in,
                still_in: self.still_in(),
                frozen_in: self.frozen_in,
                faithful,
                wrong,
            })?;
            if faithful {
                return Ok(());
            }
        }
        Err(Failure(format!(
            "{COPIES} copies in a row were not faithful, so {said} was not tried"
        )))
    }

    async fn fault(&mut self, said: &str, fault: Fault, mode: Mode) -> Result<bool> {
        self.faithful_copy(said).await?;
        let group = self.host.members(&self.frozen.group).await?;
        let path = self.out.join(format!("ledger-{said}.jsonl"));
        let mut ledger = Ledger::create(&path).map_err(io(&path))?;
        let plan = Plan {
            fault,
            mode,
            before: Duration::from_secs(10),
            lasts: Duration::from_secs(40),
            recovery: Duration::from_secs(90),
            // Enough that rqlite's queue, which it empties every 50 ms, is hardly ever empty.
            clients: if mode == Mode::Queued { 32 } else { 8 },
            // Every queued write goes to the leader already.
            to_leader: if mode == Mode::Queued { 0 } else { 4 },
            patience: Duration::from_secs(5),
            every: Duration::from_millis(50),
            after_failure: Duration::from_millis(500),
        };
        let (host, database) = (&self.host, &self.database);
        let tried = trial(
            host,
            database,
            &group,
            &self.history,
            &self.was,
            &mut ledger,
            plan,
        )
        .await?;
        match (&tried.led_after, &tried.verdict) {
            (Some(now), Some(verdict)) => println!(
                "{said} {}: {} of {} promises lost; {} leads in term {}",
                tried.leader,
                verdict.lost.len(),
                verdict.promises,
                now.leader,
                now.term
            ),
            (Some(_), None) => println!(
                "{said} {}: the group recovered, and its rows could NOT be read: {}",
                tried.leader,
                tried.unread.as_deref().unwrap_or_default()
            ),
            _ => println!(
                "{said} {}: the group did NOT recover within {:?}, so its rows could not be read",
                tried.leader, plan.recovery
            ),
        }
        println!(
            "  asked during the fault, {} acknowledged {} of {} writes",
            tried.leader, tried.leader_acknowledged, tried.leader_sent
        );
        if let Some(verdict) = &tried.verdict {
            tell_rest(verdict);
        }
        self.results.add(&tried)?;
        let kept = tried.kept();
        if !kept {
            // The finding stands without the copy, so failing to keep it does not undo the run.
            match self.keep(said, tried).await {
                Ok(path) => println!(
                    "  kept: open it again with `midsentence open {}`",
                    path.display()
                ),
                Err(why) => println!("  this copy could not be kept: {why}"),
            }
        }
        Ok(kept)
    }

    /// Freezes the copy that is running, before the next one takes its place.
    async fn keep(&self, after: &str, tried: Tried) -> Result<PathBuf> {
        let frozen = group::freeze(&self.host, &self.frozen.group).await?;
        let ledgers = vec![
            "ledger.jsonl".into(),
            format!("ledger-{after}.jsonl").into(),
        ];
        let path = self.out.join(format!("kept-{after}.json"));
        let finding = Finding {
            after: after.to_owned(),
            led: tried.led_after,
            verdict: tried.verdict,
            ledgers,
        };
        let written = match group::keep(&self.host, &frozen).await {
            Ok(()) => Kept::new(&frozen, Some(finding)).and_then(|kept| kept.write(&path)),
            Err(failure) => Err(failure),
        };
        if let Err(failure) = written {
            group::forget(&self.host, &frozen).await?;
            return Err(failure);
        }
        Ok(path)
    }

    /// Removes the copies and the points, whether or not the run went well. Originals that no copy took the place of
    /// run on.
    async fn end(&self) -> Result<()> {
        let group = &self.frozen.group;
        swap::back(&self.host, group).await?;
        let members = self.host.members(group).await?;
        let frozen = &self.frozen.members;
        let original = |id: &str| frozen.iter().any(|member| member.was.id == id);
        if members.iter().any(|member| original(&member.id)) {
            let mut ran = Ok(());
            for member in members.iter().filter(|member| !member.running) {
                ran = ran.and(self.host.resume(&member.id).await);
            }
            ran?;
        } else {
            group::clear(&self.host, group).await?;
        }
        group::forget(&self.host, &self.frozen).await
    }

    /// Ends a run, and answers what came of it.
    async fn finish<T>(self, came: Result<T>) -> Result<T> {
        match (came, self.end().await) {
            (Ok(came), ended) => ended.map(|()| came),
            (Err(failure), ended) => Err(group::after(failure, ended)),
        }
    }
}

async fn check(mut session: Session, copies: u32, settle: Duration) -> Result<bool> {
    let looked = async {
        let mut faithful = 0;
        for copy in 1..=copies {
            faithful += u32::from(session.control(copy, settle).await?);
        }
        Ok(faithful)
    };
    let looked = looked.await;
    let faithful = session.finish(looked).await?;
    println!("{faithful} of {copies} copies are faithful");
    Ok(copies > 0 && faithful == copies)
}

async fn break_it(mut session: Session, faults: &[Fault], mode: Mode) -> Result<bool> {
    let tried = async {
        // Without a faithful copy to compare with, a loss could be the copying's own doing.
        if !session.control(1, Duration::from_secs(30)).await? {
            return Err(Failure(
                "the control copy is not faithful, so no fault was tried".into(),
            ));
        }
        let mut kept = true;
        for (said, fault) in fault::names(faults).iter().zip(faults) {
            kept &= session.fault(said, *fault, mode).await?;
        }
        Ok(kept)
    };
    let tried = tried.await;
    session.finish(tried).await
}

/// Freezes a group into a file, and lets it run on whether or not that worked.
async fn freeze(client: Client, group: &str, path: &Path) -> Result<bool> {
    let file = Kept::place(path)?;
    let host = Virtax { client };
    let began = Instant::now();
    let frozen = match group::freeze(&host, group).await {
        Ok(frozen) => frozen,
        Err(failure) => {
            let removed = std::fs::remove_file(path).map_err(io(path));
            return Err(group::after(failure, removed));
        }
    };
    if let Err(failure) = group::resume(&host, &frozen).await {
        let removed = std::fs::remove_file(path).map_err(io(path));
        let forgotten = group::forget(&host, &frozen).await;
        let failure = Failure(format!("not every machine runs again: {failure}"));
        return Err(group::after(group::after(failure, removed), forgotten));
    }
    println!(
        "{} machines frozen at one instant; they were held for {:.1} s",
        frozen.members.len(),
        began.elapsed().as_secs_f64()
    );
    let written = match group::keep(&host, &frozen).await {
        Ok(()) => Kept::new(&frozen, None).and_then(|kept| kept.write_to(&file, path)),
        Err(failure) => {
            let removed = std::fs::remove_file(path).map_err(io(path));
            Err(group::after(failure, removed))
        }
    };
    if let Err(failure) = written {
        let forgotten = group::forget(&host, &frozen).await;
        return Err(group::after(failure, forgotten));
    }
    println!("start a copy with `midsentence open {}`", path.display());
    Ok(true)
}

/// Starts a kept group. One that a fault was tried on is judged again, and the answer is whether it is still what it
/// was when it was kept.
async fn open(client: Client, group: Option<&str>, path: &Path) -> Result<bool> {
    let (kept, history) = Kept::read(path)?;
    if let Some(group) = group.filter(|group| *group != kept.group) {
        return Err(Failure(format!(
            "{} is of group {}, not of {group}; nothing was changed",
            path.display(),
            kept.group
        )));
    }
    let _alone = alone(&kept.group)?;
    let host = Virtax {
        client: client.clone(),
    };
    let database = Rqlite {
        client,
        patience: Duration::from_secs(20),
    };
    let (machines, took) = swap::replace(&host, &kept.frozen()).await?;
    println!(
        "a copy is running in {:.1} s, as group {}",
        took.as_secs_f64(),
        kept.group
    );
    let Some(finding) = kept.finding else {
        return Ok(true);
    };
    let verdict = match led(&database, &machines).await {
        Ok(now) => {
            println!("{} leads in term {}", now.leader, now.term);
            let (rows, apart) = check::settled(&database, &machines).await?;
            let mut verdict = judge(&history, &rows);
            for member in host.members(&kept.group).await? {
                if apart.iter().any(|at| machines[*at] == member.id) {
                    verdict.apart.push(member.name);
                }
            }
            println!(
                "{} of {} promises lost: {:?}",
                verdict.lost.len(),
                verdict.promises,
                verdict.lost
            );
            tell_rest(&verdict);
            Some(verdict)
        }
        Err(why) => {
            println!("it has no leader the machines agree on: {why}");
            None
        }
    };
    match &finding.led {
        Some(was) => println!(
            "when it was kept after {}, {} led in term {}",
            finding.after, was.leader, was.term
        ),
        None => println!(
            "when it was kept, it had not recovered from {}",
            finding.after
        ),
    }
    let same = verdict == finding.verdict;
    println!(
        "this is {} when it was kept",
        if same {
            "what was found"
        } else {
            "NOT what was found"
        }
    );
    Ok(same)
}

/// Ends a run that was cut short while a copy took the group's place.
async fn back(client: Client, group: &str) -> Result<bool> {
    let host = Virtax { client };
    match swap::back(&host, group).await? {
        Back::Nothing => println!("no run on group {group} was cut short"),
        Back::PutBack => println!("group {group} has its own machines back"),
        Back::LetGo => {
            println!("the copy ran already; what it replaced in group {group} is removed")
        }
        Back::Swept => println!("what a run had left of group {group} is removed"),
    }
    // No run is on its way, or this one could not have taken the group.
    let points = group::sweep_points(&host, group).await?;
    if points > 0 {
        println!("{points} points that the run had taken are removed");
    }
    for member in host.members(group).await? {
        if !member.running {
            println!(
                "{} is not running; if it was paused, `vx machine resume {}` lets it run on",
                member.name, member.id
            );
        }
    }
    Ok(true)
}

async fn run(cli: Cli) -> Result<bool> {
    let group = cli.group.as_deref().unwrap_or("midsentence-demo");
    // The group of an `open` is in its file.
    let _alone = match &cli.what {
        What::Open { .. } => None,
        _ => Some(alone(group)?),
    };
    let client = Client::from_env().await?;
    match cli.what {
        What::Up {
            range,
            limit,
            lease,
        } => {
            let limits = Limits {
                silence: seconds(limit)?,
                lease: seconds(lease.unwrap_or(limit))?,
            };
            demo::up(&client, group, &range, limits).await?;
            println!("group {group} is running");
            Ok(true)
        }
        What::Check {
            copies,
            writes,
            settle,
            out,
        } => {
            let session = Session::begin(client, group, writes, out).await?;
            check(session, copies, Duration::from_secs(settle)).await
        }
        What::Break {
            faults,
            queued,
            writes,
            out,
        } => {
            let mode = if queued { Mode::Queued } else { Mode::Normal };
            let session = Session::begin(client, group, writes, out).await?;
            break_it(session, &faults, mode).await
        }
        What::Freeze { out } => freeze(client, group, &out).await,
        What::Open { kept } => open(client, cli.group.as_deref(), &kept).await,
        What::Back => back(client, group).await,
        What::Down => {
            demo::down(&client, group).await?;
            println!("nothing of group {group} is left");
            Ok(true)
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(failure) => {
            eprintln!("midsentence: {failure}");
            ExitCode::from(2)
        }
    }
}
