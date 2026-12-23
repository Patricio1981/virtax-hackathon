use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use groupfork::check::{self, Found};
use groupfork::demo::{self, Limits};
use groupfork::group;
use groupfork::host::{Failure, Host, Result, Virtax};
use groupfork::ledger::{History, Ledger};
use groupfork::rqlite::{Database, Leadership, Rqlite};
use serde::Serialize;
use virtax::Client;

/// Copy a running group of virtax machines without cutting its connections.
///
/// The API and its key are read from VIRTAX_API and VIRTAX_API_KEY, as vx reads them.
#[derive(Parser)]
#[command(version)]
struct Cli {
    /// The group: every machine, point, disk and network it is about carries this name as a label.
    #[arg(long, global = true, default_value = "groupfork-demo")]
    group: String,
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
        /// Seconds for rqlite's heartbeat, election and leader lease limits.
        #[arg(long, default_value_t = 10)]
        limit: u64,
    },
    /// Fill the group with writes, freeze it, and check copy after copy of it. The originals are removed.
    Check {
        #[arg(long, default_value_t = 5)]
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
    /// Remove everything that carries the group's name.
    Down,
}

/// One line of the results.
#[derive(Serialize)]
struct Copy {
    copy: u32,
    /// Seconds from asking for the copies to all of them running.
    started_in: f64,
    faithful: bool,
    found: Found,
}

fn io(path: &Path) -> impl Fn(std::io::Error) -> Failure {
    move |error| Failure(format!("{}: {error}", path.display()))
}

/// Waits until every machine says the same one leads.
async fn led(database: &impl Database, machines: &[String]) -> Result<Leadership> {
    let until = Instant::now() + Duration::from_secs(120);
    loop {
        match check::agreed(database, machines).await {
            Ok(led) => return Ok(led),
            Err(failure) if Instant::now() > until => return Err(failure),
            Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
        }
    }
}

struct Asked {
    copies: u32,
    writes: u64,
    settle: Duration,
    out: PathBuf,
}

async fn check(client: Client, name: &str, asked: Asked) -> Result<bool> {
    let host = Virtax {
        client: client.clone(),
    };
    let database = Rqlite {
        client,
        patience: Duration::from_secs(20),
    };
    std::fs::create_dir(&asked.out).map_err(io(&asked.out))?;
    let path = asked.out.join("ledger.jsonl");
    let results = asked.out.join("copies.jsonl");
    let mut results = std::fs::File::create_new(&results).map_err(io(&results))?;

    let members = host.members(name).await?;
    let ids: Vec<String> = members.iter().map(|member| member.id.clone()).collect();
    let first = ids
        .first()
        .ok_or_else(|| Failure(format!("group {name} has no machines; make it with up")))?;
    led(&database, &ids).await?;
    database.create_table(first).await?;
    let mut ledger = Ledger::create(&path).map_err(io(&path))?;
    check::fill(&database, first, &mut ledger, asked.writes, 8).await?;
    let history = History::read(&path).map_err(io(&path))?;
    let was = led(&database, &ids).await?;
    println!(
        "{} writes acknowledged; {} leads in term {}",
        asked.writes, was.leader, was.term
    );

    let began = Instant::now();
    let frozen = group::freeze(&host, name).await?;
    println!("frozen in {:.1} s", began.elapsed().as_secs_f64());

    let mut faithful = 0;
    for copy in 1..=asked.copies {
        // The originals the first time, and the copy before this one from then on.
        group::clear(&host, name).await?;
        let began = Instant::now();
        let machines = group::copy(&host, &frozen).await?;
        let started_in = began.elapsed().as_secs_f64();
        let found = check::control(&database, &machines, &history, &was, asked.settle).await;
        let good = found.wrong.is_empty();
        faithful += u32::from(good);
        println!(
            "copy {copy}: {} (running in {started_in:.1} s)",
            if good { "faithful" } else { "NOT faithful" }
        );
        for wrong in &found.wrong {
            println!("  {wrong}");
        }
        // On disk before the copy it is about is removed.
        let mut line = serde_json::to_vec(&Copy {
            copy,
            started_in,
            faithful: good,
            found,
        })
        .map_err(|error| Failure(error.to_string()))?;
        line.push(b'\n');
        results
            .write_all(&line)
            .and_then(|()| results.sync_data())
            .map_err(io(&asked.out))?;
    }
    group::clear(&host, name).await?;
    group::forget(&host, &frozen).await?;
    println!("{faithful} of {} copies are faithful", asked.copies);
    Ok(asked.copies > 0 && faithful == asked.copies)
}

async fn run(cli: Cli) -> Result<bool> {
    let client = Client::from_env().await?;
    match cli.what {
        What::Up { range, limit } => {
            demo::up(
                &client,
                &cli.group,
                &range,
                Limits(Duration::from_secs(limit)),
            )
            .await?;
            println!("group {} is running", cli.group);
            Ok(true)
        }
        What::Check {
            copies,
            writes,
            settle,
            out,
        } => {
            let settle = Duration::from_secs(settle);
            check(
                client,
                &cli.group,
                Asked {
                    copies,
                    writes,
                    settle,
                    out,
                },
            )
            .await
        }
        What::Down => {
            demo::down(&client, &cli.group).await?;
            println!("nothing of group {} is left", cli.group);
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
            eprintln!("groupfork: {failure}");
            ExitCode::from(2)
        }
    }
}
