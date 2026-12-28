//! A frozen group, kept as a file, so that copies of it can be started later: a group at an instant that somebody chose,
//! or a copy that broke a promise, as it was when that was found.

use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use virtax::{Egress, Net};

use crate::group::{Frozen, FrozenMember, after};
use crate::host::{Failure, Member, Result};
use crate::ledger::History;
use crate::rqlite::Leadership;
use crate::verdict::Verdict;

/// What it takes to start copies of the group. The points stay in virtax until the group is removed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Kept {
    pub group: String,
    machines: Vec<Machine>,
    /// There when the group is a copy that a fault was tried on.
    pub finding: Option<Finding>,
}

/// What was found in a copy, and what it takes to judge it again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Finding {
    /// The fault it went through.
    pub after: String,
    /// Who led, and what was wrong, when it was kept. Both are nothing for a group that had not recovered.
    pub led: Option<Leadership>,
    pub verdict: Option<Verdict>,
    /// The files with the writes it was asked for, in order, beside this one.
    pub ledgers: Vec<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Machine {
    id: String,
    name: String,
    point: String,
    nets: Vec<Way>,
    #[serde(default)]
    labels: BTreeMap<String, String>,
}

/// A machine's net, as far as a copy is given it again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Way {
    name: String,
    network: String,
    address: Option<String>,
    names: Vec<String>,
    /// Whether the machine may send to the outside.
    outside: bool,
}

impl Way {
    fn of(net: &Net) -> Result<Self> {
        let outside = match net.egress {
            Egress::Everything => true,
            Egress::Nothing => false,
            Egress::Rules(_) => {
                return Err(Failure(format!(
                    "net {} has egress rules, which cannot be kept yet",
                    net.name
                )));
            }
        };
        Ok(Self {
            name: net.name.clone(),
            network: net.network.to_string(),
            address: net.address.clone(),
            names: net.names.clone(),
            outside,
        })
    }

    fn net(&self) -> Net {
        let egress = if self.outside {
            Egress::Everything
        } else {
            Egress::Nothing
        };
        let mut net = Net::new(&self.name, self.network.as_str()).egress(egress);
        net.address.clone_from(&self.address);
        net.names.clone_from(&self.names);
        net
    }
}

impl Kept {
    pub fn new(frozen: &Frozen, finding: Option<Finding>) -> Result<Self> {
        let machine = |member: &FrozenMember| {
            Ok(Machine {
                id: member.was.id.clone(),
                name: member.was.name.clone(),
                point: member.point.clone(),
                nets: member.was.nets.iter().map(Way::of).collect::<Result<_>>()?,
                labels: member.was.labels.clone(),
            })
        };
        Ok(Self {
            group: frozen.group.clone(),
            finding,
            machines: frozen.members.iter().map(machine).collect::<Result<_>>()?,
        })
    }

    /// The group to copy again.
    pub fn frozen(&self) -> Frozen {
        let member = |machine: &Machine| FrozenMember {
            was: Member {
                id: machine.id.clone(),
                name: machine.name.clone(),
                // Only a running machine with nothing but its boot disk is ever frozen.
                running: true,
                nets: machine.nets.iter().map(Way::net).collect(),
                blocks: vec!["boot".into()],
                labels: machine.labels.clone(),
            },
            point: machine.point.clone(),
        };
        Frozen {
            group: self.group.clone(),
            still_in: None,
            members: self.machines.iter().map(member).collect(),
        }
    }

    /// Makes the file a group is going to be written to, so that a place that cannot be written to is known of before
    /// the group is paused.
    pub fn place(path: &Path) -> Result<File> {
        File::create_new(path).map_err(|error| Failure(format!("{}: {error}", path.display())))
    }

    pub fn write(&self, path: &Path) -> Result<()> {
        self.write_to(&Self::place(path)?, path)
    }

    pub fn write_to(&self, file: &File, path: &Path) -> Result<()> {
        let wrong = |error: std::io::Error| Failure(format!("{}: {error}", path.display()));
        let written = serde_json::to_writer_pretty(file, self).map_err(std::io::Error::from);
        // Half a file would only be in the way of the next one.
        written.and_then(|()| file.sync_all()).map_err(|error| {
            let removed = std::fs::remove_file(path).map_err(wrong);
            after(wrong(error), removed)
        })
    }

    /// Reads a kept group, and everything the ledgers say was written to it.
    pub fn read(path: &Path) -> Result<(Self, History)> {
        let wrong =
            |path: &Path, error: std::io::Error| Failure(format!("{}: {error}", path.display()));
        let text = std::fs::read(path).map_err(|error| wrong(path, error))?;
        let kept: Self =
            serde_json::from_slice(&text).map_err(|error| wrong(path, error.into()))?;
        let mut history = History::default();
        for ledger in kept.finding.iter().flat_map(|finding| &finding.ledgers) {
            let ledger = path.with_file_name(ledger);
            let more = History::read(&ledger).map_err(|error| wrong(&ledger, error))?;
            if let Some(id) = more
                .attempts
                .keys()
                .find(|id| history.attempts.contains_key(id))
            {
                return Err(Failure(format!(
                    "{}: write {id} is in an earlier ledger too",
                    ledger.display()
                )));
            }
            history.attempts.extend(more.attempts);
        }
        Ok((kept, history))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::group::tests::Fake;
    use crate::group::{clear, copy, forget, freeze};
    use crate::host::{Host, addresses};
    use crate::ledger::Ledger;
    use crate::verdict::judge;

    fn led() -> Option<Leadership> {
        Some(Leadership {
            leader: "node-1".into(),
            term: 3,
        })
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_kept_copy_starts_again_with_its_writes_after_its_origin_is_gone() {
        let folder = std::env::temp_dir().join(format!("midsentence-kept-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        std::fs::create_dir(&folder).unwrap();
        for (name, id) in [("ledger.jsonl", 1), ("ledger-crash.jsonl", 2)] {
            let mut ledger = Ledger::create(&folder.join(name)).unwrap();
            ledger.sent(id, "a").unwrap();
            ledger.acknowledged(id).unwrap();
        }

        let host = Fake::with_three_nodes();
        let before = host.members("g").await.unwrap();
        let origin = freeze(&host, "g").await.unwrap();
        clear(&host, "g").await.unwrap();
        copy(&host, &origin).await.unwrap();

        let broken = freeze(&host, "g").await.unwrap();
        let verdict = Verdict {
            lost: vec![2],
            promises: 2,
            ..Verdict::default()
        };
        let finding = Finding {
            after: "crash".into(),
            led: led(),
            verdict: Some(verdict.clone()),
            ledgers: vec!["ledger.jsonl".into(), "ledger-crash.jsonl".into()],
        };
        let path = folder.join("kept-crash.json");
        let kept = Kept::new(&broken, Some(finding)).unwrap();
        kept.write(&path).unwrap();
        assert!(
            kept.write(&path).is_err(),
            "one kept copy never replaces another"
        );
        clear(&host, "g").await.unwrap();
        forget(&host, &origin).await.unwrap();

        let (read, history) = Kept::read(&path).unwrap();
        std::fs::remove_dir_all(&folder).unwrap();
        assert_eq!(read, kept);
        assert_eq!(judge(&history, &[(1, "a".into())]), verdict);
        for _ in 0..2 {
            clear(&host, "g").await.unwrap();
            copy(&host, &read.frozen()).await.unwrap();
            let again = host.members("g").await.unwrap();
            assert_eq!(addresses(&again), addresses(&before));
            assert_eq!(again[0].nets, before[0].nets);
        }
    }

    #[test]
    fn a_net_comes_back_as_it_was_or_is_refused() {
        let mut net = Net::new("eth0", "n")
            .address("10.0.0.1")
            .egress(Egress::Nothing);
        net.names = vec!["db".into()];
        assert_eq!(Way::of(&net).unwrap().net(), net);
        assert!(Way::of(&net.egress(Egress::Rules(Vec::new()))).is_err());
    }
}
