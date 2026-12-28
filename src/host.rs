//! What a group copy asks of virtax, and the control API doing it.
//!
//! The copy is written against [`Host`] so that its order and its way back from a failure are tested without a server.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use tokio_stream::StreamExt;
use virtax::{Arrival, Client, Ended, Exec, Phase, PointState, RemoveDisks, Written};

/// The label that says which group a machine is in. Nothing without it is ever touched.
pub const GROUP: &str = "midsentence.group";

/// The label of a machine that made way for a copy and is not removed yet, and how the labels begin that say what nets
/// it had.
pub const ASIDE: &str = "midsentence.aside";

/// The label of what a run makes on its way: a copy's machines until all of them run, its disks and those of what it
/// replaced, and the points that no file says how to find yet. On a machine it says how many the copy is to have.
pub const COPYING: &str = "midsentence.copying";

pub type Result<T, E = Failure> = std::result::Result<T, E>;

/// Why a step was not done, in words for the person running it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure(pub String);

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Failure {}

impl From<virtax::Error> for Failure {
    fn from(error: virtax::Error) -> Self {
        Self(error.to_string())
    }
}

/// A machine of a group: what a copy of it has to be given again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    pub id: String,
    pub name: String,
    pub running: bool,
    pub nets: Vec<virtax::Net>,
    /// Its disks, by block name.
    pub blocks: Vec<String>,
    pub labels: BTreeMap<String, String>,
}

impl Member {
    /// Whether it made way for a copy.
    pub fn is_aside(&self) -> bool {
        self.labels.contains_key(ASIDE)
    }
}

/// The operations a group copy is made of. Each answers once it is done, not once it is agreed.
#[allow(async_fn_in_trait)]
pub trait Host {
    /// The machines with the group's label, the ones that are set aside too.
    async fn everyone(&self, group: &str) -> Result<Vec<Member>>;
    /// The machines of the group.
    async fn members(&self, group: &str) -> Result<Vec<Member>> {
        let mut members = self.everyone(group).await?;
        members.retain(|member| !member.is_aside());
        Ok(members)
    }
    /// Gives a machine exactly these labels.
    async fn set_labels(&self, machine: &str, labels: &BTreeMap<String, String>) -> Result<()>;
    /// Takes a net away from a machine, which frees its address.
    async fn unplug(&self, machine: &str, net: &str) -> Result<()>;
    async fn plug(&self, machine: &str, net: &virtax::Net) -> Result<()>;
    async fn pause(&self, machine: &str) -> Result<()>;
    async fn resume(&self, machine: &str) -> Result<()>;
    /// Takes a point of a machine and answers its id, before it is ready.
    async fn capture(&self, machine: &str, group: &str) -> Result<String>;
    /// Waits until machines can be made from the point.
    async fn point_ready(&self, point: &str) -> Result<()>;
    async fn remove_point(&self, point: &str) -> Result<()>;
    /// Says that the point is to stay when the run that took it is over.
    async fn keep_point(&self, point: &str, group: &str) -> Result<()>;
    /// The points of the group that no run said that of.
    async fn loose_points(&self, group: &str) -> Result<Vec<String>>;
    /// Fails when there is no such network.
    async fn network_exists(&self, network: &str) -> Result<()>;
    /// Ends a machine at once, as a crash does: nothing in it is asked to shut down.
    async fn crash(&self, machine: &str) -> Result<()>;
    async fn start(&self, machine: &str) -> Result<()>;
    /// Runs a command as root inside a machine, and fails unless it exits with 0.
    async fn run(&self, machine: &str, command: &[&str]) -> Result<()>;
    /// Ends a machine at once and removes it with its boot disk, which frees its addresses. Any other disk it has stays:
    /// it was not made here.
    async fn remove_machine(&self, machine: &str) -> Result<()>;
    /// A new boot disk from the point's.
    async fn boot_disk(&self, point: &str, group: &str) -> Result<String>;
    async fn remove_disk(&self, disk: &str) -> Result<()>;
    /// Marks the boot disk of a machine that is about to be removed, so that it is found if only the machine goes.
    async fn give_up_disk(&self, machine: &str, group: &str) -> Result<()>;
    /// The disks with a run's mark that no machine has: made for a copy, or given up.
    async fn loose_disks(&self, group: &str) -> Result<Vec<String>>;
    /// Makes a machine that carries on from the point, and waits until it runs.
    async fn carry_on(&self, point: &str, disk: &str, like: &Member, group: &str)
    -> Result<String>;
}

/// The control API.
pub struct Virtax {
    pub client: Client,
}

fn arrived(arrival: Arrival, doing: &str) -> Result<String> {
    match arrival {
        Arrival::Arrived(machine) => Ok(machine.id.to_string()),
        Arrival::CalledOff { machine, why, .. } => Err(Failure(format!(
            "{doing} {} was called off: {why}",
            machine.id
        ))),
        Arrival::Overtaken(machine) => Err(Failure(format!(
            "{doing} {}: something else was asked of it meanwhile",
            machine.id
        ))),
    }
}

impl Host for Virtax {
    async fn everyone(&self, group: &str) -> Result<Vec<Member>> {
        let mut members: Vec<Member> = self
            .client
            .machines()
            .list()
            .await?
            .into_iter()
            .filter(|machine| machine.labels.get(GROUP).is_some_and(|of| of == group))
            .map(|machine| Member {
                id: machine.id.to_string(),
                running: machine.phase == Phase::Running,
                nets: machine.shape.nets().cloned().collect(),
                blocks: machine
                    .shape
                    .blocks()
                    .map(|block| block.name.clone())
                    .collect(),
                name: machine.name,
                labels: machine.labels,
            })
            .collect();
        members.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(members)
    }

    async fn set_labels(&self, machine: &str, labels: &BTreeMap<String, String>) -> Result<()> {
        self.client.machine(machine).update().labels(labels).await?;
        Ok(())
    }

    async fn unplug(&self, machine: &str, net: &str) -> Result<()> {
        self.client.machine(machine).unplug(net).await?;
        Ok(())
    }

    async fn plug(&self, machine: &str, net: &virtax::Net) -> Result<()> {
        self.client.machine(machine).plug(net.clone()).await?;
        Ok(())
    }

    async fn pause(&self, machine: &str) -> Result<()> {
        arrived(
            self.client.machine(machine).pause().wait().await?,
            "pausing",
        )
        .map(drop)
    }

    async fn resume(&self, machine: &str) -> Result<()> {
        arrived(
            self.client.machine(machine).resume().wait().await?,
            "resuming",
        )
        .map(drop)
    }

    async fn capture(&self, machine: &str, group: &str) -> Result<String> {
        let point = self
            .client
            .machine(machine)
            .capture()
            .label(GROUP, group)
            .label(COPYING, "point")
            .await?;
        Ok(point.id.to_string())
    }

    async fn point_ready(&self, point: &str) -> Result<()> {
        let ready = self.client.point(point).ready().await?;
        if let PointState::Failed { why } = ready.state {
            return Err(Failure(format!("point {point} could not be kept: {why}")));
        }
        match ready.doubtful {
            Some(why) => Err(Failure(format!(
                "point {point} cannot be vouched for: {why}"
            ))),
            None => Ok(()),
        }
    }

    async fn remove_point(&self, point: &str) -> Result<()> {
        self.client.point(point).remove().await?;
        Ok(())
    }

    async fn keep_point(&self, point: &str, group: &str) -> Result<()> {
        let labels = BTreeMap::from([(GROUP.to_owned(), group.to_owned())]);
        self.client.point(point).update().labels(&labels).await?;
        Ok(())
    }

    async fn loose_points(&self, group: &str) -> Result<Vec<String>> {
        let points = self.client.points().list().label(GROUP, group).await?;
        let loose = points
            .into_iter()
            .filter(|point| point.labels.contains_key(COPYING));
        Ok(loose.map(|point| point.id.to_string()).collect())
    }

    async fn network_exists(&self, network: &str) -> Result<()> {
        self.client.network(network).get().await?;
        Ok(())
    }

    async fn crash(&self, machine: &str) -> Result<()> {
        let stopped = self.client.machine(machine).stop().force().wait().await?;
        arrived(stopped, "stopping").map(drop)
    }

    async fn start(&self, machine: &str) -> Result<()> {
        let started = self.client.machine(machine).start().wait().await?;
        arrived(started, "starting").map(drop)
    }

    async fn run(&self, machine: &str, command: &[&str]) -> Result<()> {
        let exec = Exec::new(command.iter().copied())
            .user("root")
            .timeout(Duration::from_secs(10));
        let handle = self.client.machine(machine);
        let mut written = handle.exec(exec, tokio_stream::empty()).await?;
        let mut errors = Vec::new();
        while let Some(next) = written.next().await {
            match next? {
                Written::Exited(Ended::Code(0)) => return Ok(()),
                Written::Exited(ended) => {
                    let errors = String::from_utf8_lossy(&errors);
                    let errors = errors.trim();
                    return Err(Failure(format!(
                        "{command:?} in {machine} ended with {ended:?}: {errors}"
                    )));
                }
                Written::Errors(bytes) => errors.extend(bytes),
                _ => {}
            }
        }
        Err(Failure(format!(
            "{command:?} in {machine} did not say how it ended"
        )))
    }

    async fn remove_machine(&self, machine: &str) -> Result<()> {
        self.crash(machine).await?;
        let handle = self.client.machine(machine);
        handle.remove().disks(RemoveDisks::Boot).await?;
        Ok(())
    }

    async fn boot_disk(&self, point: &str, group: &str) -> Result<String> {
        let taken = self.client.point(point).get().await?;
        let boot = taken
            .disk("boot")
            .ok_or_else(|| Failure(format!("point {point} has no boot disk")))?;
        let copy = self
            .client
            .disk(boot)
            .copy()
            .label(GROUP, group)
            .label(COPYING, "disk");
        Ok(copy.wait().await?.id.to_string())
    }

    async fn remove_disk(&self, disk: &str) -> Result<()> {
        self.client.disk(disk).remove().await?;
        Ok(())
    }

    async fn give_up_disk(&self, machine: &str, group: &str) -> Result<()> {
        let has = self.client.machine(machine).get().await?;
        let Some(boot) = has.shape.blocks().find(|block| block.name == "boot") else {
            return Ok(());
        };
        let disk = self.client.disk(&boot.disk);
        let mut labels = disk.get().await?.labels;
        labels.insert(GROUP.into(), group.into());
        labels.insert(COPYING.into(), "disk".into());
        disk.update().labels(&labels).await?;
        Ok(())
    }

    async fn loose_disks(&self, group: &str) -> Result<Vec<String>> {
        // The disks are read first: one that a machine is given in between is then seen to have it.
        let disks = self.client.disks().list().label(GROUP, group).await?;
        let machines = self.client.machines().list().await?;
        let taken: BTreeSet<String> = machines
            .iter()
            .flat_map(|machine| machine.shape.blocks())
            .map(|block| block.disk.to_string())
            .collect();
        Ok(disks
            .into_iter()
            .filter(|disk| disk.labels.contains_key(COPYING) && !disk.frozen)
            .map(|disk| disk.id.to_string())
            .filter(|disk| !taken.contains(disk))
            .collect())
    }

    async fn carry_on(
        &self,
        point: &str,
        disk: &str,
        like: &Member,
        group: &str,
    ) -> Result<String> {
        let mut machine = self
            .client
            .machines()
            .create_from_point(point, disk)
            .name(&like.name)
            .label(GROUP, group);
        for (label, value) in like.labels.iter().filter(|(label, _)| *label != GROUP) {
            machine = machine.label(label, value);
        }
        for net in &like.nets {
            machine = machine.net(net.clone());
        }
        arrived(machine.wait().await?, "starting")
    }
}

/// The addresses of a group's machines, by machine name.
#[cfg(test)]
pub fn addresses(members: &[Member]) -> BTreeMap<String, Vec<String>> {
    let of = |member: &Member| {
        member
            .nets
            .iter()
            .filter_map(|net| net.address.clone())
            .collect()
    };
    members
        .iter()
        .map(|member| (member.name.clone(), of(member)))
        .collect()
}
