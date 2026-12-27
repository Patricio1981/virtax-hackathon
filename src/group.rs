//! Copies a whole group at one instant.
//!
//! The machines are all paused before any is captured, so nothing one of them sends can be in a copy of its receiver
//! and not in a copy of its sender. The copies get the originals' addresses: a guest that finds its address unchanged
//! keeps its link up, and with it every open connection. Two machines cannot hold one address, so the originals have to
//! go before the copies come, and one set of copies has to go before the next.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use futures_util::future::join_all;
use virtax::Egress;

use crate::host::{COPYING, Failure, GROUP, Host, Member, Result};

/// A group as it was at one instant. Any number of copies can be made from it, one set at a time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frozen {
    pub group: String,
    pub members: Vec<FrozenMember>,
    /// How long it took until every machine was paused, for a group that was frozen just now.
    pub still_in: Option<Duration>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrozenMember {
    pub was: Member,
    pub point: String,
}

/// Answers what every step gave, or all the failures of the ones that failed.
pub(crate) fn all<T>(answers: Vec<Result<T>>) -> Result<Vec<T>> {
    let mut good = Vec::new();
    let mut bad = Vec::new();
    for answer in answers {
        match answer {
            Ok(value) => good.push(value),
            Err(Failure(why)) => bad.push(why),
        }
    }
    if bad.is_empty() {
        Ok(good)
    } else {
        Err(Failure(bad.join("; ")))
    }
}

/// Adds what went wrong while putting things back to the failure that made it necessary.
pub fn after<T>(failure: Failure, undone: Result<T>) -> Failure {
    match undone {
        Ok(_) => failure,
        Err(Failure(more)) => Failure(format!("{failure}; and while putting it back: {more}")),
    }
}

fn fit(group: &str, members: &[Member]) -> Result<()> {
    if !members.is_empty() && members.iter().all(|member| member.nets.is_empty()) {
        return Err(Failure(format!(
            "no machine of group {group} has a net, so there is no connection between them to keep"
        )));
    }
    if members.is_empty() {
        return Err(Failure(format!("no machine is in group {group}")));
    }
    for member in members {
        let name = &member.name;
        if !member.running {
            return Err(Failure(format!("{name} is not running")));
        }
        if member.blocks != ["boot"] {
            return Err(Failure(format!(
                "{name} has disks besides its boot disk, which are not copied yet"
            )));
        }
        if member.nets.iter().any(|net| net.address.is_none()) {
            return Err(Failure(format!(
                "{name} has a net without an address to give its copy"
            )));
        }
        let ruled = |net: &virtax::Net| matches!(net.egress, Egress::Rules(_));
        if member.nets.iter().any(ruled) {
            return Err(Failure(format!(
                "{name} has a net with egress rules, which are not copied yet"
            )));
        }
    }
    Ok(())
}

/// Fails when a machine joined the group or left it: what was frozen is then not the group.
async fn still_the_same(host: &impl Host, group: &str, members: &[Member]) -> Result<()> {
    let now = host.members(group).await?;
    let ids = |members: &[Member]| -> BTreeSet<String> {
        members.iter().map(|member| member.id.clone()).collect()
    };
    if ids(&now) == ids(members) {
        Ok(())
    } else {
        Err(Failure(format!(
            "a machine joined group {group} or left it while it was being frozen"
        )))
    }
}

/// Says that the points of a frozen group are to stay after this run.
pub async fn keep(host: &impl Host, frozen: &Frozen) -> Result<()> {
    let keeping = frozen
        .members
        .iter()
        .map(|member| host.keep_point(&member.point, &frozen.group));
    all(join_all(keeping).await).map(drop)
}

/// Removes the points that a run that was cut short left, and answers how many there were.
pub async fn sweep_points(host: &impl Host, group: &str) -> Result<usize> {
    let loose = host.loose_points(group).await?;
    all(join_all(loose.iter().map(|point| host.remove_point(point))).await).map(|gone| gone.len())
}

/// Freezes a running group: pauses all of it, then captures all of it. The machines are left paused.
///
/// When any step fails, the machines run again and no point is left behind.
pub async fn freeze(host: &impl Host, group: &str) -> Result<Frozen> {
    let members = host.members(group).await?;
    fit(group, &members)?;

    let resume =
        || async { all(join_all(members.iter().map(|member| host.resume(&member.id))).await) };
    let began = Instant::now();
    let paused = join_all(members.iter().map(|member| host.pause(&member.id))).await;
    let still_in = began.elapsed();
    if paused.iter().any(Result::is_err) {
        let held = members
            .iter()
            .zip(&paused)
            .filter(|(_, paused)| paused.is_ok());
        let undone = all(join_all(held.map(|(member, _)| host.resume(&member.id))).await);
        return Err(after(all(paused).unwrap_err(), undone));
    }

    let points = join_all(members.iter().map(|member| host.capture(&member.id, group))).await;
    let taken: Vec<String> = points.iter().flatten().cloned().collect();
    let ready = match all(points) {
        Ok(points) => all(join_all(points.iter().map(|point| host.point_ready(point))).await),
        Err(failure) => Err(failure),
    };
    // Looked at only now, so that nothing comes between the pauses and the captures.
    let ready = match ready {
        Ok(_) => still_the_same(host, group, &members).await,
        Err(failure) => Err(failure),
    };
    if let Err(failure) = ready {
        let failure = after(failure, resume().await);
        let dropped = all(join_all(taken.iter().map(|point| host.remove_point(point))).await);
        return Err(after(failure, dropped));
    }

    let members = members
        .into_iter()
        .zip(taken)
        .map(|(was, point)| FrozenMember { was, point })
        .collect();
    Ok(Frozen {
        group: group.to_owned(),
        members,
        still_in: Some(still_in),
    })
}

/// Lets the machines that a [freeze] left paused run again.
pub async fn resume(host: &impl Host, frozen: &Frozen) -> Result<()> {
    let members = frozen.members.iter();
    all(join_all(members.map(|member| host.resume(&member.was.id))).await).map(drop)
}

/// Removes every machine that is in the group now, so that its addresses are free, and the disks that a copy left.
pub async fn clear(host: &impl Host, group: &str) -> Result<()> {
    let members = host.members(group).await?;
    let removed = all(join_all(members.iter().map(|member| host.remove_machine(&member.id))).await);
    let swept = sweep(host, group).await;
    match removed {
        Ok(_) => swept.map(drop),
        Err(failure) => Err(after(failure, swept)),
    }
}

/// Removes the disks that were made for a copy and that no machine took, and answers how many there were.
pub async fn sweep(host: &impl Host, group: &str) -> Result<usize> {
    let loose = host.loose_disks(group).await?;
    all(join_all(loose.iter().map(|disk| host.remove_disk(disk))).await).map(|gone| gone.len())
}

/// A copy's machine as it is asked for: the original, marked as part of a copy that is still being made.
fn in_the_making(was: &Member, group: &str, of: usize) -> Member {
    let mut labels = was.labels.clone();
    labels.insert(GROUP.into(), group.into());
    labels.insert(COPYING.into(), of.to_string());
    Member {
        labels,
        ..was.clone()
    }
}

/// Takes that mark off a copy's machines. Once one of them is without it, the copy is whole.
pub async fn made(host: &impl Host, machines: &[(String, Member)]) -> Result<()> {
    let unmarking = machines.iter().map(async |(id, member)| {
        let mut labels = member.labels.clone();
        labels.remove(COPYING);
        host.set_labels(id, &labels).await
    });
    all(join_all(unmarking).await).map(drop)
}

/// Starts a copy of every machine of a frozen group, together, at the originals' addresses. The group has to have been
/// [cleared](clear).
///
/// When any copy does not start, the ones that did are removed: part of a group is not a copy of it.
pub async fn copy(host: &impl Host, frozen: &Frozen) -> Result<Vec<String>> {
    if !host.members(&frozen.group).await?.is_empty() {
        return Err(Failure(format!(
            "group {} still has machines, which hold its addresses",
            frozen.group
        )));
    }
    // What a copy that was cut short left.
    sweep(host, &frozen.group).await?;
    let disks = join_all(
        frozen
            .members
            .iter()
            .map(|member| host.boot_disk(&member.point, &frozen.group)),
    )
    .await;
    let disks = match all(disks) {
        Ok(disks) => disks,
        Err(failure) => return Err(after(failure, sweep(host, &frozen.group).await)),
    };

    let group = &frozen.group;
    let members = frozen.members.iter();
    let copies: Vec<Member> = members
        .map(|member| in_the_making(&member.was, group, frozen.members.len()))
        .collect();
    let starting = frozen.members.iter().zip(&copies).zip(&disks);
    let started = join_all(
        starting.map(|((member, copy), disk)| host.carry_on(&member.point, disk, copy, group)),
    )
    .await;
    // A machine that was made and did not start is in the group all the same, and takes its disk with it.
    let whole = match all(started) {
        Ok(ids) => {
            let machines: Vec<(String, Member)> = ids.iter().cloned().zip(copies).collect();
            made(host, &machines).await.map(|()| ids)
        }
        Err(failure) => Err(failure),
    };
    match whole {
        Ok(ids) => Ok(ids),
        Err(failure) => Err(after(failure, clear(host, group).await)),
    }
}

/// Removes the points of a frozen group. No more copies can be made of it.
pub async fn forget(host: &impl Host, frozen: &Frozen) -> Result<()> {
    all(join_all(
        frozen
            .members
            .iter()
            .map(|member| host.remove_point(&member.point)),
    )
    .await)
    .map(drop)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    use virtax::Net;

    use super::*;

    /// A server that keeps what it has and what it was asked, and fails the calls it is told to.
    #[derive(Default)]
    pub(crate) struct Fake {
        pub(crate) machines: RefCell<Vec<Member>>,
        /// A machine of no group.
        pub(crate) stranger: RefCell<Option<Member>>,
        points: RefCell<Vec<String>>,
        kept: RefCell<BTreeSet<String>>,
        given_up: RefCell<BTreeSet<String>>,
        /// Joins the group once it is paused.
        pub(crate) late: RefCell<Option<Member>>,
        pub(crate) disks: RefCell<Vec<String>>,
        pub(crate) asked: RefCell<Vec<String>>,
        fails: Vec<String>,
    }

    impl Fake {
        pub(crate) fn with_three_nodes() -> Self {
            let node = |n: u8| Member {
                id: format!("m{n}"),
                name: format!("node-{n}"),
                running: true,
                nets: vec![Net::new("eth0", "net").address(format!("10.0.0.{n}"))],
                blocks: vec!["boot".into()],
                labels: BTreeMap::from([("role".into(), "db".into()), (GROUP.into(), "g".into())]),
            };
            Self {
                machines: RefCell::new((1..=3).map(node).collect()),
                disks: RefCell::new((1..=3).map(|n| format!("d-of-m{n}")).collect()),
                ..Self::default()
            }
        }

        pub(crate) fn failing(mut self, call: &str) -> Self {
            self.fails.push(call.into());
            self
        }

        fn is_taken(&self, disk: &str) -> bool {
            let machines = self.machines.borrow();
            machines
                .iter()
                .any(|has| disk == format!("d-of-{}", has.id))
        }

        /// How many disks no machine has, whether or not a run could tell.
        pub(crate) fn strays(&self) -> usize {
            let disks = self.disks.borrow();
            disks.iter().filter(|disk| !self.is_taken(disk)).count()
        }

        /// Nothing fails any more.
        pub(crate) fn mend(&mut self) {
            self.fails.clear();
        }

        /// Refuses an address that a net has already, as the cluster does.
        fn free(&self, wanted: &[Net]) -> Result<()> {
            let machines = self.machines.borrow();
            let stranger = self.stranger.borrow();
            let all = machines.iter().chain(stranger.iter());
            let mut held = all.flat_map(|machine| &machine.nets);
            match held.find(|net| wanted.iter().any(|want| want.address == net.address)) {
                Some(net) => Err(Failure(format!("{:?} is taken", net.address))),
                None => Ok(()),
            }
        }

        async fn ask(&self, call: String) -> Result<()> {
            // Lets the calls made together take turns, as they would over a network.
            tokio::task::yield_now().await;
            let fails = self.fails.contains(&call);
            self.asked.borrow_mut().push(call.clone());
            if fails {
                Err(Failure(format!("{call} failed")))
            } else {
                Ok(())
            }
        }

        fn set_running(&self, id: &str, running: bool) {
            self.change(id, |machine| machine.running = running);
        }

        fn change(&self, id: &str, change: impl Fn(&mut Member)) {
            let mut machines = self.machines.borrow_mut();
            machines
                .iter_mut()
                .filter(|machine| machine.id == id)
                .for_each(change);
        }

        fn all_running(&self) -> bool {
            self.machines.borrow().iter().all(|machine| machine.running)
        }

        fn last(&self, what: &str) -> usize {
            self.asked
                .borrow()
                .iter()
                .rposition(|call| call.starts_with(what))
                .unwrap()
        }

        fn first(&self, what: &str) -> usize {
            self.asked
                .borrow()
                .iter()
                .position(|call| call.starts_with(what))
                .unwrap()
        }
    }

    impl Host for Fake {
        async fn everyone(&self, _: &str) -> Result<Vec<Member>> {
            let mut everyone = self.machines.borrow().clone();
            everyone.sort_by(|a, b| a.name.cmp(&b.name));
            Ok(everyone)
        }
        async fn set_labels(&self, machine: &str, labels: &BTreeMap<String, String>) -> Result<()> {
            let what = if labels.contains_key(crate::host::ASIDE) {
                "mark"
            } else if machine.starts_with("c-") {
                "made"
            } else {
                "unmark"
            };
            // A copy's id is not known before it is made, so that is told by its point.
            let (what, machine_said) = match machine.rsplit_once('-') {
                Some((point, _)) if what == "made" => (what, point),
                _ => (what, machine),
            };
            self.ask(format!("{what} {machine_said}")).await?;
            self.change(machine, |machine| machine.labels.clone_from(labels));
            Ok(())
        }
        async fn unplug(&self, machine: &str, net: &str) -> Result<()> {
            self.ask(format!("unplug {machine}")).await?;
            self.change(machine, |machine| {
                machine.nets.retain(|has| has.name != net)
            });
            Ok(())
        }
        async fn plug(&self, machine: &str, net: &Net) -> Result<()> {
            self.ask(format!("plug {machine}")).await?;
            self.free(std::slice::from_ref(net))?;
            self.change(machine, |machine| machine.nets.push(net.clone()));
            Ok(())
        }
        async fn pause(&self, machine: &str) -> Result<()> {
            self.ask(format!("pause {machine}")).await?;
            self.set_running(machine, false);
            Ok(())
        }
        async fn resume(&self, machine: &str) -> Result<()> {
            self.ask(format!("resume {machine}")).await?;
            self.set_running(machine, true);
            Ok(())
        }
        async fn capture(&self, machine: &str, _: &str) -> Result<String> {
            self.ask(format!("capture {machine}")).await?;
            if let Some(late) = self.late.borrow_mut().take() {
                self.machines.borrow_mut().push(late);
            }
            let point = format!("p-{machine}");
            self.points.borrow_mut().push(point.clone());
            Ok(point)
        }
        async fn point_ready(&self, point: &str) -> Result<()> {
            self.ask(format!("ready {point}")).await?;
            if self.points.borrow().iter().any(|have| have == point) {
                Ok(())
            } else {
                Err(Failure(format!("no such point {point}")))
            }
        }
        async fn network_exists(&self, network: &str) -> Result<()> {
            self.ask(format!("network {network}")).await
        }
        async fn remove_point(&self, point: &str) -> Result<()> {
            self.points.borrow_mut().retain(|have| have != point);
            Ok(())
        }
        async fn keep_point(&self, point: &str, _: &str) -> Result<()> {
            self.kept.borrow_mut().insert(point.into());
            Ok(())
        }
        async fn loose_points(&self, _: &str) -> Result<Vec<String>> {
            let (points, kept) = (self.points.borrow(), self.kept.borrow());
            Ok(points
                .iter()
                .filter(|point| !kept.contains(*point))
                .cloned()
                .collect())
        }
        async fn crash(&self, machine: &str) -> Result<()> {
            self.ask(format!("crash {machine}")).await
        }
        async fn start(&self, machine: &str) -> Result<()> {
            self.ask(format!("boot {machine}")).await
        }
        async fn run(&self, machine: &str, command: &[&str]) -> Result<()> {
            self.ask(format!("run {machine} {}", command.join(" ")))
                .await
        }
        async fn remove_machine(&self, machine: &str) -> Result<()> {
            self.ask(format!("remove {machine}")).await?;
            self.machines.borrow_mut().retain(|have| have.id != machine);
            self.ask(format!("remove the disk of {machine}")).await?;
            self.disks
                .borrow_mut()
                .retain(|disk| *disk != format!("d-of-{machine}"));
            Ok(())
        }
        async fn boot_disk(&self, point: &str, _: &str) -> Result<String> {
            self.ask(format!("disk {point}")).await?;
            let disk = format!("d-of-c-{point}");
            self.disks.borrow_mut().push(disk.clone());
            Ok(disk)
        }
        async fn remove_disk(&self, disk: &str) -> Result<()> {
            self.disks.borrow_mut().retain(|have| have != disk);
            Ok(())
        }
        async fn loose_disks(&self, _: &str) -> Result<Vec<String>> {
            let given_up = self.given_up.borrow();
            let disks = self.disks.borrow();
            let marked = |disk: &String| disk.starts_with("d-of-c-") || given_up.contains(disk);
            let loose = disks
                .iter()
                .filter(|disk| marked(disk) && !self.is_taken(disk));
            Ok(loose.cloned().collect())
        }
        async fn give_up_disk(&self, machine: &str, _: &str) -> Result<()> {
            self.ask(format!("give up {machine}")).await?;
            let mut given_up = self.given_up.borrow_mut();
            given_up.insert(format!("d-of-{machine}"));
            Ok(())
        }
        async fn carry_on(
            &self,
            point: &str,
            disk: &str,
            like: &Member,
            _: &str,
        ) -> Result<String> {
            self.ask(format!("create {point}")).await?;
            self.free(&like.nets)?;
            let next = self.asked.borrow().len();
            let id = format!("c-{point}-{next}");
            self.remove_disk(disk).await?;
            self.disks.borrow_mut().push(format!("d-of-{id}"));
            // Made before it starts, as the cluster does: a failed start leaves a machine.
            self.machines.borrow_mut().push(Member {
                id: id.clone(),
                running: false,
                ..like.clone()
            });
            self.ask(format!("start {point}")).await?;
            self.set_running(&id, true);
            Ok(id)
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn everything_is_paused_before_anything_is_captured() {
        let host = Fake::with_three_nodes();
        let frozen = freeze(&host, "g").await.unwrap();
        assert!(host.last("pause") < host.first("capture"));
        assert_eq!(frozen.members.len(), 3);
        for member in &frozen.members {
            assert_eq!(member.point, format!("p-{}", member.was.id));
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_machine_that_joins_too_late_is_noticed() {
        let host = Fake::with_three_nodes();
        let mut late = host.machines.borrow()[0].clone();
        late.id = "m4".into();
        *host.late.borrow_mut() = Some(late);
        let Failure(why) = freeze(&host, "g").await.unwrap_err();
        assert!(why.contains("joined group g"), "{why}");
        assert!(host.all_running() && host.points.borrow().is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn only_the_points_that_nobody_kept_are_swept() {
        let host = Fake::with_three_nodes();
        let frozen = freeze(&host, "g").await.unwrap();
        keep(&host, &frozen).await.unwrap();
        assert_eq!(sweep_points(&host, "g").await.unwrap(), 0);
        host.kept.borrow_mut().clear();
        assert_eq!(sweep_points(&host, "g").await.unwrap(), 3);
        assert!(host.points.borrow().is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_frozen_group_can_run_on() {
        let host = Fake::with_three_nodes();
        let frozen = freeze(&host, "g").await.unwrap();
        assert!(
            host.machines
                .borrow()
                .iter()
                .all(|machine| !machine.running)
        );
        resume(&host, &frozen).await.unwrap();
        assert!(host.all_running());
        assert_eq!(host.points.borrow().len(), 3);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn copies_take_the_originals_places_again_and_again() {
        let host = Fake::with_three_nodes();
        let before = crate::host::addresses(&host.members("g").await.unwrap());
        let frozen = freeze(&host, "g").await.unwrap();
        assert!(
            copy(&host, &frozen).await.is_err(),
            "the originals still hold the addresses"
        );
        for _ in 0..5 {
            clear(&host, "g").await.unwrap();
            copy(&host, &frozen).await.unwrap();
            assert_eq!(
                crate::host::addresses(&host.members("g").await.unwrap()),
                before
            );
            assert!(host.all_running());
        }
        clear(&host, "g").await.unwrap();
        forget(&host, &frozen).await.unwrap();
        assert!(host.machines.borrow().is_empty());
        assert!(host.points.borrow().is_empty());
        assert!(host.disks.borrow().is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_freeze_leaves_the_group_running_and_nothing_behind() {
        for call in ["pause m2", "capture m2", "ready p-m2"] {
            let host = Fake::with_three_nodes().failing(call);
            let Failure(why) = freeze(&host, "g").await.unwrap_err();
            assert_eq!(why, format!("{call} failed"));
            assert!(host.all_running(), "{call}");
            assert!(host.points.borrow().is_empty(), "{call}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_failure_to_put_things_back_is_told_too() {
        let host = Fake::with_three_nodes()
            .failing("capture m1")
            .failing("resume m3");
        let Failure(why) = freeze(&host, "g").await.unwrap_err();
        assert!(
            why.contains("capture m1 failed") && why.contains("resume m3 failed"),
            "{why}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn part_of_a_group_is_never_left_as_a_copy() {
        for call in ["disk p-m2", "start p-m2"] {
            let host = Fake::with_three_nodes().failing(call);
            let frozen = freeze(&host, "g").await.unwrap();
            clear(&host, "g").await.unwrap();
            assert!(copy(&host, &frozen).await.is_err());
            assert!(host.machines.borrow().is_empty(), "{call}");
            assert!(host.disks.borrow().is_empty(), "{call}");
            assert_eq!(
                host.points.borrow().len(),
                3,
                "the points are kept for another try"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_group_that_cannot_be_copied_whole_is_not_touched() {
        let stopped: fn(&mut Member) = |member| member.running = false;
        let second_disk: fn(&mut Member) = |member| member.blocks.push("data".into());
        let no_address: fn(&mut Member) = |member| member.nets[0].address = None;
        let rules: fn(&mut Member) = |member| member.nets[0].egress = Egress::Rules(Vec::new());
        let host = Fake::with_three_nodes();
        for machine in host.machines.borrow_mut().iter_mut() {
            machine.nets.clear();
        }
        assert!(freeze(&host, "g").await.is_err(), "nothing connects them");
        for spoil in [stopped, second_disk, no_address, rules] {
            let host = Fake::with_three_nodes();
            spoil(&mut host.machines.borrow_mut()[1]);
            assert!(freeze(&host, "g").await.is_err());
            assert!(host.asked.borrow().is_empty());
        }
        assert!(freeze(&Fake::default(), "g").await.is_err());
    }
}
