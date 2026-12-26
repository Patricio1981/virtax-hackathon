//! Copies a whole group at one instant.
//!
//! The machines are all paused before any is captured, so nothing one of them sends can be in a copy of its receiver
//! and not in a copy of its sender. The copies get the originals' addresses: a guest that finds its address unchanged
//! keeps its link up, and with it every open connection. Two machines cannot hold one address, so the originals have to
//! go before the copies come, and one set of copies has to go before the next.

use std::collections::BTreeSet;

use futures_util::future::join_all;

use crate::host::{Failure, Host, Member, Result};

/// A group as it was at one instant. Any number of copies can be made from it, one set at a time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frozen {
    pub group: String,
    pub members: Vec<FrozenMember>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrozenMember {
    pub was: Member,
    pub point: String,
}

/// Answers what every step gave, or all the failures of the ones that failed.
fn all<T>(answers: Vec<Result<T>>) -> Result<Vec<T>> {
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
fn after(failure: Failure, undone: Result<Vec<()>>) -> Failure {
    match undone {
        Ok(_) => failure,
        Err(Failure(more)) => Failure(format!("{failure}; and while putting it back: {more}")),
    }
}

fn fit(group: &str, members: &[Member]) -> Result<()> {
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
    }
    Ok(())
}

/// Freezes a running group: pauses all of it, then captures all of it. The machines are left paused.
///
/// When any step fails, the machines run again and no point is left behind.
pub async fn freeze(host: &impl Host, group: &str) -> Result<Frozen> {
    let members = host.members(group).await?;
    fit(group, &members)?;

    let resume =
        || async { all(join_all(members.iter().map(|member| host.resume(&member.id))).await) };
    let paused = join_all(members.iter().map(|member| host.pause(&member.id))).await;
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
    })
}

/// Lets the machines that a [freeze] left paused run again.
pub async fn resume(host: &impl Host, frozen: &Frozen) -> Result<()> {
    let members = frozen.members.iter();
    all(join_all(members.map(|member| host.resume(&member.was.id))).await).map(drop)
}

/// Removes every machine that is in the group now, so that its addresses are free.
pub async fn clear(host: &impl Host, group: &str) -> Result<()> {
    let members = host.members(group).await?;
    all(join_all(members.iter().map(|member| host.remove_machine(&member.id))).await).map(drop)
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
    let disks = join_all(
        frozen
            .members
            .iter()
            .map(|member| host.boot_disk(&member.point, &frozen.group)),
    )
    .await;
    let made: Vec<String> = disks.iter().flatten().cloned().collect();
    let disks = match all(disks) {
        Ok(disks) => disks,
        Err(failure) => {
            let dropped = all(join_all(made.iter().map(|disk| host.remove_disk(disk))).await);
            return Err(after(failure, dropped));
        }
    };

    let starting = frozen.members.iter().zip(&disks);
    let started = join_all(
        starting
            .map(|(member, disk)| host.carry_on(&member.point, disk, &member.was, &frozen.group)),
    )
    .await;
    // A machine that was made and did not start is in the group all the same, and takes its disk with it.
    if started.iter().any(Result::is_err) {
        let cleared = clear(host, &frozen.group).await.map(|()| Vec::new());
        return Err(after(all(started).unwrap_err(), cleared));
    }
    all(started)
}

/// Removes the machines the group has now, to make way for a copy.
///
/// They go with their disks, for good. So everything the copy is made from is looked for first, and when any of it is
/// missing the group is left as it is.
pub async fn make_way(host: &impl Host, frozen: &Frozen) -> Result<()> {
    let members = frozen.members.iter();
    let mut there = join_all(members.map(|member| host.point_ready(&member.point))).await;
    let nets = frozen.members.iter().flat_map(|member| &member.was.nets);
    let networks: BTreeSet<&str> = nets.map(|net| net.network.as_str()).collect();
    there.extend(join_all(networks.iter().map(|net| host.network_exists(net))).await);
    all(there).map_err(|Failure(why)| {
        Failure(format!(
            "what the copy is made from is not all there, so nothing was removed: {why}"
        ))
    })?;
    clear(host, &frozen.group).await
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

    use virtax::Net;

    use super::*;

    /// A server that keeps what it has and what it was asked, and fails the calls it is told to.
    #[derive(Default)]
    pub(crate) struct Fake {
        pub(crate) machines: RefCell<Vec<Member>>,
        points: RefCell<Vec<String>>,
        disks: RefCell<Vec<String>>,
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
            };
            Self {
                machines: RefCell::new((1..=3).map(node).collect()),
                ..Self::default()
            }
        }

        pub(crate) fn failing(mut self, call: &str) -> Self {
            self.fails.push(call.into());
            self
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
            for machine in self
                .machines
                .borrow_mut()
                .iter_mut()
                .filter(|machine| machine.id == id)
            {
                machine.running = running;
            }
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
        async fn members(&self, _: &str) -> Result<Vec<Member>> {
            Ok(self.machines.borrow().clone())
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
        async fn carry_on(&self, point: &str, _: &str, like: &Member, _: &str) -> Result<String> {
            let id = format!("c-{point}");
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
    async fn a_group_is_not_removed_for_a_copy_that_cannot_be_made() {
        // The points are gone, as after `down`, and then the network is.
        for (call, forgotten) in [("", true), ("network net", false)] {
            let host = Fake::with_three_nodes().failing(call);
            let frozen = freeze(&host, "g").await.unwrap();
            resume(&host, &frozen).await.unwrap();
            if forgotten {
                forget(&host, &frozen).await.unwrap();
            }
            let before = host.members("g").await.unwrap();
            let Failure(why) = make_way(&host, &frozen).await.unwrap_err();
            assert!(why.contains("nothing was removed"), "{why}");
            assert_eq!(host.members("g").await.unwrap(), before);
            assert!(host.all_running());
        }

        let host = Fake::with_three_nodes();
        let frozen = freeze(&host, "g").await.unwrap();
        for _ in 0..2 {
            make_way(&host, &frozen).await.unwrap();
            copy(&host, &frozen).await.unwrap();
            assert_eq!(host.members("g").await.unwrap().len(), 3);
        }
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
        for spoil in [stopped, second_disk, no_address] {
            let host = Fake::with_three_nodes();
            spoil(&mut host.machines.borrow_mut()[1]);
            assert!(freeze(&host, "g").await.is_err());
            assert!(host.asked.borrow().is_empty());
        }
        assert!(freeze(&Fake::default(), "g").await.is_err());
    }
}
