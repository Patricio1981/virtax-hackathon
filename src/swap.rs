//! Puts a copy in the place of a group, and loses neither when that does not work.
//!
//! Two machines cannot hold one address, so the group has to let go of its own before the copy can start. It is not
//! removed for that: it is set aside, which means paused, with its nets taken away. Only once the whole copy runs are
//! the machines that were set aside removed, and whatever goes wrong before then, they are put back.
//!
//! What it takes to put a machine back is kept in labels on the machine itself, so that a run that was cut short can
//! be ended by another: see [`back`].

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use futures_util::future::join_all;
use virtax::{Egress, Net};

use crate::group::{Frozen, after, all, copy, made, sweep};
use crate::host::{ASIDE, COPYING, Failure, Host, Member, Result};

/// What the mark says of a machine that ran when it was set aside.
const RAN: &str = "ran";
/// And of one that did not.
const STILL: &str = "still";
/// The copy runs, and the machine is only waiting to be removed.
const DONE: &str = "done";

fn key(net: &str) -> String {
    format!("{ASIDE}.{net}")
}

fn is_mark(label: &str) -> bool {
    label
        .strip_prefix(ASIDE)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
}

/// A net in words: its network, its address, whether it lets anything out, and its names.
fn words(net: &Net) -> Result<String> {
    let out = match net.egress {
        Egress::Everything => "out",
        Egress::Nothing => "in",
        Egress::Rules(_) => {
            return Err(Failure(format!(
                "net {} has egress rules, which could not be given back to it",
                net.name
            )));
        }
    };
    let address = net.address.as_deref().ok_or_else(|| {
        Failure(format!(
            "net {} has no address to give back to it",
            net.name
        ))
    })?;
    let mut words = vec![net.network.as_str(), address, out];
    words.extend(net.names.iter().map(String::as_str));
    Ok(words.join(" "))
}

fn net(name: &str, said: &str) -> Result<Net> {
    let mut words = said.split(' ');
    let (Some(network), Some(address), Some(out)) = (words.next(), words.next(), words.next())
    else {
        return Err(Failure(format!(
            "the mark of net {name} is not one: {said}"
        )));
    };
    let egress = if out == "out" {
        Egress::Everything
    } else {
        Egress::Nothing
    };
    let mut net = Net::new(name, network).address(address).egress(egress);
    net.names = words.map(str::to_owned).collect();
    Ok(net)
}

/// `held` are the machines that were running until this run paused them to freeze them.
fn marked(member: &Member, held: &BTreeSet<&str>) -> Result<BTreeMap<String, String>> {
    let mut labels = member.labels.clone();
    let ran = member.running || held.contains(member.id.as_str());
    let ran = if ran { RAN } else { STILL };
    labels.insert(ASIDE.into(), ran.into());
    for net in &member.nets {
        labels.insert(key(&net.name), words(net)?);
    }
    Ok(labels)
}

/// The nets a machine that was set aside does not have back yet.
fn missing(member: &Member) -> Result<Vec<Net>> {
    let marks = member.labels.iter().filter_map(|(label, said)| {
        let name = label.strip_prefix(ASIDE)?.strip_prefix('.')?;
        Some((name, said))
    });
    marks
        .filter(|(name, _)| member.nets.iter().all(|net| net.name != *name))
        .map(|(name, said)| net(name, said))
        .collect()
}

async fn aside(host: &impl Host, group: &str) -> Result<Vec<Member>> {
    let mut everyone = host.everyone(group).await?;
    everyone.retain(Member::is_aside);
    Ok(everyone)
}

/// Every machine is marked before any is touched, so a machine without a net says that all of them have their mark.
async fn set_aside(host: &impl Host, members: &[Member], held: &BTreeSet<&str>) -> Result<()> {
    let marks = members.iter().map(|member| marked(member, held));
    let marks = marks.collect::<Result<Vec<_>>>()?;
    let marking = members.iter().zip(&marks);
    all(join_all(marking.map(|(member, mark)| host.set_labels(&member.id, mark))).await)?;
    let running = members.iter().filter(|member| member.running);
    all(join_all(running.map(|member| host.pause(&member.id))).await)?;
    let letting_go = members.iter().map(async |member| -> Result<()> {
        for net in &member.nets {
            host.unplug(&member.id, &net.name).await?;
        }
        Ok(())
    });
    all(join_all(letting_go).await).map(drop)
}

/// Gives the machines that were set aside their nets again and lets the ones that ran run. No mark goes before all of
/// that is done.
async fn put_back(host: &impl Host, group: &str) -> Result<()> {
    let aside = aside(host, group).await?;
    let returning = aside.iter().map(async |member| -> Result<()> {
        for net in missing(member)? {
            host.plug(&member.id, &net).await?;
        }
        if !member.running && member.labels.get(ASIDE).is_some_and(|mark| mark == RAN) {
            host.resume(&member.id).await?;
        }
        Ok(())
    });
    all(join_all(returning).await)?;
    let unmarking = aside.iter().map(async |member| {
        let mut labels = member.labels.clone();
        labels.retain(|label, _| !is_mark(label));
        host.set_labels(&member.id, &labels).await
    });
    all(join_all(unmarking).await).map(drop)
}

/// Removes the machines that were set aside, now that a copy runs in their place. They are all told so first: from
/// then on they are never put back.
async fn let_go(host: &impl Host, group: &str) -> Result<()> {
    let aside = aside(host, group).await?;
    let telling = aside.iter().map(async |member| {
        let mut labels = member.labels.clone();
        labels.insert(ASIDE.into(), DONE.into());
        host.set_labels(&member.id, &labels).await
    });
    all(join_all(telling).await)?;
    // A machine goes before its disk does, so a run can be cut short between the two.
    let giving_up = aside
        .iter()
        .map(|member| host.give_up_disk(&member.id, group));
    all(join_all(giving_up).await)?;
    all(join_all(aside.iter().map(|member| host.remove_machine(&member.id))).await)?;
    sweep(host, group).await.map(drop)
}

/// Looks for everything a copy is made from.
async fn all_there(host: &impl Host, frozen: &Frozen) -> Result<()> {
    let members = frozen.members.iter();
    let mut there = join_all(members.map(|member| host.point_ready(&member.point))).await;
    let nets = frozen.members.iter().flat_map(|member| &member.was.nets);
    let networks: BTreeSet<&str> = nets.map(|net| net.network.as_str()).collect();
    there.extend(join_all(networks.iter().map(|net| host.network_exists(net))).await);
    all(there).map(drop)
}

/// Starts a copy in the place of the machines the group has now, and removes those once all of it runs. Answers the
/// copy's machines and how long they took to run.
///
/// When it fails, the group has the machines it had, with their disks, and those that ran run. The connections between
/// them may be gone, since they were without their nets for a while.
pub async fn replace(host: &impl Host, frozen: &Frozen) -> Result<(Vec<String>, Duration)> {
    let group = &frozen.group;
    let half_done = |member: &Member| member.is_aside() || member.labels.contains_key(COPYING);
    if host.everyone(group).await?.iter().any(half_done) {
        return Err(Failure(format!(
            "an earlier run on group {group} was cut short; end it with `midsentence --group {group} back`"
        )));
    }
    let unchanged = |Failure(why)| Failure(format!("the group was left as it is: {why}"));
    all_there(host, frozen).await.map_err(unchanged)?;

    let members = host.members(group).await?;
    let held = match frozen.still_in {
        Some(_) => frozen
            .members
            .iter()
            .map(|member| member.was.id.as_str())
            .collect(),
        None => BTreeSet::new(),
    };
    let mut began = Instant::now();
    let copied = match set_aside(host, &members, &held).await {
        Ok(()) => {
            began = Instant::now();
            copy(host, frozen).await
        }
        Err(failure) => Err(failure),
    };
    let took = began.elapsed();
    match copied {
        Ok(machines) => match let_go(host, group).await {
            Ok(()) => Ok((machines, took)),
            Err(Failure(why)) => Err(Failure(format!(
                "the copy runs, and the machines it replaced could not all be removed: {why}; \
                 `midsentence --group {group} back` tries again"
            ))),
        },
        Err(Failure(why)) => match put_back(host, group).await {
            Ok(()) => Err(Failure(format!(
                "no copy was started, and the group has its own machines back: {why}"
            ))),
            Err(more) => Err(after(
                Failure(format!(
                    "no copy was started: {why}; the group's own machines are all there, and \
                     `midsentence --group {group} back` tries again to put them back"
                )),
                Err::<(), _>(more),
            )),
        },
    }
}

/// How a run that was cut short was ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Back {
    /// There was none.
    Nothing,
    /// The group has its own machines again.
    PutBack,
    /// The copy ran already, and what it replaced is removed.
    LetGo,
    /// Only leavings were there: part of a copy that was to replace nothing, or disks. They are removed.
    Swept,
}

/// Whether all of a copy ran, going by the marks it has left. Its machines lose their mark once all of them run, so one
/// without it says as much for the others.
fn whole(copies: &[Member]) -> bool {
    let of = copies.iter().find_map(|member| member.labels.get(COPYING));
    let Some(of) = of else {
        return !copies.is_empty();
    };
    let begun_to_lose_it = copies
        .iter()
        .any(|member| !member.labels.contains_key(COPYING));
    *of == copies.len().to_string()
        && (begun_to_lose_it || copies.iter().all(|member| member.running))
}

/// Ends a [`replace`] that was cut short, wherever that was.
pub async fn back(host: &impl Host, group: &str) -> Result<Back> {
    let everyone = host.everyone(group).await?;
    let (aside, others): (Vec<Member>, Vec<Member>) =
        everyone.into_iter().partition(Member::is_aside);
    let missing = aside.iter().map(missing).collect::<Result<Vec<_>>>()?;
    let is_done = |member: &Member| member.labels.get(ASIDE).is_some_and(|mark| mark == DONE);
    // A copy is begun only once every machine it replaces is marked and has no net. Before that, a machine without a
    // mark is the group's own.
    let begun = others
        .iter()
        .any(|member| member.labels.contains_key(COPYING))
        || missing.iter().any(|nets| !nets.is_empty());
    if aside.iter().any(is_done) || (begun && whole(&others)) {
        let copies: Vec<(String, Member)> = others
            .into_iter()
            .filter(|member| member.labels.contains_key(COPYING))
            .map(|member| (member.id.clone(), member))
            .collect();
        made(host, &copies).await?;
        let_go(host, group).await?;
        return Ok(Back::LetGo);
    }
    // Once a copy is begun, all that is not aside is of it, with its mark or without.
    let part = others.iter().filter(|_| begun);
    let part = all(join_all(part.map(|member| host.remove_machine(&member.id))).await)?;
    let swept = part.len() + sweep(host, group).await?;
    if aside.is_empty() {
        return Ok(if swept > 0 {
            Back::Swept
        } else {
            Back::Nothing
        });
    }
    put_back(host, group).await?;
    Ok(Back::PutBack)
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::pin::pin;
    use std::task::Poll;

    use super::*;
    use crate::group::tests::Fake;
    use crate::group::{clear, forget, freeze, resume};

    async fn frozen_and_running(host: &Fake) -> (Frozen, Vec<Member>) {
        let frozen = freeze(host, "g").await.unwrap();
        resume(host, &frozen).await.unwrap();
        (frozen, host.everyone("g").await.unwrap())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_copy_takes_the_groups_place_again_and_again() {
        let host = Fake::with_three_nodes();
        let (frozen, before) = frozen_and_running(&host).await;
        for _ in 0..3 {
            let (machines, _) = replace(&host, &frozen).await.unwrap();
            let now = host.everyone("g").await.unwrap();
            assert_eq!(machines.len(), 3);
            assert_eq!(now.len(), 3);
            for (now, before) in now.iter().zip(&before) {
                assert!(now.id != before.id && now.running);
                assert_eq!((&now.nets, &now.labels), (&before.nets, &before.labels));
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn whatever_fails_the_group_has_its_machines() {
        for call in [
            "network net",
            "ready p-m2",
            "mark m2",
            "pause m2",
            "unplug m2",
            "disk p-m2",
            "create p-m2",
            "made c-p-m2",
            "start p-m1",
            "start p-m2",
        ] {
            let mut host = Fake::with_three_nodes();
            let (frozen, before) = frozen_and_running(&host).await;
            host = host.failing(call);
            let Failure(why) = replace(&host, &frozen).await.unwrap_err();
            assert!(why.contains(&format!("{call} failed")), "{why}");
            assert_eq!(host.everyone("g").await.unwrap(), before, "{call}");
            assert_eq!(host.strays(), 0, "{call}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_group_stays_when_its_copy_is_gone_or_its_address_is_taken() {
        let host = Fake::with_three_nodes();
        let (frozen, before) = frozen_and_running(&host).await;
        forget(&host, &frozen).await.unwrap();
        assert!(replace(&host, &frozen).await.is_err());
        assert_eq!(host.everyone("g").await.unwrap(), before);

        // One of the machines is in another group now, and keeps its address there.
        let host = Fake::with_three_nodes();
        let (frozen, _) = frozen_and_running(&host).await;
        let stranger = host.machines.borrow_mut().remove(1);
        *host.stranger.borrow_mut() = Some(stranger);
        let before = host.everyone("g").await.unwrap();
        let Failure(why) = replace(&host, &frozen).await.unwrap_err();
        assert!(why.contains("has its own machines back"), "{why}");
        assert_eq!(host.everyone("g").await.unwrap(), before);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn what_could_not_be_put_back_is_put_back_later() {
        let host = Fake::with_three_nodes();
        let (frozen, before) = frozen_and_running(&host).await;
        let mut host = host.failing("start p-m2").failing("plug m3");
        let Failure(why) = replace(&host, &frozen).await.unwrap_err();
        assert!(
            why.contains("back`") && why.contains("plug m3 failed"),
            "{why}"
        );
        assert!(
            replace(&host, &frozen).await.is_err(),
            "not before it is ended"
        );
        host.mend();
        assert_eq!(back(&host, "g").await.unwrap(), Back::PutBack);
        assert_eq!(host.everyone("g").await.unwrap(), before);
        assert_eq!(back(&host, "g").await.unwrap(), Back::Nothing);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_run_cut_short_anywhere_leaves_the_group_or_the_copy_whole() {
        assert_eq!(
            cut_everywhere(None).await,
            [Back::Nothing, Back::PutBack, Back::LetGo, Back::Swept]
        );
        assert_eq!(
            cut_everywhere(Some("start p-m2")).await,
            [Back::Nothing, Back::PutBack]
        );
    }

    /// Cuts a run after every step it takes, ends it, and tells which ends there were.
    async fn cut_everywhere(failing: Option<&str>) -> Vec<Back> {
        let mut ends = Vec::new();
        for steps in 0.. {
            let mut host = Fake::with_three_nodes();
            let (frozen, before) = frozen_and_running(&host).await;
            if let Some(call) = failing {
                host = host.failing(call);
            }
            let ended = {
                let mut run = pin!(replace(&host, &frozen));
                let mut ended = false;
                for _ in 0..steps {
                    let polled = poll_fn(|context| Poll::Ready(run.as_mut().poll(context))).await;
                    if polled.is_ready() {
                        ended = true;
                        break;
                    }
                }
                ended
            };
            host.mend();
            let how = back(&host, "g").await.unwrap();
            let now = host.everyone("g").await.unwrap();
            let copied = now.iter().all(|member| member.id.starts_with("c-"));
            assert!(
                copied && failing.is_none() || now == before,
                "after {steps} steps: {now:?}"
            );
            assert_eq!(now.len(), 3, "after {steps} steps");
            assert_eq!(host.strays(), 0, "after {steps} steps");
            assert!(
                now.iter()
                    .all(|member| member.running && !member.is_aside())
            );
            if !ends.contains(&how) {
                ends.push(how);
            }
            if ended {
                break;
            }
        }
        ends
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_whole_copy_is_never_removed_for_what_it_replaced() {
        let host = Fake::with_three_nodes();
        let (frozen, _) = frozen_and_running(&host).await;
        let members = host.members("g").await.unwrap();
        // Cut after the copy ran and before the machines it replaces were told so.
        set_aside(&host, &members, &BTreeSet::new()).await.unwrap();
        copy(&host, &frozen).await.unwrap();
        assert_eq!(back(&host, "g").await.unwrap(), Back::LetGo);
        let now = host.everyone("g").await.unwrap();
        assert!(now.len() == 3 && now.iter().all(|member| member.id.starts_with("c-")));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn what_is_left_of_a_copy_is_not_taken_for_all_of_it() {
        let host = Fake::with_three_nodes();
        let (frozen, before) = frozen_and_running(&host).await;
        let members = host.members("g").await.unwrap();
        set_aside(&host, &members, &BTreeSet::new()).await.unwrap();
        let copies = copy(&host, &frozen).await.unwrap();
        // One has lost its mark, one still has it, and the third is gone.
        let mut marked = host.members("g").await.unwrap()[1].clone();
        marked.labels.insert(COPYING.into(), "3".into());
        host.set_labels(&marked.id, &marked.labels).await.unwrap();
        host.remove_machine(&copies[2]).await.unwrap();
        assert_eq!(back(&host, "g").await.unwrap(), Back::PutBack);
        assert_eq!(host.everyone("g").await.unwrap(), before);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn part_of_a_copy_that_replaces_nothing_is_swept() {
        let mut ends = BTreeSet::new();
        for steps in 0..40 {
            let host = Fake::with_three_nodes();
            let (frozen, _) = frozen_and_running(&host).await;
            clear(&host, "g").await.unwrap();
            {
                let mut run = pin!(replace(&host, &frozen));
                for _ in 0..steps {
                    if poll_fn(|context| Poll::Ready(run.as_mut().poll(context)))
                        .await
                        .is_ready()
                    {
                        break;
                    }
                }
            }
            let how = back(&host, "g").await.unwrap();
            let now = host.everyone("g").await.unwrap();
            assert!(now.is_empty() || now.len() == 3, "after {steps} steps");
            assert_eq!(now.is_empty(), host.disks.borrow().is_empty());
            assert!(
                now.iter()
                    .all(|member| !member.labels.contains_key(COPYING))
            );
            assert_eq!(back(&host, "g").await.unwrap(), Back::Nothing);
            ends.insert(format!("{how:?}"));
        }
        assert_eq!(ends, ["LetGo", "Nothing", "Swept"].map(String::from).into());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn originals_that_were_frozen_just_now_run_again() {
        let mut host = Fake::with_three_nodes();
        let before = host.everyone("g").await.unwrap();
        let frozen = freeze(&host, "g").await.unwrap();
        host = host.failing("start p-m2");
        assert!(replace(&host, &frozen).await.is_err());
        assert_eq!(host.everyone("g").await.unwrap(), before);
    }

    #[test]
    fn a_net_is_told_in_words_and_back() {
        let mut told = Net::new("eth0", "n")
            .address("10.0.0.1")
            .egress(Egress::Nothing);
        told.names = vec!["db".into(), "db.shop".into()];
        assert_eq!(net("eth0", &words(&told).unwrap()).unwrap(), told);
        assert!(words(&told.egress(Egress::Rules(Vec::new()))).is_err());
        assert!(words(&Net::new("eth0", "n")).is_err());
        assert!(net("eth0", "n").is_err());
    }
}
