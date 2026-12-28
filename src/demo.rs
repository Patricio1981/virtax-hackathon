//! The group the tool is shown on: three rqlite nodes on a network of their own.

use std::net::Ipv4Addr;
use std::time::Duration;

use futures_util::future::join_all;
use virtax::{Arrival, Bytes, Client, DiskId, Egress, Net, Size};

use crate::group::{after, all};
use crate::host::{Failure, GROUP, Host, Result, Virtax};

pub const IMAGE: &str = "docker.io/rqlite/rqlite:10.10.2";
const NODES: u8 = 3;

/// rqlite's time limits. The guest's clock runs on between the pause and the capture, so a leader
/// that wakes in a copy finds that much time gone: with a lease shorter than that it steps down at once, and the copy
/// starts with an election the original never had. Long limits can hide bugs that show only with short ones.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// How long a node goes without hearing from its leader before it asks for an election.
    pub silence: Duration,
    /// How long a leader goes on leading without hearing from a majority. No longer than `silence`.
    pub lease: Duration,
}

/// The first three host addresses of a /24 after the ones networks usually keep for themselves.
fn nodes(range: &str) -> Result<Vec<(String, Ipv4Addr)>> {
    let wrong = || Failure(format!("{range} is not an IPv4 block such as 10.77.0.0/24"));
    let block = range.strip_suffix("/24").ok_or_else(wrong)?;
    let [a, b, c, 0] = block.parse::<Ipv4Addr>().map_err(|_| wrong())?.octets() else {
        return Err(wrong());
    };
    Ok((1..=NODES)
        .map(|n| (format!("node-{n}"), Ipv4Addr::new(a, b, c, 10 + n)))
        .collect())
}

fn arguments(name: &str, at: Ipv4Addr, all: &[(String, Ipv4Addr)], limits: Limits) -> Vec<String> {
    let join: Vec<String> = all.iter().map(|(_, at)| format!("{at}:4002")).collect();
    let silence = format!("{}ms", limits.silence.as_millis());
    let lease = format!("{}ms", limits.lease.as_millis());
    vec![
        format!("-node-id={name}"),
        format!("-http-adv-addr={at}:4001"),
        format!("-raft-adv-addr={at}:4002"),
        format!("-bootstrap-expect={NODES}"),
        format!("-join={}", join.join(",")),
        format!("-raft-heartbeat-timeout={silence}"),
        format!("-raft-election-timeout={silence}"),
        format!("-raft-leader-lease-timeout={lease}"),
    ]
}

/// Makes the group and waits until its machines run. rqlite takes a while longer to choose a leader.
pub async fn up(client: &Client, group: &str, range: &str, limits: Limits) -> Result<()> {
    let nodes = nodes(range)?;
    if limits.lease.as_millis() == 0 || limits.lease > limits.silence {
        return Err(Failure(
            "the leader lease has to be 1 ms or more and no longer than the other limits".into(),
        ));
    }
    let host = Virtax {
        client: client.clone(),
    };
    // Anything at all, since a failure below removes all that has the group's name: a point that `freeze` kept too.
    let there = !client
        .networks()
        .list()
        .label(GROUP, group)
        .await?
        .is_empty()
        || !host.everyone(group).await?.is_empty()
        || !client.points().list().label(GROUP, group).await?.is_empty()
        || !client.disks().list().label(GROUP, group).await?.is_empty();
    if there {
        return Err(Failure(format!(
            "group {group} is there already; remove it with `midsentence --group {group} down`, or name another with \
             --group and give it a --range of its own"
        )));
    }
    match make(client, group, range, &nodes, limits).await {
        Ok(()) => Ok(()),
        // There was no such group before, so all that has its name now was made here.
        Err(failure) => Err(after(failure, down(client, group).await)),
    }
}

async fn make(
    client: &Client,
    group: &str,
    range: &str,
    nodes: &[(String, Ipv4Addr)],
    limits: Limits,
) -> Result<()> {
    let network = client
        .networks()
        .create()
        .name(group)
        .label(GROUP, group)
        .range(range)
        .await?;
    let image = client
        .disks()
        .from_image(IMAGE)
        .label(GROUP, group)
        .wait()
        .await?;
    let made = join_all(nodes.iter().map(async |(name, at)| -> Result<()> {
        let disk: DiskId = client
            .disk(&image.id)
            .copy()
            .label(GROUP, group)
            .wait()
            .await?
            .id;
        let net = Net::new("eth0", &network.id)
            .address(at.to_string())
            .egress(Egress::Nothing);
        let machine = client
            .machines()
            .create_oci(&disk, Size::new(1, Bytes::mib(256)))
            .name(name)
            .label(GROUP, group)
            .args(arguments(name, *at, nodes, limits))
            .net(net);
        match machine.wait().await? {
            Arrival::Arrived(_) => Ok(()),
            other => Err(Failure(format!("{name} did not start: {other:?}"))),
        }
    }));
    all(made.await).map(drop)
}

/// Removes everything that carries the group's label: machines, points, disks and networks, in the order that frees
/// each for the next. What a run that was cut short left behind goes too.
pub async fn down(client: &Client, group: &str) -> Result<()> {
    let host = Virtax {
        client: client.clone(),
    };
    // Each kind is tried whole, and one that is not gone keeps the next from being removed under it.
    let machines = host.everyone(group).await?;
    all(join_all(
        machines
            .iter()
            .map(|machine| host.remove_machine(&machine.id)),
    )
    .await)?;
    let points = client.points().list().label(GROUP, group).await?;
    all(join_all(
        points
            .iter()
            .map(|point| host.remove_point(point.id.as_str())),
    )
    .await)?;
    // The frozen disks of a point go with it, so only the group's own are listed here.
    let disks = client.disks().list().label(GROUP, group).await?;
    all(join_all(disks.iter().map(|disk| host.remove_disk(disk.id.as_str()))).await)?;
    let networks = client.networks().list().label(GROUP, group).await?;
    let removing = networks.iter().map(async |network| -> Result<()> {
        client.network(&network.id).remove().await?;
        Ok(())
    });
    all(join_all(removing).await).map(drop)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nodes_get_fixed_addresses_and_know_each_other() {
        let nodes = nodes("10.77.0.0/24").unwrap();
        assert_eq!(nodes[2], ("node-3".into(), Ipv4Addr::new(10, 77, 0, 13)));
        let limits = Limits {
            silence: Duration::from_secs(1),
            lease: Duration::from_millis(500),
        };
        let given = arguments("node-3", nodes[2].1, &nodes, limits);
        assert!(given.contains(&"-raft-adv-addr=10.77.0.13:4002".into()));
        assert!(given.contains(&"-join=10.77.0.11:4002,10.77.0.12:4002,10.77.0.13:4002".into()));
        assert!(given.contains(&"-raft-heartbeat-timeout=1000ms".into()));
        assert!(given.contains(&"-raft-leader-lease-timeout=500ms".into()));
    }

    #[test]
    fn a_range_that_is_not_a_block_is_refused() {
        for bad in ["10.77.0.0", "10.77.0.5/24", "10.77.0.0/16", "x/24", ""] {
            assert!(nodes(bad).is_err(), "{bad}");
        }
    }
}
