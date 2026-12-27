//! One fault, done to the machine that leads.

use std::net::Ipv4Addr;

use serde::Serialize;

use crate::group::after;
use crate::host::{Failure, Host, Member, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Fault {
    /// The leader stops for a while and then goes on as if nothing had happened.
    Pause,
    /// The leader ends at once and starts again from its disk.
    Crash,
    /// The leader runs on and reaches none of the others.
    Cut,
}

/// A name for each fault of a run: its own, and a number from the second time it is tried on.
pub fn names(faults: &[Fault]) -> Vec<String> {
    let name = |fault: &Fault| match fault {
        Fault::Pause => "pause",
        Fault::Crash => "crash",
        Fault::Cut => "cut",
    };
    let named = faults.iter().enumerate().map(|(at, fault)| {
        match faults[..at]
            .iter()
            .filter(|before| *before == fault)
            .count()
        {
            0 => name(fault).to_owned(),
            before => format!("{}-{}", name(fault), before + 1),
        }
    });
    named.collect()
}

fn others(leader: &str, group: &[Member]) -> Result<Vec<Ipv4Addr>> {
    let others = group.iter().filter(|member| member.id != leader);
    others
        .flat_map(|member| &member.nets)
        .filter_map(|net| net.address.as_deref())
        .map(|address| {
            let wrong = |_| Failure(format!("{address} is not an IPv4 address"));
            address.parse().map_err(wrong)
        })
        .collect()
}

impl Fault {
    /// Begins the fault. When it cannot begin whole, what did begin is ended again.
    pub async fn begin(self, host: &impl Host, leader: &str, group: &[Member]) -> Result<()> {
        match self {
            Self::Pause => host.pause(leader).await,
            Self::Crash => host.crash(leader).await,
            Self::Cut => {
                let others = others(leader, group)?;
                if others.is_empty() {
                    let why = "there is no other machine to cut the leader from";
                    return Err(Failure(why.into()));
                }
                for (at, address) in others.iter().enumerate() {
                    if let Err(failure) = route(host, leader, "add", *address).await {
                        let mut undone = Ok(());
                        for cut in &others[..at] {
                            undone = undone.and(route(host, leader, "del", *cut).await);
                        }
                        return Err(after(failure, undone));
                    }
                }
                Ok(())
            }
        }
    }

    /// Ends the fault, trying every part of it even when one fails.
    pub async fn end(self, host: &impl Host, leader: &str, group: &[Member]) -> Result<()> {
        match self {
            Self::Pause => host.resume(leader).await,
            Self::Crash => host.start(leader).await,
            Self::Cut => {
                let mut ended = Ok(());
                for address in others(leader, group)? {
                    ended = ended.and(route(host, leader, "del", address).await);
                }
                ended
            }
        }
    }
}

/// The cut is made of routes inside the leader: virtax's own channel into the machine does not use
/// them, so the fault can always be ended.
async fn route(host: &impl Host, leader: &str, what: &str, address: Ipv4Addr) -> Result<()> {
    let to = format!("{address}/32");
    host.run(leader, &["ip", "route", what, "blackhole", &to])
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fault_tried_again_gets_a_name_of_its_own() {
        let faults = [Fault::Crash, Fault::Cut, Fault::Crash, Fault::Crash];
        assert_eq!(names(&faults), ["crash", "cut", "crash-2", "crash-3"]);
    }
    use crate::group::tests::Fake;

    #[tokio::test]
    async fn a_cut_leaves_out_every_other_machine_and_only_them() {
        let host = Fake::with_three_nodes();
        let group = host.members("g").await.unwrap();
        Fault::Cut.begin(&host, "m2", &group).await.unwrap();
        Fault::Cut.end(&host, "m2", &group).await.unwrap();
        assert_eq!(
            *host.asked.borrow(),
            [
                "run m2 ip route add blackhole 10.0.0.1/32",
                "run m2 ip route add blackhole 10.0.0.3/32",
                "run m2 ip route del blackhole 10.0.0.1/32",
                "run m2 ip route del blackhole 10.0.0.3/32",
            ]
        );
    }

    #[tokio::test]
    async fn half_a_cut_is_taken_back() {
        let second = "run m2 ip route add blackhole 10.0.0.3/32";
        let host = Fake::with_three_nodes().failing(second);
        let group = host.members("g").await.unwrap();
        assert!(Fault::Cut.begin(&host, "m2", &group).await.is_err());
        assert_eq!(
            host.asked.borrow().last().unwrap(),
            "run m2 ip route del blackhole 10.0.0.1/32"
        );
    }

    #[tokio::test]
    async fn an_address_that_is_not_one_never_reaches_a_command() {
        let host = Fake::with_three_nodes();
        host.machines.borrow_mut()[0].nets[0].address = Some("10.0.0.1; reboot".into());
        let group = host.members("g").await.unwrap();
        assert!(Fault::Cut.begin(&host, "m2", &group).await.is_err());
        assert!(host.asked.borrow().is_empty());
    }
}
