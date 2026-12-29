# midsentence

Copy a running group of [virtax](https://github.com/boxd-sh/virtax) machines at one instant, **without cutting the
connections between them**, and check what each copy lost.

A virtax point is one machine. A database cluster is several, and they are in the middle of a conversation: copy them
one after another and the copies disagree about what was said, or find their connections dead and hold an election the
original never had. midsentence freezes the whole group, and every copy wakes up in the middle of the same conversation.
From there the same instant can be tried again and again.

> Made for the virtax Holiday Hackathon. [A video of it running](video/midsentence.mp4), in under three minutes.

## How it works

1. **Pause every machine, then capture every machine.** Nothing one of them sent can be in the copy of its receiver and
   missing from the copy of its sender.
2. **Give the copies the originals' addresses.** virtax leaves a guest's network link up when its address has not
   changed, so TCP connections go on where they were. Two machines cannot hold one address, so the originals are set
   aside first, paused and without their nets, and there is one set of copies at a time. They are removed only once the
   whole copy runs.
3. **Check a copy nothing was done to.** Same leader, same term, every acknowledged write there, a new write taken. If
   the copying itself broke something, this says so before a fault is blamed for it.

If a machine cannot be frozen, the others run again and nothing is left behind. If one copy does not start, the rest are
removed, since part of a group is not a copy of it, and originals that were set aside for it are put back.

## What is new

virtax pauses, captures and copies one machine. What midsentence adds to it:

- **One instant of several machines**, captured so that no message is in one copy and unknown to the other, with the TCP
  connections between them still open in every copy.
- **A copy that takes the group's place without risking it.** The originals are kept until the whole copy runs, and a
  run that is killed at any point can be ended with `back`.
- **A test of a cluster that starts from the same running instant each time**, with a copy nothing was done to as its
  control, and a failure that is kept, to be started and looked at as often as needed.

All the code in this repository was written during the hackathon, from 22 December 2026 on, with Claude. rqlite, the
virtax SDK and the other crates in `Cargo.toml` are other people's work, under their own licenses.

## Run it

You need:

- **A virtax cluster**; one server is enough. [Install a cluster](https://docs.virtax.dev/setup/install) says how.
- **Its address and an API key** in the environment. The installer keeps the operator's key in `.virtax-state/api-key`,
  beside the file that describes the cluster.
- **Rust 1.100 or later** and a C toolchain to link with: on Ubuntu, `sudo apt-get install build-essential`.

```sh
export VIRTAX_API=https://api.example.com
export VIRTAX_API_KEY="$(cat .virtax-state/api-key)"
```

```sh
cargo build --release
target/release/midsentence up                             # three rqlite nodes on a network of their own
target/release/midsentence check --copies 10 --out run-1  # fill, freeze, and check ten copies
target/release/midsentence down                           # remove everything it made

target/release/midsentence up
target/release/midsentence break --out run-2              # pause, crash and cut off the leader, each on a new copy
target/release/midsentence down                           # also what `open` needs: open a kept copy before this
```

Eight clients write to the nodes that stay and four to the leader itself, also while it is cut off: a leader that said
yes then would promise what the others know nothing of. Afterwards the group's rows are judged, and **each node's own
rows are compared with them**, once it has had up to 30 s to catch up.

Name a fault more than once, as in `--faults crash,crash,crash`, to try it that often from the very same instant. `cut`
drops everything between the leader and the other nodes. A copy that is not faithful before its fault is written down
and made again, up to three times. `--writes` says how many writes fill the group first, and `--settle` how many seconds
`check` leaves a copy alone before it looks again.

Both use up the group they are given, so each starts with a new one. If a run is cut short, `down` removes what it left.
One that fails removes its copies itself, and originals that no copy took the place of run on. They end with 0 when
every copy is faithful or kept every promise, 1 when one did not, and 2 when they could not be done. The folder holds
every write as it was sent and acknowledged, in `ledger*.jsonl`, but for the one that `check` tries on each copy, and
what was found in each copy, in `copies.jsonl`.

When a copy breaks a promise, or does not agree on a leader again within 90 s of the fault, `break` freezes it before
the next one takes its place, and says how to get it back:

```sh
target/release/midsentence open run-2/kept-crash.json     # the same broken copy, running again
```

`open` reads its rows again and ends with 0 when they show what was found the first time. The copy goes on running, to
be looked at with `vx`, and can be opened as often as you like until `down` removes everything.

`break --queued` writes in rqlite's queued mode, which answers before it stores.
[rqlite documents](https://rqlite.io/docs/api/queued-writes/) "a small risk of data loss in the event that the node
crashes", so losing some there shows that the check finds losses. It is not a bug in rqlite.

### Any other group

The copying knows nothing of rqlite. Give machines of your own the label `midsentence.group` with a name, and:

```sh
target/release/midsentence --group shop freeze --out shop.json  # one instant of all of them; they run on
target/release/midsentence open shop.json                       # that instant again, as often as you like
```

`open` starts the copies in the place of the machines the group has then. It pauses those and takes their nets away, and
**removes them with their boot disks only once every copy runs**. If anything goes wrong before that, they get their
nets back and run on, though connections between them may be gone. Until then both take memory. If `open` itself is cut
short, `midsentence --group shop back` puts the machines back, or ends the change when the copies ran already. The whole
change takes 11 to 12 s here; the time that `open` prints is the copy's alone.

`down` removes everything with the label, whoever made it. Every net needs an address and no egress rules, and the boot
disk has to be the only one when the group is frozen. To run a second demo beside the first, give `up` a `--group` and a
`--range` of its own, such as `--range 10.78.0.0/24`.

**A group takes one command at a time.** A second one on the same computer is refused until the first ends. Two
computers do not see each other's, so do not work on one group from both. `back` also removes the points that a run
which was cut short had taken; the ones that a file from `freeze` or `break` names stay until `down`.

The machines are held until virtax says that their points are ready, about 6 s here: it does not say sooner that the
instant was taken, and a machine that ran on before could put two instants in one copy. The originals feel that pause.
rqlite with 2 s limits held an election after it, while the copies, which carry on from before it, did not.

Everything midsentence makes carries the label `midsentence.group`, and it touches no machine without it. Labels that
begin with `midsentence.` are its own to change. Of a machine that has it, the boot disk goes with the machine; other
disks stay.

## Results

One 2-CPU, 8 GB cloud machine, virtax 0.1.17, rqlite 10.10.2 on three 256 MB machines, 25 to 28 December 2026. These are
all the runs of those days, with every version of midsentence since then.

**Copies with no fault**, by rqlite's time limits (heartbeat, election and leader lease):

| Limits | Faithful copies | Freezes they came from |
| --- | --- | --- |
| 10 s | 42 of 42 | 6 |
| 5 s, what `up` gives | 51 of 51 | 13 |
| 2 s | 194 of 200 | 52 |
| 1 s | 2 of 8 | 2 |
| 1 s, with a lease of 0.5 s | 2 of 5 | 1 |

Faithful means the same leader in the same term, and, in the copies of `check` and the first one of each `break`, every
acknowledged write there, read through all three nodes: about 2,000 of them in most runs. The copies that a fault was
going to be tried on are counted too. With limits of 5 s a copy was running again in 4.4 s in the median, 9.2 s at most.

**Every copy that was not faithful had held an election; no write was lost or changed in any.** 1 s is what rqlite uses
unless it is told otherwise, so a group with rqlite's own limits is not copied faithfully: this is the main limit of the
method. The likely reason is the clock. It runs on in a guest between the pause and the capture, so a copy wakes up with
that much time gone: about 1 s in most copies measured, and 2.8 to 2.9 s after a slow first freeze. We never measured it
in a copy that was not faithful, so this is not proven. `copies.jsonl` says how long each freeze took, as `still_in` and
`frozen_in`.

**Faults on the leader**, each on a copy of its own:

| Fault | Times | Acknowledged writes lost |
| --- | --- | --- |
| Paused for 40 s | 14 | none |
| Crashed, started again after 40 s | 16 | none |
| Cut off for 40 s | 19 | none |
| Crashed, with queued writes | 21 | 16, 6, 10, 4, 4, 0, 6, 0, 4, 1, 3, 0, 0, 1, 0, 0, 6, 13, 0, 12, 3 |

Each trial had 1,340 to 3,289 acknowledged writes to look for. The last row is the loss that rqlite documents, and it
shows that a real loss is found; it does not happen in every crash. Copies that lost writes were opened again, some of
them twice, and showed the same writes missing every time. No loss in a few dozen trials is not proof that none can
happen.

The last 34 of these trials also compared each node's own rows with the group's, and they were the same every time. In
11 cuts the leader was asked for 2,042 writes while it was cut off, and acknowledged none.

**Runs that were cut short**: the finished copying code was killed in the middle of `open` 12 times and of `check`
twice. One `back` was enough each time: every machine was there with its rows, and no disk was left over.

**A group that is not rqlite**: two busybox machines with one TCP connection between them, counting messages. Frozen
with `freeze` and opened twice, the count went on from the frozen instant each time, over the same connection.

## What to know before trusting it

- **The demo gives rqlite a longer leader lease than its own.** A guest's clock runs on between the pause and the
  capture, so a leader with a short lease wakes up in the copy, finds it expired and steps down. `up` sets all three
  time limits to 5 s; `--limit` and `--lease` set others. Long limits can hide bugs that show only with short ones, so
  use the shortest that work: see the results.
- **A group that does not recover is reported as that**, not as a loss: with no leader its rows cannot be read.
- **A write that was not acknowledged is neither kept nor lost.** It is counted apart and never reported as a loss.
- **Some of it was tried only against a stand-in for virtax**: a group that never recovers, a machine that joins while
  the group is frozen, and most of the ways in which a single call can fail.
- Machines with disks besides the boot disk are refused, not copied in part.

## License

Apache-2.0.
