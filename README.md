# groupfork

Copy a running group of [virtax](https://github.com/boxd-sh/virtax) machines at one instant, **without cutting the
connections between them**, and check what each copy lost.

A virtax point is one machine. A database cluster is several, and they are in the middle of a conversation: copy them
one after another and the copies disagree about what was said, or find their connections dead and hold an election the
original never had. groupfork freezes the whole group, and every copy wakes up in the middle of the same conversation.
From there the same instant can be tried again and again.

> Work in progress for the virtax Holiday Hackathon. The numbers of the runs are still to come.

## How it works

1. **Pause every machine, then capture every machine.** Nothing one of them sent can be in the copy of its receiver and
   missing from the copy of its sender.
2. **Give the copies the originals' addresses.** virtax leaves a guest's network link up when its address has not
   changed, so TCP connections go on where they were. Two machines cannot hold one address, so the originals are removed
   first, and there is one set of copies at a time.
3. **Check a copy nothing was done to.** Same leader, same term, every acknowledged write there, a new write taken. If
   the copying itself broke something, this says so before a fault is blamed for it.

If a machine cannot be frozen, the others run again and nothing is left behind. If one copy does not start, the rest are
removed: part of a group is not a copy of it.

## Run it

You need a virtax server, `VIRTAX_API` and `VIRTAX_API_KEY` as `vx` reads them, and Rust 1.100 or later.

```sh
cargo build --release
target/release/groupfork up                             # three rqlite nodes on a network of their own
target/release/groupfork check --copies 10 --out run-1  # fill, freeze, and check ten copies
target/release/groupfork down                           # remove everything it made

target/release/groupfork up
target/release/groupfork break --out run-2              # pause, crash and cut off the leader, each on a new copy
target/release/groupfork down
```

Both use up the group they are given, so each starts with a new one. They end with 0 when every copy is faithful or
kept every promise, 1 when one did not, and 2 when they could not be done. The folder holds every write as it was sent
and acknowledged, in `ledger*.jsonl`, and what was found in each copy, in `copies.jsonl`.

When a copy breaks a promise, or does not agree on a leader again within 90 s of the fault, `break` freezes it before the next one takes its place, and says how to get it back:

```sh
target/release/groupfork open run-2/kept-crash.json     # the same broken copy, running again
```

`open` reads its rows again and ends with 0 when they show what was found the first time. The copy goes on running, to be
looked at with `vx`, and can be opened as often as you like until `down` removes everything.

`break --queued` writes in rqlite's queued mode, which answers before it stores. rqlite documents that a crash can lose
such writes, so losing some there shows that the check finds losses. It is not a bug in rqlite.

Everything groupfork makes carries the label `groupfork.group`, and it touches nothing without it.

## What to know before trusting it

- **The demo runs rqlite with 10 s time limits**, not the usual 1 s. A guest's clock runs on between the pause and the
  capture, so a leader with a short lease wakes up in the copy, finds it expired and steps down. Long limits can hide
  bugs that show only with short ones.
- **A group that does not recover is reported as that**, not as a loss: with no leader its rows cannot be read.
- **A write that was not acknowledged is neither kept nor lost.** It is counted apart and never reported as a loss.
- Machines with disks besides the boot disk are refused, not copied in part.

## License

Apache-2.0.
