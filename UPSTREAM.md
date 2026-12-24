# Upstream patches

hydrant builds against two patched crates. Each patch is pinned by commit in
`Cargo.toml` under `[patch.crates-io]`:

| Crate | Fork | Branch | Commit | Based on |
|---|---|---|---|---|
| `agave-event-system` | [arnabnandikgp/agave-sdk](https://github.com/arnabnandikgp/agave-sdk) | `hydrant-batched-reads` | `d70a9bc43f39898c23a7f34cb8ab13e5a131f480` | `master` at `a8fa21e`, 0.3.1 |
| `shaq` | [loocapro/shaq](https://github.com/loocapro/shaq) | `hydrant-upstream` | `6124844a6946c65b939ff1ff7ffde494435dbe89` | `main` at `66cfe5b`, 5.1.1 |

This demonstration pins one additional SDK commit on top of
[loocapro/agave-sdk at `5923da3`](https://github.com/loocapro/agave-sdk/commit/5923da365ade56781d5b2081b423b2efaae0b945).
It adds the two bounded batch receive methods. The scalar default also
requires those methods at build time. Replace this temporary pin with a
maintainer-approved SDK containing both the compatibility work below and
batch reads before merging. The workspace still supplies the same SHaQ pin.

hydrant's ring is the event system of
[anza-xyz/agave-sdk](https://github.com/anza-xyz/agave-sdk), which is built on
the broadcast queue of [anza-xyz/shaq](https://github.com/anza-xyz/shaq). The
daemon needs a few things from them that the released crates do not have yet,
and the patches add them. They go upstream in order: first shaq, then the event
system, and then the publisher on the validator's side in
[anza-xyz/agave](https://github.com/anza-xyz/agave). When a patch is released
upstream, its pin is removed.

## Until then

Cargo applies `[patch.crates-io]` only from the root of the workspace being
built. A project that depends on hydrant by git must copy the section from
hydrant's `Cargo.toml` into its own root `Cargo.toml`, with the same commits,
until the patches are released upstream. Without it the build takes the stock
crates and fails.

A validator that publishes into the ring must be built from the branch named
under [Validator](#validator).

## Required to build

| Upstream | Patch | Why hydrant needs it | Upstream status |
|---|---|---|---|
| [anza-xyz/shaq](https://github.com/anza-xyz/shaq) | Wake a parked consumer once per park, not once per publish | Without it every publish pays a wake syscall while the pump sleeps, and forever after a parked reader is killed | [PR #251](https://github.com/anza-xyz/shaq/pull/251) |
| same | `SliceConsumer::lane_is_drained` | The event-system `Subscriber::is_lane_drained` below is built on it | [Issue #256](https://github.com/anza-xyz/shaq/issues/256) |
| [anza-xyz/agave-sdk](https://github.com/anza-xyz/agave-sdk) event system | Recover the slot of a subscriber that died: `Subscriber::slot_index` and `AvailableStream::try_recover_typed` | A restarted daemon resumes where the dead one stopped, with no gap | [PR #299](https://github.com/anza-xyz/agave-sdk/pull/299) |
| same | `StreamMessage::payload`, the raw bytes of a message | The pump copies bytes to the journal without decoding them | [PR #300](https://github.com/anza-xyz/agave-sdk/pull/300) |
| same | `Subscriber::is_lane_drained` | Ordering across lanes while running: an update held in case another lane still has an earlier one is released as soon as that lane is drained, not when the whole ring is found empty. Without it, a mainnet-shaped load costs 18% more on the gRPC median and 11 to 31% more on the ring's p99.9 | Waits for shaq [#256](https://github.com/anza-xyz/shaq/issues/256) |

A reader joins each lane at its newest message, as shaq joins by design
([issue #252](https://github.com/anza-xyz/shaq/issues/252), closed), and reports
what was published before the join as a `missed_before_attach` gap.

## Not patched

hydrant uses stock h2, which makes one write per 16 KiB DATA frame. Writing several frames at once (hyperium/h2 [PR #903](https://github.com/hyperium/h2/pull/903), open) lowered one gRPC client's p99 from 290–319 µs to 221–234 µs in our measurements; the README's gRPC figures were taken with such a patch.

## Validator

A validator publishes account updates into the ring through one hook,
`--account-update-stream`. It lives on the branch
[`loocapro/hydrant-account-publisher`](https://github.com/loocapro/agave/tree/loocapro/hydrant-account-publisher)
of a fork of [anza-xyz/agave](https://github.com/anza-xyz/agave), at commit
`6ef7384` when this page was written, with Agave at version 5.0.0-alpha.1. The
branch depends on `hydrant` and `hydrant-solana` by git, at commit `a5f7566` of
this repository, and carries the earlier pins in its own `[patch.crates-io]`:
shaq `691248c` and event system `c7810ee`.

That validator serves today's daemon. The queue keeps its header version and
layout, the park flag works the same on both sides, and publishers never read
the subscriber slot.

One upgrade costs a gap: replacing a daemon built on the earlier pins while the
validator keeps running. The older daemon left an owner tag in the slot that
today's daemon cannot read, so it joins every lane again at its newest message
and skips what the older daemon left unread. Its reader lock records the join
with a stage the older daemon never wrote, so today's daemon reads the older
record as an interrupted attach and reports the skip as `missed_before_attach`
on each lane's first update. Restarting the validator once creates the stream
anew instead.

The hook is optional in the validator: nothing is published without the flag,
and it runs beside a geyser plugin or in its place. It is the last change to
propose upstream, after the crates it depends on are released. Until it is
merged, build `agave-validator` from that branch.
