# Upstream patches

hydrant builds against three patched crates. Each patch is pinned by commit in
`Cargo.toml` under `[patch.crates-io]`:

| Crate | Fork | Branch | Commit | Based on |
|---|---|---|---|---|
| `agave-event-system` | [loocapro/agave-sdk](https://github.com/loocapro/agave-sdk) | `hydrant-owner` | `c7810ee08a9ab034488ec2efaf511a9a300ba4cd` | 0.3.1 |
| `shaq` | [loocapro/shaq](https://github.com/loocapro/shaq) | `hydrant-owner` | `691248cbbea43e0dd35700dbdf28f617cc69bc4e` | 5.1.1 |
| `h2` | [loocapro/h2](https://github.com/loocapro/h2) | `hydrant` | `9007b2c58ac9014dc5f3a841fac862990ed21074` | 0.4.21 |

The pin is the commit, not the branch. The `hydrant-owner` branches of the
agave-sdk and shaq forks are the earlier pins, `377d3ccf35cf58c04defae64e6bed711370d60f4`
and `b0191ecb560eedf48ba75a410ab9b0d6b780ae3c` on the `hydrant` branches, with one
commit each that records an owner in the subscriber slot. The `hydrant` branches
go on past the earlier pins with changes hydrant does not use (`try_recv_batch`,
`StreamMessage::defer` and `lane_position` in the event system,
`SliceReadGuard::defer` and `lane_cursor` in shaq), and none of that is
required. Each patch is also on a branch of its own, rebased on the upstream
default branch, which is the one to review. The tables below link each to its
comparison with upstream.

hydrant's ring is the event system of
[anza-xyz/agave-sdk](https://github.com/anza-xyz/agave-sdk), which is built on
the broadcast queue of [anza-xyz/shaq](https://github.com/anza-xyz/shaq). The
daemon needs a few things from them that the released crates do not have yet,
and the patches add them. This repository is public so that these changes can be
reviewed and merged upstream: first shaq, then the event system, and then the
publisher on the validator's side in
[anza-xyz/agave](https://github.com/anza-xyz/agave). None of them has been
proposed as a pull request yet. This page lists what each patch adds, why
hydrant needs it, and where it stands upstream. When a patch is released
upstream, its pin is removed.

## Until then

Cargo applies `[patch.crates-io]` only from the root of the workspace being
built. A project that depends on hydrant by git must copy the section from
hydrant's `Cargo.toml` into its own root `Cargo.toml`, with the same commits,
until the patches are released upstream. Without it the build takes the stock
crates and fails. The h2 pin can be left out, see [Optional](#optional).

A validator that publishes into the ring must be built from the branch named
under [Validator](#validator).

## Required to build

| Upstream | Patch | Review branch | Why hydrant needs it | Upstream status |
|---|---|---|---|---|
| [anza-xyz/shaq](https://github.com/anza-xyz/shaq) | A query for "this lane is drained", and a consumer that joins each lane at the oldest cell the ring still retains | [`loocapro/broadcast-lane-is-drained`](https://github.com/anza-xyz/shaq/compare/main...loocapro:shaq:loocapro/broadcast-lane-is-drained), [`loocapro/broadcast-retained-join`](https://github.com/anza-xyz/shaq/compare/main...loocapro:shaq:loocapro/broadcast-retained-join) | The two event-system patches below that carry the same names are built on them | Not proposed yet |
| [anza-xyz/shaq](https://github.com/anza-xyz/shaq) | Wake a parked consumer once per park, not once per publish | [`loocapro/broadcast-park-flag`](https://github.com/anza-xyz/shaq/compare/main...loocapro:shaq:loocapro/broadcast-park-flag) | Without it every publish pays a wake syscall while the pump sleeps, and forever after a parked reader is killed | [Issue #249](https://github.com/anza-xyz/shaq/issues/249) |
| [anza-xyz/shaq](https://github.com/anza-xyz/shaq) | Record an owner tag in a consumer slot, and an owned recovery that takes a slot only from a consumer that joined with the same tag | [`loocapro/broadcast-slot-owner`](https://github.com/anza-xyz/shaq/compare/main...loocapro:shaq:loocapro/broadcast-slot-owner) | A restarted reader recovers the slot its killed predecessor joined and is refused one that a subscriber that is not hydrant took: without it the slot names no owner and is taken whoever holds it. The tag sits in the unused high half of the slot word, so the queue layout and the validator are unchanged | Not proposed yet |
| [anza-xyz/agave-sdk](https://github.com/anza-xyz/agave-sdk) event system | Recover the slot of a subscriber that died | [`loocapro/event-system-recover-dead-subscriber`](https://github.com/anza-xyz/agave-sdk/compare/master...loocapro:agave-sdk:loocapro/event-system-recover-dead-subscriber) | A restarted daemon resumes where the dead one stopped, with no gap | Not proposed yet |
| same | Expose the raw payload of a message | [`loocapro/event-system-raw-payload`](https://github.com/anza-xyz/agave-sdk/compare/master...loocapro:agave-sdk:loocapro/event-system-raw-payload) | The pump copies bytes to the journal without decoding them | Not proposed yet |
| same | `is_lane_drained` | [`loocapro/event-system-lane-is-drained`](https://github.com/anza-xyz/agave-sdk/compare/master...loocapro:agave-sdk:loocapro/event-system-lane-is-drained) | Clean shutdown: the pump stops only when every lane is empty | Not proposed yet |
| same | `SubscriberOwner` and `AvailableStream::owned_by`, which connect with an owner tag and recover only a slot of that owner | [`loocapro/event-system-slot-owner`](https://github.com/anza-xyz/agave-sdk/compare/master...loocapro:agave-sdk:loocapro/event-system-slot-owner), on top of `loocapro/event-system-recover-dead-subscriber` | The reader joins and recovers through it with hydrant's owner tag, one fixed value that names hydrant as the kind of subscriber | Not proposed yet |
| same | Connect at the oldest retained message | [`loocapro/event-system-connect-retained`](https://github.com/anza-xyz/agave-sdk/compare/master...loocapro:agave-sdk:loocapro/event-system-connect-retained) | A reader that starts after the publisher still sees what the ring holds | Related: [issue #293](https://github.com/anza-xyz/agave-sdk/issues/293) |

Three of the event-system patches call the shaq additions, so shaq has to be released first.

## Optional

| Upstream | Patch | Review branch | Effect | Upstream status |
|---|---|---|---|---|
| [hyperium/h2](https://github.com/hyperium/h2) | Send the DATA frames of one large message in a single vectored write | [`loocapro/multi-frame-flush`](https://github.com/hyperium/h2/compare/master...loocapro:h2:loocapro/multi-frame-flush) | hydrant builds and serves on stock h2. The two tests that count the writes of a message, `tests::writes` in `hydrant-solana`, fail without the patch, and every other test passes. Measured with one gRPC client: p99 221 to 234 µs with the patch, 290 to 319 µs without | Not proposed yet |

## Validator

A validator publishes account updates into the ring through one hook,
`--account-update-stream`. It lives on the branch
[`loocapro/hydrant-account-publisher`](https://github.com/loocapro/agave/tree/loocapro/hydrant-account-publisher)
of a fork of [anza-xyz/agave](https://github.com/anza-xyz/agave), at commit
`6ef7384` when this page was written, with Agave at version 5.0.0-alpha.1. The
branch depends on `hydrant` and `hydrant-solana` by git, at commit `a5f7566` of
this repository, and carries the same shaq and event-system pins as this
repository in its own `[patch.crates-io]`.

The owner change keeps the queue layout and header version, a free slot is still
zero, and publishers never read the subscriber slots. So a validator built on the
earlier pins (fork commit `bdf5749`) also serves today's daemon.

One upgrade needs a validator restart: replacing a daemon older than the owner
tag with a current one while the validator keeps running. The older daemon joined
the slot without a tag, and a current daemon recovers only a slot that carries
hydrant's tag, so it refuses with `SlotHeldByAnotherSubscriber`. Restarting the
validator once creates the stream again, and the current daemon then attaches.

The hook is optional in the validator: nothing is published without the flag,
and it runs beside a geyser plugin or in its place. It is the last change to
propose upstream, after the crates it depends on are released. Until it is
merged, build `agave-validator` from that branch.
