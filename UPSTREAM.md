# Upstream patches

hydrant builds against three patched crates. Each patch is pinned by commit in
`Cargo.toml` under `[patch.crates-io]`:

| Crate | Fork | Commit | Based on |
|---|---|---|---|
| `agave-event-system` | [loocapro/agave-sdk](https://github.com/loocapro/agave-sdk) | `377d3ccf35cf58c04defae64e6bed711370d60f4` | 0.3.1 |
| `shaq` | [loocapro/shaq](https://github.com/loocapro/shaq) | `b0191ecb560eedf48ba75a410ab9b0d6b780ae3c` | 5.1.1 |
| `h2` | [loocapro/h2](https://github.com/loocapro/h2) | `9007b2c58ac9014dc5f3a841fac862990ed21074` | 0.4.21 |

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

| Upstream | Patch | Why hydrant needs it | Upstream status |
|---|---|---|---|
| [anza-xyz/shaq](https://github.com/anza-xyz/shaq) | A query for "this lane is drained", and a consumer that joins each lane at the oldest cell the ring still retains | The two event-system patches below that carry the same names are built on them | Not proposed yet |
| [anza-xyz/shaq](https://github.com/anza-xyz/shaq) | Wake a parked consumer once per park, not once per publish | Without it every publish pays a wake syscall while the pump sleeps, and forever after a parked reader is killed | [Issue #249](https://github.com/anza-xyz/shaq/issues/249) |
| [anza-xyz/agave-sdk](https://github.com/anza-xyz/agave-sdk) event system | Recover the slot of a subscriber that died | A restarted daemon resumes where the dead one stopped, with no gap | Not proposed yet |
| same | Expose the raw payload of a message | The pump copies bytes to the journal without decoding them | Not proposed yet |
| same | `is_lane_drained` | Clean shutdown: the pump stops only when every lane is empty | Not proposed yet |
| same | Connect at the oldest retained message | A reader that starts after the publisher still sees what the ring holds | Related: [issue #293](https://github.com/anza-xyz/agave-sdk/issues/293) |

Two of the event-system patches call the shaq additions, so shaq has to be released first.

## Optional

| Upstream | Patch | Effect | Upstream status |
|---|---|---|---|
| [hyperium/h2](https://github.com/hyperium/h2) | Send the DATA frames of one large message in a single vectored write | hydrant builds and serves on stock h2. The two tests that count the writes of a message, `tests::writes` in `solana-hydrant`, fail without the patch, and every other test passes. Measured with one gRPC client: p99 221 to 234 µs with the patch, 290 to 319 µs without | Not proposed yet |

## Validator

A validator publishes account updates into the ring through one hook,
`--account-update-stream`. It lives on the branch
[`loocapro/hydrant-account-publisher`](https://github.com/loocapro/agave/tree/loocapro/hydrant-account-publisher)
of a fork of [anza-xyz/agave](https://github.com/anza-xyz/agave). The branch
depends on hydrant by git and carries the shaq and event-system pins above in
its own `[patch.crates-io]`.

The hook is optional in the validator: nothing is published without the flag,
and it runs beside a geyser plugin or in its place. It is the last change to
propose upstream, after the crates it depends on are released. Until it is
merged, build `agave-validator` from that branch.
