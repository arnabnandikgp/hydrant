# Upstream patches

hydrant builds against three patched crates. Each patch is pinned by commit in
`Cargo.toml` under `[patch.crates-io]`. This page lists what each patch adds, why
hydrant needs it, and where it stands upstream. When a patch is released
upstream, its pin is removed.

Cargo applies `[patch.crates-io]` only from the root of the workspace being
built. A project that depends on hydrant by git must copy the section from
hydrant's `Cargo.toml` into its own root `Cargo.toml`, with the same commits,
until the patches are released upstream. Without it the build takes the stock
crates and fails.

## Required to build

| Upstream | Patch | Why hydrant needs it | Upstream status |
|---|---|---|---|
| [anza-xyz/shaq](https://github.com/anza-xyz/shaq) | Queries for "this lane is drained" and "what the ring still retains" | The pump uses them to finish a lane cleanly and to tell a reader what it can still replay | Not proposed yet |
| [anza-xyz/shaq](https://github.com/anza-xyz/shaq) | Wake a parked consumer once per park, not once per publish | Without it every publish pays a wake syscall while the pump sleeps, and forever after a parked reader is killed | [Issue #249](https://github.com/anza-xyz/shaq/issues/249) |
| [anza-xyz/agave-sdk](https://github.com/anza-xyz/agave-sdk) event system | Recover the slot of a subscriber that died | A restarted daemon resumes where the dead one stopped, with no gap | Not proposed yet |
| same | Expose the raw payload of a message | The pump copies bytes to the journal without decoding them | Not proposed yet |
| same | `is_lane_drained` | Clean shutdown: the pump stops only when every lane is empty | Not proposed yet |
| same | Connect at the oldest retained message | A reader that starts after the publisher still sees what the ring holds | Related: [issue #293](https://github.com/anza-xyz/agave-sdk/issues/293) |

The event-system patches call the shaq queries, so shaq has to be released first.

## Optional

| Upstream | Patch | Effect | Upstream status |
|---|---|---|---|
| [hyperium/h2](https://github.com/hyperium/h2) | Send the DATA frames of one large message in a single vectored write | hydrant builds and passes its tests on stock h2. Measured with one gRPC client: p99 221 to 234 µs with the patch, 290 to 319 µs without | Not proposed yet |

## Validator

A validator publishes account updates into the ring through one hook,
`--account-update-stream`. It lives on the branch
[`loocapro/hydrant-account-publisher`](https://github.com/loocapro/agave/tree/loocapro/hydrant-account-publisher)
of a fork of [anza-xyz/agave](https://github.com/anza-xyz/agave). It depends on
the event-system patches above.
