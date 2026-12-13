# gRPC clients

What the `hydrant-solana` daemon serves to Yellowstone gRPC clients, and where it differs from the Yellowstone geyser plugin.

## Methods

| method | behaviour |
|---|---|
| `Subscribe` | Accounts only. |
| `SubscribeReplayInfo` | Returns `first_available`. |
| `Ping` | Served. |
| `GetVersion` | The plugin's JSON layout. |
| Health `Check`, `Watch` | For `""` and `geyser.Geyser`. Other names: `NOT_FOUND`. |
| anything else | `UNIMPLEMENTED` |

- Health (`grpc.health.v1.Health`) is always serving and never needs `--x-token`. `Watch` sends the status once and stays open. A connection holds at most 4 watches, and one more gets `RESOURCE_EXHAUSTED`. A health request is at most 4 KiB and a compressed one gets `UNIMPLEMENTED`.
- `GetVersion` returns `{"version":{package,version,proto,solana,git,rustc,buildts},"extra":{hostname}}`.
  - `proto`: the linked `yellowstone-grpc-proto` version, as the plugin reports for its build.
  - `solana`: `unknown`.
  - `rustc`: the crate's `rust-version`.
  - `git`, `buildts`: `unknown` unless `HYDRANT_GIT_VERSION` and `HYDRANT_BUILD_TIMESTAMP` are set at build time.

## Compression

Requests may be gzip or zstd. Responses follow the plugin's (tonic's) rule:

- The first `gzip` or `zstd` in `grpc-accept-encoding` is used and named in the `grpc-encoding` header.
- Other names (`identity`, `deflate`, `br`, ...) are skipped. Matching is exact and case-sensitive.
- No header, or neither name, gives an uncompressed stream.
- Each message, pings and pongs included, is compressed on its own with flag 1. gzip level 6, zstd level 3.
- `Ping`, `GetVersion` and `SubscribeReplayInfo` replies follow the same rule. Health replies are never compressed.
- Messages of 32 KiB or more (gzip) or 256 KiB or more (zstd) are compressed in pieces. Later messages, pongs included, follow in order.

## Subscribe requests

| part | behaviour |
|---|---|
| `accounts` | Named filters. All criteria of a filter must match. |
| `accounts_data_slice` | Honoured, in increasing non-overlapping order. |
| `from_slot` | Replay from that slot, then live. |
| `ping` | Answered with a `pong`. |
| `commitment` | `processed` only. Others: `UNIMPLEMENTED`. |
| `slots`, `transactions`, `transactions_status`, `blocks`, `blocks_meta`, `entry`, `block_footer` | `UNIMPLEMENTED` |

- Filter fields: `account`, `owner`, `filters`, `nonempty_txn_signature`, `cuckoo_accounts_filter`.
- `filters`: memcmp (bytes, base58, base64), datasize, token_account_state, lamports eq/ne/lt/gt. At most 4 per filter.
- With a cuckoo filter, a pubkey matches if it is in `account` or in the cuckoo filter. Such a filter is always scanned.
- A cuckoo filter must be the shape the client library builds: `SIP_HASH`, 4 entries per bucket, 16 fingerprint bits, a power-of-two `bucket_count`, and 8 bytes of `data` per bucket. `data` is at most `--max-cuckoo-bytes` (1 MiB by default).
- With `--reject-accounts` set, every cuckoo filter is refused, because the pubkeys it holds cannot be checked against the list.
- A request holds at most `--max-filters` filters (128 by default).
- An update lists every matching filter name, alphabetically.
- A `pong` is sent only if the request's accounts, commitment and data slices are valid. The rest of that request is ignored.
- A new `SubscribeRequest` on the same stream replaces the filters. Only the first `from_slot` counts, and it stays in force under the new filters. A `from_slot` on a later request is ignored and replays nothing, as in the plugin: to replay from another slot, open a new stream.
- The new filters apply to updates the daemon receives after it reads the request. Updates received before that, whether queued or still to be replayed, are sent under the earlier filters and their names. A stream that is not being read while it replays keeps at most 64 earlier filter sets for the updates it has yet to replay. Past that, the updates of a set it could not keep are replayed under the set before it.

| request error | status |
|---|---|
| bad filter or limit exceeded | `INVALID_ARGUMENT`, "failed to create filter: <reason>" |
| cannot be decoded | `OK` with no message, as in the plugin |
| over the size limit | `RESOURCE_EXHAUSTED`, "SubscribeRequest is too large: <decoder message>" |

- `<reason>` uses the plugin's texts, checked in its order: accounts, commitment value, data slices.
- `UNIMPLEMENTED` is returned only for an otherwise valid request.

## Replay

- `first_available` is the oldest slot from which a `from_slot` replay is complete. Before the first record it is `u64::MAX`, as in the plugin.
- A publisher that claims slot `u64::MAX` leaves no slot after it. `first_available` then stays `u64::MAX` and every `from_slot` gets `OUT_OF_RANGE`.
- A `from_slot` below `first_available` gets `OUT_OF_RANGE`.
- Any `from_slot` before the first record also gets `OUT_OF_RANGE`, with no resume slot. Resubscribe without `from_slot`.
- Records whose own slot is below `from_slot` (late writes of an older slot) are skipped, during the replay and once the stream is live.

## Stream endings

| cause | status |
|---|---|
| needed records were evicted | `INTERNAL`, "lagged to send an update" |
| journal overran the shard's cursor | `INTERNAL`, "lagged to receive geyser messages" |
| lost updates (gap record) | `DATA_LOSS`, "stream gap (<cause>)" |
| publisher process exited | `DATA_LOSS`, "the validator stopped publishing, updates after its last one may be lost" |
| `from_slot` not available | `OUT_OF_RANGE`, "broadcast from <slot> is not available, last available: <first_available>" |
| shutdown | `UNAVAILABLE`, "server is shutting down try again later" |
| end of a capture | `OK` |

- A non-OK status with a resume slot ends with `, resubscribe with from_slot <slot>` and has the trailer `x-hydrant-resume-slot: <slot>`. Resubscribing from it leaves no gap.
- When no replay is complete, after a publisher claimed slot `u64::MAX`, a non-OK status ends with `, no replay is complete` and has no trailer. Resubscribe without `from_slot`.
- The resume slot is never one the server would refuse. If the last sent slot is below `first_available`, the status names `first_available`. The rest of the older slot is lost.
- `<cause>` is the Rust `Debug` text of the cause, with a lost count named `accounts`, for example `Dropped { lane: 2, accounts: 3 }`. It may change.
- A `Reconnected` gap starts a new generation. Its resume slot is one above the highest slot held before. New updates sit at or above it in replay order, whatever their own slot. Replays from below it get `OUT_OF_RANGE`. If the first update after the gap has a slot above the resume slot, replays from below that slot get `OUT_OF_RANGE` too. So a client that follows the resume slot misses nothing, even after a validator restart from an older snapshot.

A client that keeps the connection open but stops reading gets no status:

- Every 2.5 s (a quarter of the 10 s ping interval) the server checks streams.
- A stream is reset (`RST_STREAM` `CANCEL`) if its next undelivered record is older than the oldest retained one and it was not polled since the last check. This happens within 5 s by default.
- The connection and its other streams continue. Resume with a new subscription and `from_slot`.
- A stream inside the retained window is never reset. A slow reader gets the lagged status instead.

## Pings and message size

- Every stream gets a `ping` at open, then every 10 s. A quiet validator never closes a stream.
- Streams with no subscription yet, or with a closed request side, stay open, get pings and get the shutdown status.
- An update can hold a 10 MiB account plus fields. Raise the decode limit above tonic's 4 MiB default. `grpc_load` uses 64 MiB.

## Field differences

| field | value |
|---|---|
| `created_at` | Validator publish stamp (`CLOCK_MONOTONIC`) mapped to realtime. Not the plugin's callback time. |
| `rent_epoch` | Omitted when zero. |
| `is_startup` | Always false. |
| `bank_id` | From the stream. |
| `write_version`, `slot`, `lamports`, `owner`, `executable`, `txn_signature` | From the event. Zeros omitted, as in the plugin. |
| `txn_index` | Never set, as in the plugin. |

- The `created_at` offset is resampled every 64 cells and when the ring is empty. Unstamped updates and capture replays get the realtime clock at encode time.
- An all-zero signature means no transaction. `nonempty_txn_signature` tests this.

## Client compatibility

Works: `subscribe()`, `subscribe_once()` and `subscribe_with_request()` (Rust and TypeScript) with `accounts` filters, unset or processed `commitment`, data slices, pings and optional `from_slot`.

Does not work:

- `subscribe_with_reconnect` (Rust) and `subscribeWithReconnect` (TypeScript binding of it). They add `slots["__reconn"]` and `blocks_meta["__reconn"]` filters, which get `UNIMPLEMENTED`, and the client does not retry that.
- Any request mixing `accounts` with `slots`, `blocks_meta` or another stream.

To resume, keep the slot of the last processed update and call `subscribe()` with it as `from_slot`.

## Differences from the plugin

- Resume slot text, trailer, and `DATA_LOSS` on gaps are hydrant only.
- The plugin cuts slow clients at a weight limit. Hydrant cuts them when the journal evicts their position.
- `from_slot` replays records in arrival order, starting at the first record at or above that slot and skipping later records of older slots, which the stream also skips once it is live. The plugin replays each sealed bank's latest write per account.
- The first slot after the daemon attached is never replayable. The floor is the first record's slot plus one.
- `from_slot` on an empty journal is refused. The plugin accepts it and goes live.
- Filter names are alphabetical. The plugin's order is undefined (hash map).
- A filter change during replay applies to the records the daemon received after the change. The records before it are replayed with the earlier filters, of which a stream that is not being read keeps at most 64 sets, and the first `from_slot` applies to both. Of two requests read in one poll, only the later filters run, with the first `from_slot`. The plugin finishes the replay with the first filters.
- No startup snapshot. `x-request-snapshot` is ignored. The validator fork does not publish the accounts it restores from a snapshot: it creates the stream after the snapshot has loaded and ignores the restore notifications.
- `created_at` and the other fields differ as listed in [Field differences](#field-differences).
- Updates are ordered by publish stamp across ring lanes, with the exceptions under [Order of one account's writes](#order-of-one-accounts-writes).
- `--max-filters` defaults to 128. The plugin's `accounts.max` defaults to unlimited.
- A cuckoo filter is validated and capped, and refused under `--reject-accounts`, as listed under [Subscribe requests](#subscribe-requests).
- Auth is the static `--x-token`, compared in constant time. No file, HTTP or metadata modes, no rate limits.
- Server windows are hyper's defaults, not configurable.

## Order of one account's writes

Two writes of one account (same `bank_id` and pubkey) can reach the daemon on different ring lanes, with publish stamps that disagree with their `write_version` by a few nanoseconds.

The older `write_version` is sent first when:

- both are on the same lane;
- their stamps are equal;
- the older one is still being read from the ring, in several cells, when the newer one is ready;
- the older one has the later stamp, and each is the next update of its lane at the same moment.

The newer one is sent first, in stamp order, when:

- it was already sent before the older one was read from the ring;
- the older one has the later stamp and is behind another update on its lane;
- the older one has the later stamp and is itself waiting for an update that is not the next of its lane.

So `write_version` can go backwards for an account on rare occasions. A client that keeps the latest state should compare `write_version` within a `bank_id` and drop the older update.

The daemon holds at most 1,048,576 complete updates for ordering. At that bound it sends the oldest one. An older write still being read from the ring at that moment is dropped and reported once as a `Torn` gap, which ends the streams with `DATA_LOSS` like any gap.

## Known limits

- A `--reject-owners` update is dropped after its journal space was reserved. With concurrent lanes some space can stay unused until its segment is evicted.
- One journal budget (`--journal-bytes`) for all subscribers. A subscriber that keeps reading but falls further behind than the journal holds is closed with a resume slot. One that stops reading is reset, as described under Stream endings.

## Wire format and test data

- Wire format: `geyser.proto` from the `yellowstone-grpc-proto` crate (Apache-2.0).
- `hydrant-solana/tests/fixtures/capture-small.bin` comes from a synthetic test cluster. Set `HYDRANT_CAPTURE_SMALL` to test with another capture.
