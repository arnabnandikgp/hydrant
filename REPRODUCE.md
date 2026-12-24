# Reproducing bounded live reads

The default reader still receives one cell at a time. The live-only
`--pump-batch-size N` option reserves up to 1–32 available cells on one lane.
It waits for the first cell only. A cap of 1 exercises the batch API.
A 1 MiB account needs 271 cells, so even cap 32 needs multiple reads.
The temporary Git dependency in [UPSTREAM.md](UPSTREAM.md) is required
to build both modes.

## Try it on Linux

Use a clean checkout, Git, tar, a C toolchain, Python 3.9+ and Rust 1.99.1.
Allow at least 12 GiB of guest memory for the daemon's default 10 GiB
journal. Keep loopback port 19873 free. These commands use synthetic
publishers on the live event system and need no validator or capture.

```bash
git clone --branch feat/batched-ingestion --single-branch https://github.com/arnabnandikgp/hydrant.git
cd hydrant
export RUSTUP_TOOLCHAIN=1.99.1 CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0
export CARGO_PROFILE_RELEASE_DEBUG=0
cargo build --locked --release -p hydrant-solana --bin hydrant-solana
python3 -B demo/run.py journal mixed4 --full --arms scalar batch1 batch8 batch16
python3 -B demo/run.py journal mixed4 --hz 8300 --warm 2 --seconds 2
python3 -B demo/run.py grpc small4
python3 -B demo/run.py grpc mixed4
```

Each command runs the producer and receivers together. The Python driver
exports HEAD to a temporary directory, builds the daemon before adding
the benchmark target, then starts the Rust driver in a fresh directory
per arm. Uncommitted changes are ignored. In `grpc` mode four real
account publishers feed a separate release daemon and two Tonic clients
subscribe to every account. The driver waits for every client to see
all four sentinel writes before warmup. The commands above run each
of the following invocations once per workload, with a new `EVENTS`
directory and an active publisher for each run.

```bash
hydrant-solana --events-dir "$EVENTS" --grpc 127.0.0.1:19873 --pump-spin-us 12
hydrant-solana --events-dir "$EVENTS" --grpc 127.0.0.1:19873 --pump-spin-us 12 --pump-batch-size 16
```

The second prints `live-reader-batch-cap=16` after connecting. Running
either command on an empty directory just waits for a publisher.
The driver checks that the two scheduled input hashes match and reports
delivered counts and nearest-rank latencies. It validates account IDs,
order, sizes and sampled bytes. A short run checks operation. Repeat
with multiple seeds and balanced arm order for a performance comparison.

`small4` sends 165-byte accounts. In `mixed4` every 200th update has
1 MiB of data. Both default to bursts of 16 at 2,000 updates/s with
one second each for warmup and measurement. `journal` mode exercises
the reader directly with one port and a 1 GiB private journal.
Use `--full` for byte-by-byte journal verification. For one full-length
ingestion comparison run the following.

```bash
python3 -B demo/run.py journal mixed4 --hz 8300 --warm 2 --seconds 12 --seed 401
```

## Measurements

Measured code [2a249e7](https://github.com/arnabnandikgp/hydrant/commit/2a249e7da447f7890e7dcfecfb19c65bf7fbc840)
on Linux ARM64 in an Apple M3 VM with a six-CPU quota and 8 GiB of
memory. The longer study used a 1 GiB journal for both ingestion and
gRPC. Each main arm used the same 2 s warmup and 12 s measurement,
8,300 updates/s and four active lanes. Each of ten paired seeds delivered
99,600 measured updates including 498 large accounts. All pairs passed
the rate and scheduling gates.

| Publish start to journal port, or pump cost | Scalar | Cap 16 | Median paired reduction | Seeds lower |
|---|---:|---:|---:|---:|
| Small p99 | 219.2 µs | 130.8 µs | 40.2% | 7/10 |
| Large p50 | 404.6 µs | 328.6 µs | 19.0% | 10/10 |
| Large p99 | 689.7 µs | 571.8 µs | 17.0% | 7/10 |
| Pump CPU per payload MiB | 907.0 µs | 824.0 µs | 11.3% | 9/10 |

Columns show medians across runs. Reductions are computed for each
matched seed before taking the median. Small-account tails were unstable.
On seed 433 small p99 rose from 69 to 629 µs. Against the unmodified
upstream build, cap 16 improved small p99 by only 0.9% and large p50 by
19.0% in paired comparisons. A small-only control had 13.0% worse small
p99 than scalar across four seeds.

At 2,000/s, the median paired change in small-account gRPC p99 was 1.8%
worse with two clients and 6.6% better with sixteen. At 8,300/s none of
the six 16-client pairs met the scheduling cutoff. Treat this as an
opt-in ingestion experiment. There is no general end-to-end or maximum
throughput claim.
