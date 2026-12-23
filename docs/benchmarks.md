# Latency results

Time from publish until the client has the update, as p50 / p99.

- Median of 3 runs (5 for the light load at 2 clients).
- Every client receives every update.
- The shared ring reader spins on its own core.
- gRPC figures are for the first client that connected.

Mainnet-sized load: synthetic, 8,300 updates a second, evenly spaced. Sizes come from a mainnet capture: 7.6 KB on average, with about 41 updates a second of 1 MiB.

| Clients | geyser plugin | hydrant gRPC | hydrant shared ring | hydrant RDMA |
|---|---|---|---|---|
| 2 | 9.0 µs / 315 µs | 9.0 µs / 160 µs | **2.0 µs / 182 µs** | 4.1 µs / 549 µs |
| 16 | 19 µs / 9.8 ms | 21 µs / 2.9 ms | **2.2 µs / 197 µs** | 6.3 µs / 8.9 ms |
With `--pump-spin-us` above the gap between updates the daemon's pump never sleeps, at one core's cost, and the shared ring reads **0.6 µs / 172 µs** at 2 clients and **0.7 µs / 192 µs** at 16.

Light load: a 60 s recording of a local 3-node cluster driven by `bench-tps`, replayed at its recorded times: 812 updates a second, 1.1 KB on average, in bursts of about 41.

| Clients | geyser plugin | hydrant gRPC | hydrant shared ring | hydrant RDMA |
|---|---|---|---|---|
| 2 | 9.9 µs / 41 µs | 8.3 µs / 67 µs | **0.7 µs / 20 µs** | 3.3 µs / 55 µs |
| 16 | 49 µs / 186 µs | 62 µs / 135 µs | **0.8 µs / 32 µs** | 7.1 µs / 348 µs |
| 256 | 1.4 ms / 11 ms | 1.1 ms / 5.3 ms | **0.8 µs / 28 µs** | 532 µs / 6.2 ms |
| 1,000 | 7.1 ms / 85 ms | 5.2 ms / 50 ms | **0.8 µs / 29 µs** | 2.4 ms / 38 ms |

Hardware, versions and method: [How it was measured](../README.md#how-it-was-measured).

## Against other libraries

The journal alone, without the validator → journal hop: one producer, 1,100-byte updates at 8,300 a second, readers polling, each library in its fastest mode. Median of 5 rounds, hydrant 96bb0af, 2026-12-23, the same machine on cores 8 to 15 and their siblings.

![Median latency with 8 readers, per library](libraries-latency.svg)

![Latency and producer cost from 1 to 14 readers, per library](libraries-scaling.svg)

| Readers | hydrant, threads | hydrant, processes | disruptor | crossbeam | bus | iceoryx2 | Unix sockets |
|---|---|---|---|---|---|---|---|
| 1 | **90 ns** / 35 ns | 131 ns / 36 ns | 90 ns / 26 ns | 201 ns / 142 ns | 191 ns / 125 ns | 290 ns / 195 ns | 612 ns / 308 ns |
| 8 | **161 ns** / 36 ns | 201 ns / 38 ns | 151 ns / 27 ns | 402 ns / 560 ns | 442 ns / 211 ns | 588 ns / 575 ns | 1.7 µs / 2.4 µs |
| 14 | **181 ns** / 37 ns | 211 ns / 38 ns | 171 ns / 27 ns | 588 ns / 922 ns | 524 ns / 223 ns | 900 ns / 952 ns | 2.8 µs / 4.3 µs |

Reader p50 / producer cost per update. tokio's broadcast is left out of the table: polling it makes readers contend with the sender for a lock; with sleeping readers it reads 2.6 µs at 8 readers.

With 128 KiB updates crossbeam, tokio, bus and iceoryx2 are faster: 4.2 to 4.3 µs to one reader, against 7.3 µs for hydrant. Every mode, size and rate, with CPU, memory and a stalled reader: [the full study](study/hydrant-vs-crossbeam.html), from `hydrant/benches/xbeam`; raw results in [study/data](study/data).
