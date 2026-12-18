# Latency results

Time from publish until the client has the update, as p50 / p99.

- Median of 3 runs (5 for the light load at 2 clients).
- Every client receives every update.
- The shared ring reader spins on its own core.
- gRPC figures are for the first client that connected.

Mainnet-sized load: synthetic, 8,300 updates a second, evenly spaced. Sizes come from a mainnet capture: 7.6 KB on average, with about 41 updates a second of 1 MiB.

| Clients | geyser plugin | hydrant gRPC | hydrant shared ring | hydrant RDMA |
|---|---|---|---|---|
| 2 | 8.4 µs / 258 µs | 8.3 µs / 158 µs | **2.3 µs / 164 µs** | 4.4 µs / 541 µs |
| 16 | 18 µs / 9.0 ms | 20 µs / 2.8 ms | **2.4 µs / 170 µs** | 6.6 µs / 8.9 ms |

Light load: a 60 s recording of a local 3-node cluster driven by `bench-tps`, replayed at its recorded times: 812 updates a second, 1.1 KB on average, in bursts of about 41.

| Clients | geyser plugin | hydrant gRPC | hydrant shared ring | hydrant RDMA |
|---|---|---|---|---|
| 2 | 9.9 µs / 44 µs | 7.9 µs / 62 µs | **1.6 µs / 24 µs** | 4.2 µs / 49 µs |
| 16 | 46 µs / 180 µs | 61 µs / 143 µs | **1.7 µs / 27 µs** | 7.2 µs / 352 µs |
| 256 | 1.4 ms / 15 ms | 1.3 ms / 6.3 ms | **1.6 µs / 44 µs** | 512 µs / 6.2 ms |
| 1,000 | 7.6 ms / 86 ms | 5.8 ms / 50 ms | **1.6 µs / 40 µs** | 2.4 ms / 38 ms |

Hardware, versions and method: [How it was measured](../README.md#how-it-was-measured).

## Against other libraries

The journal alone, without the validator → journal hop: one producer, 1,100-byte updates at 8,300 a second, readers polling, each library in its fastest mode. Median of 5 rounds, hydrant 71b917f, 2026-12-18, the same machine on cores 8 to 15 and their siblings.

![Median latency with 8 readers, per library](libraries-latency.svg)

![Latency and producer cost from 1 to 14 readers, per library](libraries-scaling.svg)

| Readers | hydrant, threads | hydrant, processes | disruptor | crossbeam | bus | iceoryx2 | Unix sockets |
|---|---|---|---|---|---|---|---|
| 1 | **90 ns** / 35 ns | 131 ns / 37 ns | 90 ns / 26 ns | 211 ns / 144 ns | 191 ns / 125 ns | 290 ns / 193 ns | 612 ns / 311 ns |
| 8 | **161 ns** / 36 ns | 191 ns / 37 ns | 161 ns / 26 ns | 402 ns / 560 ns | 450 ns / 215 ns | 604 ns / 573 ns | 1.7 µs / 2.4 µs |
| 14 | **181 ns** / 37 ns | 211 ns / 38 ns | 171 ns / 26 ns | 588 ns / 917 ns | 532 ns / 231 ns | 900 ns / 966 ns | 2.8 µs / 4.3 µs |

Reader p50 / producer cost per update. tokio's broadcast is left out of the table: polling it makes readers contend with the sender for a lock; with sleeping readers it reads 2.7 µs at 8 readers.

With 128 KiB updates crossbeam, tokio, bus and iceoryx2 are faster: about 4 µs to one reader, against 7.3 µs for hydrant. Every mode, size and rate, with CPU, memory and a stalled reader: [the full study](study/hydrant-vs-crossbeam.html), from `hydrant/benches/xbeam`; raw results in [study/data](study/data).
