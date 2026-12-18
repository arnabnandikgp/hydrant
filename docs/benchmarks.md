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

The journal against crossbeam, tokio broadcast, disruptor, bus, iceoryx2 and Unix sockets, one producer to N readers: [hydrant vs crossbeam](study/hydrant-vs-crossbeam.html), from `hydrant/benches/xbeam`.
