# Latency results

Time from publish until the client has the update, as p50 / p99.

- Median of 3 runs (5 for the light load at 2 clients).
- Every client receives every update.
- The shared ring reader spins on its own core.
- gRPC figures are for the first client that connected.

Mainnet-sized load: synthetic, 8,300 updates a second, evenly spaced. Sizes come from a mainnet capture: 7.6 KB on average, with about 41 updates a second of 1 MiB.

| Clients | geyser plugin | hydrant gRPC | hydrant shared ring | hydrant RDMA |
|---|---|---|---|---|
| 2 | 8.2 µs / 260 µs | 8.6 µs / 148 µs | **2.2 µs / 170 µs** | 4.3 µs / 565 µs |
| 16 | 18 µs / 9.0 ms | 20 µs / 2.8 ms | **2.4 µs / 192 µs** | 6.4 µs / 8.9 ms |

Light load: a 60 s recording of a local 3-node cluster driven by `bench-tps`, replayed at its recorded times: 812 updates a second, 1.1 KB on average, in bursts of about 41.

| Clients | geyser plugin | hydrant gRPC | hydrant shared ring | hydrant RDMA |
|---|---|---|---|---|
| 2 | 11 µs / 54 µs | 8.7 µs / 97 µs | **1.6 µs / 26 µs** | 4.2 µs / 74 µs |
| 16 | 57 µs / 223 µs | 61 µs / 148 µs | **1.7 µs / 22 µs** | 7.2 µs / 352 µs |
| 256 | 1.5 ms / 12.8 ms | 1.3 ms / 6.5 ms | **1.7 µs / 23 µs** | 524 µs / 6.2 ms |
| 1,000 | 7.3 ms / 93 ms | 5.9 ms / 48 ms | **1.7 µs / 40 µs** | 2.3 ms / 38 ms |

Hardware, versions and method: [How it was measured](../README.md#how-it-was-measured).

The journal against crossbeam, tokio broadcast, disruptor, bus, iceoryx2 and Unix sockets, one producer to N readers: [hydrant vs crossbeam](study/hydrant-vs-crossbeam.html), from `hydrant/benches/xbeam`.
