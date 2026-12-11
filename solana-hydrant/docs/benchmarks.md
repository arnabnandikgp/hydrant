# Measurements

Four ways to receive a validator's account updates, on two loads, at each client count: the Yellowstone geyser plugin, hydrant gRPC, the hydrant shared ring and hydrant RDMA.

## Setup

- Host: AMD Ryzen 9 9950X, Linux kernel 6.8. The server and every client run on this one machine.
- Latency: client receive time minus the update's creation stamp, read by two measuring clients beside the others. The tables give the first one, over the whole run.
- Runs: one run of 330 s per cell, each starting with an empty journal, so the journal's first fill is included. 2026-12-10 and 2026-12-11.
- Every client is subscribed to every account.
- Clients: the row's count includes the two measuring clients.
- Geyser plugin: the Yellowstone plugin in a host program, not in this repository, that feeds it the same load through its account-update call. Its measuring clients are gRPC clients.
- hydrant gRPC: the daemon, with gRPC clients.
- hydrant shared ring: every reader beyond the two measuring ones sleeps between updates on its own thread and is woken for each burst. The two measuring readers either spin, each holding one core, or sleep like the rest: one column each.
- hydrant RDMA: one exporter with a spinning serving thread, and spinning readers. Both ends are on this machine, through the internal loopback of one RDMA NIC (ConnectX-4 Lx, RoCE v2, MTU 1024), so the figures contain the NIC and both processes but no cable, no switch and no second machine.
- CPU is that of the serving side in cores: the plugin's serving threads inside the validator's process, hydrant's daemon, or the daemon plus the RDMA exporter.

## Mainnet-shaped load

About 9,300 updates a second, 56 MB/s, 6 KB on average, about 25 a second near 1 MB. 10 GiB journal. p50 / p99 / p99.9 in µs.

| Clients | geyser plugin | hydrant gRPC | shared ring, spinning reader | shared ring, sleeping reader | hydrant RDMA |
|---|---|---|---|---|---|
| 2 | 18.1 / 372 / 892 | 18.7 / 184 / 693 | 6.9 / 106 / 552 | 9.4 / 124 / 758 | 12.0 / 263 / 796 (1 reader) |
| 16 | 39.0 / 5,227 / 10,265 | 26.3 / 1,841 / 2,857 | 7.2 / 125 / 592 | 10.2 / 162 / 730 | 30.1 / 4,240 / 6,673 |

| Clients | plugin CPU | gRPC CPU | shared ring CPU | RDMA CPU |
|---|---|---|---|---|
| 2 | 0.09 | 0.13 | 0.04 | 0.04 and 1.0 for the exporter |
| 16 | 1.20 | 0.68 | 0.06, and 0.45 for the 14 sleeping readers | 0.04 and 1.0 for the exporter |

- The RDMA row at 2 clients is one remote reader with a shared-ring reader beside it. When these were measured, its default reader copied each payload out of its ring, and a reader opened with `connect_trusting`, which lends the payload from the ring, measured 11.9 / 210 / 720. The default reader now copies each frame once into its own buffer, checks the frame's sum on that copy and lends the payload from it; neither figure has been measured again since.
- This load was not run at 256 or 1,000 clients: that is 14 and 56 GB/s, and the machine does not move that. The RDMA NIC's loopback carries 6.5 GB/s.

## Light load

About 940 updates a second, 2.2 KB on average, none above 16 KiB, in bursts of about five. 1 GiB journal. p50 / p99 / p99.9 in µs.

| Clients | geyser plugin | hydrant gRPC | shared ring, spinning reader | shared ring, sleeping reader | hydrant RDMA |
|---|---|---|---|---|---|
| 2 | 23.0 / 44 / 63 | 23.4 / 46 / 745 | 10.5 / 20 / 177 | 15.9 / 30 / 231 | 17.4 / 35 / 196 |
| 16 | 40.5 / 70 / 115 | 31.5 / 52 / 234 | 10.7 / 20 / 120 | 17.3 / 32 / 218 | 30.6 / 83 / 159 |
| 256 | 268 / 730 / 952 | 184 / 485 / 654 | 10.7 / 20 / 123 | 19.0 / 86 / 190 | 227 / 957 / 1,189 |
| 1,000 | 1,324 / 5,863 / 13,591 | 680 / 4,492 / 9,906 | 11.0 / 21 / 119 | 237 / 325 / 712 | 841 / 3,831 / 5,353 |

| Clients | plugin CPU | gRPC CPU | shared ring CPU | RDMA CPU |
|---|---|---|---|---|
| 2 | 0.01 | 0.01 | 0.004 | 1.0 for the exporter |
| 16 | 0.05 | 0.05 | 0.006, and 0.04 for the sleeping readers | 1.0 |
| 256 | 0.91 | 0.57 | 0.04, and 0.80 for the sleeping readers | 1.0 |
| 1,000 | 4.90 | 2.86 | 0.14, and 3.2 for the sleeping readers | 1.0 |

- In every row with more than two clients, every client attached and received the stream: none refused, none silent, no gaps, no reader lapped.
- The RDMA exporter pins 66 MB with 2 readers and 75 MB with 1,000 on this load, and 131 MB on the mainnet-shaped load.
- A gRPC client that connects after the others is slower than one that connects first: the second measuring client's p50 was 38 µs at 16 clients, 324 µs at 256 and 1,894 µs at 1,000. In these runs the daemon offered every update to its clients in the order they connected. It now starts each update one client later, so no client is always first or last. The tables have not been measured again since.

## What causes each figure

- **Shared ring, spinning reader, flat with reader count:** a reader maps the journal and reads it in place. The daemon copies nothing per reader.
- **Shared ring, sleeping reader, slower with reader count:** the daemon wakes every sleeping reader for each burst, four from the pump and the rest from a helper thread, one after another. With 1,000 sleeping readers a reader waits 237 µs at the median and the daemon spends 0.14 cores waking. At 256 the figure depends on where the reader stands in that order: the first measuring reader read 19.0 µs over the whole run and 66 µs over its second half, the second 18.7 and 23 µs.
- **gRPC and the plugin at 2 clients:** level at the median. hydrant has a stage in front of its gRPC server (ring, pump, journal) that takes about 6 µs; the plugin has none but serialises inside the validator.
- **gRPC ahead of the plugin from 16 clients:** the plugin does its per-client work for every subscriber of an update before the next update; hydrant's shards serve clients from the journal in parallel.
- **p99 at 16 clients on the mainnet-shaped load:** the updates near 1 MB. Each takes milliseconds to reach 16 clients, and the small updates created meanwhile wait behind it.
- **RDMA with many readers:** the NIC. While any write is outstanding the exporter moves 6.6 GB/s, and the NIC alone, driven by a bare program, moves 6.4 to 6.5 GB/s. A burst of five updates is 12 KB per reader, so one round is 3 MB at 256 readers and 12 MB at 1,000, and a reader waits half a round on average. At 256 readers the median of 244 µs in an instrumented run was 13 µs from publish to the exporter and the rest waiting for and crossing the NIC.
- **RDMA p99 at 16 readers on the mainnet-shaped load (4.2 ms):** sixteen copies of a 1 MB update through the NIC, at about 270 µs each.
- **RDMA behind gRPC at 256 and 1,000 here:** on one machine a gRPC stream is copied in memory by the kernel on several cores and never reaches a NIC, while every RDMA reader's bytes cross the one NIC. Readers on other machines were not measured: there is no second machine.
- **Plugin at 16 clients, 39 µs here and 23 µs elsewhere:** the client mix. With 10 % of clients subscribed to everything and the rest filtered, the fleet receives 5x fewer accounts and the plugin's p50 at 16 clients is 23 µs and its p99 925 µs. Every row above subscribes every client to everything.

## Validator cost

- Load: a local 3-node cluster driven by `bench-tps`, about 800 account updates/s, the validator itself publishing.
- Runs: same host, 60 s each, 2026-12-09.
- Cost: the time the validator's publishing threads spend per update.
- Validator: the branch `loocapro/hydrant-account-publisher` of the Agave fork named in the [README](../README.md).

| | clients | validator cost per update, median (range) | runs |
|---|---|---|---|
| geyser plugin | 1 | 826 ns (819 to 854) | 3 |
| geyser plugin | 16 | 528 ns (515 to 582) | 3 |
| hydrant gRPC | 1 | 216 ns (212 to 224) | 4 |
| hydrant shared ring, spinning reader | 1 | 216 and 267 ns | 2 |

An older validator build read 314 to 340 ns for hydrant gRPC, alternating with this build in the same session, and 331 to 445 ns the day before. It predates two publish-path changes, which were not measured separately: the ring crate now wakes a sleeping pump with one system call per sleep instead of one per publish, and hydrant no longer writes a lane note on every publish. At 800 updates/s the pump is asleep for most publishes, so the old build paid a wake-up call on nearly every one.

## Limits found while measuring

- In these runs one process could hold at most 49 shared-ring readers: each mapped the whole journal file, 2.58 TiB of address space on this machine, and a process has 128 TiB. The 1,000-reader rows used 23 processes. A reader now maps the journal only up to its large area and reads large updates with `pread`, so the limit no longer applies. How many readers one process holds has not been measured again.
- A remote RDMA reader does not sleep: it holds one core.
