# Measurements

Four ways to receive a validator's account updates, on two loads, at each client count: the Yellowstone geyser plugin, hydrant gRPC, the hydrant shared ring and hydrant RDMA.

## Setup

- Code: hydrant at commit 696359f, measured 2026-12-12. The 2-client cells were measured again at a5850cc and 42a0f27: see [the check at later commits](#the-check-at-later-commits).
- Host: AMD Ryzen 9 9950X, 16 cores and 32 threads, Linux 6.8.0-147-generic. The server and every client run on this one machine.
- Pinning: every process of a cell runs on cores 0 to 7 and their siblings 16 to 23, which share one L3 cache. The publisher is on cpu 0, the daemon's pump on 1, its gRPC shards on 2 and 3 and its other threads on 18. The two measuring clients are on 5 and 6. The other gRPC clients run on 4 to 7 and 20 to 23, the other shared-ring readers on 4, 7, 20 and 23, the RDMA exporter on 4, and the other RDMA readers on 7 and 23, or 7 and 20 to 23 from 256 readers. The plugin's host runs on 1 to 3 and 18.
- Other work on the machine was confined to the other cores. A run that saw load on cores 16, 17 or 19, which no cell uses, or another program using the RDMA NIC during an RDMA cell, was set aside and run again.
- Latency: client receive time minus the update's creation stamp, read by two measuring clients beside the others. The tables give the first one, over the whole run.
- Runs: 3 runs per cell, 5 for the light load at 2 clients. A table gives the median of the runs. Each run starts with an empty journal, so the journal's first fill is included.
- Every client is subscribed to every account.
- Clients: the row's count includes the two measuring clients.
- Geyser plugin: the Yellowstone plugin in a host program, not in this repository, that feeds it the same load through its account-update call. Its clients are gRPC clients.
- hydrant gRPC: the daemon, with gRPC clients.
- hydrant shared ring: every reader beyond the two measuring ones sleeps between updates on its own thread and is woken for each burst. The two measuring readers either spin, each holding one core, or sleep like the rest: one column each.
- hydrant RDMA: one exporter with a spinning serving thread, and spinning readers opened with `Remote::connect`, which check each frame's sum. Both ends are on this machine, through the internal loopback of one RDMA NIC (ConnectX-4 Lx, RoCE v2, MTU 1024), so the figures contain the NIC and both processes but no cable, no switch and no second machine.
- CPU is that of the serving side in cores: the plugin's threads in its host, hydrant's daemon, and the RDMA exporter. The sleeping readers' column is the readers' own threads.

## Mainnet-sized load

A synthetic load: 8,300 updates a second, evenly spaced, for 100 s. Their sizes are those of 93,347 updates of a mainnet capture, taken in order and round again: 7.6 KB on average, half of them 165 bytes or less, about 41 a second of 1 MiB, the largest. 63 MB/s. 2 GiB journal. p50 / p99 / p99.9 in µs.

| Clients | geyser plugin | hydrant gRPC | shared ring, spinning reader | shared ring, sleeping reader | hydrant RDMA |
|---|---|---|---|---|---|
| 2 | 8.2 / 260 / 541 | 8.6 / 148 / 598 | 2.2 / 170 / 623 | 3.3 / 178 / 696 | 4.3 / 565 / 1,229 |
| 16 | 17.9 / 9,044 / 16,515 | 19.5 / 2,785 / 5,964 | 2.4 / 192 / 737 | 3.6 / 199 / 967 | 6.4 / 8,913 / 15,598 |

| Clients | plugin CPU | gRPC CPU | shared ring CPU | RDMA CPU |
|---|---|---|---|---|
| 2 | 0.13 | 0.38 | 0.14 | 0.14 and 1.0 for the exporter |
| 16 | 0.83 | 0.61 | 0.17, and 1.6 for the 14 sleeping readers | 0.14 and 1.0 for the exporter |

- The RDMA row at 2 clients is two remote readers. Readers opened with `connect_trusting`, which check a frame's sum where it landed and lend the payload from the ring, measured 4.4 / 614 / 1,262.
- The spread between runs is small on this load except for gRPC: p99 145 to 219 µs and p99.9 582 to 1,376 µs at 2 clients, p99 2,130 to 3,015 µs at 16.
- This load was not run at 256 or 1,000 clients: that is 16 and 63 GB/s of deliveries.

## Light load

The account updates of a local 3-node cluster driven by `bench-tps`, recorded for 60 s and replayed at their recorded times, without the three accounts of 1 MiB and more that were created during the recording: 48,561 updates, 812 a second, 1.1 KB on average, the largest 131 KB, in about 1,185 bursts of about 41. 1 GiB journal. p50 / p99 / p99.9 in µs.

| Clients | geyser plugin | hydrant gRPC | shared ring, spinning reader | shared ring, sleeping reader | hydrant RDMA |
|---|---|---|---|---|---|
| 2 | 10.6 / 54 / 114 | 8.7 / 97 / 1,688 | 1.6 / 26 / 92 | 2.0 / 41 / 2,556 | 4.2 / 74 / 344 |
| 16 | 57 / 223 / 356 | 61 / 148 / 2,490 | 1.7 / 22 / 85 | 2.1 / 59 / 2,261 | 7.2 / 352 / 418 |
| 256 | 1,540 / 12,845 / 15,320 | 1,294 / 6,488 / 8,782 | 1.7 / 23 / 81 | 2.3 / 89 / 1,851 | 524 / 6,226 / 6,947 |
| 1,000 | 7,340 / 93,323 / 100,663 | 5,898 / 47,710 / 60,817 | 1.7 / 40 / 99 | 5.0 / 418 / 934 | 2,326 / 37,749 / 47,710 |

| Clients | plugin CPU | gRPC CPU | shared ring CPU | RDMA CPU |
|---|---|---|---|---|
| 2 | 0.005 | 0.008 | 0.003 | 1.0 for the exporter |
| 16 | 0.013 | 0.011 | 0.003, and 0.02 for the sleeping readers | 1.0 |
| 256 | 0.20 | 0.11 | 0.004, and 0.27 for the sleeping readers | 1.0 |
| 1,000 | 0.76 | 0.39 | 0.008, and 0.95 for the sleeping readers | 1.0 |

- In every row, every client attached and received the stream: none refused, none silent, no gaps, no reader lapped.
- The p99.9 of this load is the 49th slowest of 48,561 updates and moves from run to run. At 2 clients it ranged from 696 to 3,015 µs for gRPC, from 98 to 3,572 µs for the sleeping shared-ring reader and from 133 to 1,327 µs for RDMA; at 16 clients from 193 to 2,654 µs for gRPC. The p99 at 2 clients ranged from 79 to 186 µs for gRPC, 13 to 37 µs for the spinning shared-ring reader and 62 to 110 µs for RDMA.
- At 2 clients, `connect_trusting` readers measured 4.3 / 65 / 172.
- The RDMA exporter pins 66 MB with 2 readers, 68 MB with 256 and 75 MB with 1,000, and 66 MB on the mainnet-sized load.
- The daemon starts each update one gRPC client later than the last, so no client is always first: among 1,000 clients the medians of the clients' own p50 ran from 5.7 to 6.2 ms, and with the plugin from 6.5 to 8.7 ms.

## What causes each figure

- **Shared ring, spinning reader, flat with reader count:** a reader maps the journal and reads it in place. The daemon copies nothing per reader.
- **Shared ring, sleeping reader, slower with reader count:** the daemon wakes every sleeping reader for each burst, one after another. Among 1,000 sleeping readers the measuring reader waits 5.0 µs at the median and 279 µs at p90, and the readers' own threads use 0.95 cores.
- **gRPC and the plugin at 2 and 16 clients:** within 1.2x of each other at the median, either way. hydrant has a stage in front of its gRPC server (ring, pump, journal); the plugin has none but serialises inside the validator.
- **gRPC ahead of the plugin from 256 clients, and in the tail at 16 on the mainnet-sized load:** the plugin does its per-client work for every subscriber of an update before the next update; hydrant's shards serve clients from the journal in parallel.
- **p99 on the mainnet-sized load:** the updates of 1 MiB, about 41 a second. Each takes hundreds of microseconds to reach a client, milliseconds to reach 16, and the small updates created meanwhile wait behind it.
- **RDMA with many readers:** every reader's bytes cross the one NIC, one reader after another. A burst of about 41 updates is about 44 KB per reader, so one round is 11 MB at 256 readers and 44 MB at 1,000, and a reader waits for its turn.
- **RDMA p90 and p99 at 16 readers on the mainnet-sized load (1.5 ms and 8.9 ms):** sixteen copies of each 1 MiB update through the NIC.

## Validator cost

- Load: a local 3-node cluster driven by `bench-tps` (2,000 transactions a batch, 2 threads), 810 to 860 account updates a second, published by the observing validator itself.
- Runs: same host, 2026-12-12, a 60 s window per run, the observing validator restarted for each run and pinned to cores 3 to 5 and 19 to 21. The cluster's other validators, the faucet and `bench-tps` ran on the rest of cores 0 to 7 and 16 to 23.
- Cost: the time the validator's committing threads spend in the accounts notifier, per update.
- Validator: the branch `loocapro/hydrant-account-publisher` of the Agave fork named in the [README](../README.md), which builds hydrant at commit 54c74fbf. Its publish path is the code of 696359f: `hydrant/src/ring/lane.rs` is the same, and `account_event.rs` differs in one constant.
- Clients: the gRPC clients run on one core. All of them were connected during the window in every run that recorded it, which is all but the first plugin runs.

| | clients | validator cost per update, median (range) | runs |
|---|---|---|---|
| geyser plugin | 1 | 348 ns (324 to 377) | 3 |
| geyser plugin | 16 | 283 ns (277 to 308) | 3 |
| hydrant gRPC | 1 | 326 ns (317 to 334) | 3 |
| hydrant shared ring, spinning reader | 1 | 312 ns (311 to 324) | 3 |

On this load the four costs are within 1.3x of each other. The figures published before, from 2026-12-09 (826 ns for the plugin with one client, 216 ns for hydrant gRPC), were not reproduced.

## Limits found while measuring

- One process held 998 shared-ring readers in these runs: a reader maps the journal only up to its large area and reads large updates with `pread`.
- A default RDMA reader pins a landing ring of 64 MiB, sized for the largest account of 10 MiB at every journal budget. This machine lets a process pin 16 GB, so one process holds about 246 readers. The runs split the readers into processes of at most 200, and the 1,000-reader row pins 64 GB on the reading side, enough on this 123 GB machine to wake the kernel's page reclaim on the measuring cores in one of the four tries.
- A remote RDMA reader does not sleep: it holds one core.

## The check at later commits

The 2-client cells were run once more at a5850cc and at 42a0f27, later heads of the branch, the same evening as a run of the same cells at 696359f. Between 696359f and 42a0f27 the RDMA exporter came to park on the journal for readers that started from a slot and to check for a stop on every turn, a receiver to set its floor after a seek and to report an update it cannot read as a gap, and a journal to carry a generation in its bell and its RDMA offer. p50 / p99 / p99.9 in µs:

| Cell | 696359f, same evening | a5850cc | 42a0f27 |
|---|---|---|---|
| mainnet-sized, geyser plugin | 8.6 / 311 / 655 | 9.0 / 291 / 598 | 8.2 / 262 / 533 |
| mainnet-sized, gRPC | 8.7 / 219 / 1,376 | 8.3 / 190 / 1,458 | 8.6 / 188 / 1,098 |
| mainnet-sized, shared ring, spinning | 2.2 / 170 / 623 | 2.2 / 170 / 614 | 2.2 / 180 / 713 |
| mainnet-sized, shared ring, sleeping | 3.4 / 199 / 836 | 3.5 / 203 / 1,163 | 3.4 / 184 / 860 |
| mainnet-sized, RDMA | 4.4 / 573 / 1,229 | 4.3 / 573 / 1,278 | 4.3 / 557 / 1,229 |
| mainnet-sized, RDMA, `connect_trusting` | 4.5 / 623 / 1,245 | 4.5 / 647 / 1,360 | 4.4 / 606 / 1,212 |
| light, geyser plugin | 10.0 / 44 / 102 | 10.2 / 58 / 97 | 10.6 / 55 / 115 |
| light, gRPC | 8.1 / 186 / 3,015 | 8.0 / 70 / 2,392 | 9.0 / 73 / 156 |
| light, shared ring, spinning | 1.7 / 37 / 139 | 1.6 / 13 / 76 | 1.7 / 32 / 2,785 |
| light, shared ring, sleeping | 1.7 / 44 / 868 | 1.9 / 60 / 3,277 | 2.1 / 67 / 1,245 |
| light, RDMA | 4.2 / 62 / 803 | 4.2 / 69 / 133 | 4.2 / 48 / 128 |
| light, RDMA, `connect_trusting` | 4.3 / 58 / 148 | 4.4 / 65 / 145 | 4.4 / 114 / 590 |

The p50 of each cell agrees within 0.9 µs and its p90 within 1.1 µs. The p99 and p99.9 move between commits about as much as between runs of one commit, in both directions, and so do the geyser plugin's, which no commit touches. The largest moves are single runs' p99.9: the sleeping reader's on the mainnet-sized load at a5850cc, 1,163 µs against 655 to 836 µs in the 696359f runs, and the spinning reader's on the light load at 42a0f27, 2,785 µs against 77 to 139 µs, a run whose slowest update took 2.9 ms.
