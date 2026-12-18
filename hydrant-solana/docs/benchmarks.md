# Measurements

Four ways to receive a validator's account updates, on two loads, at each client count: the Yellowstone geyser plugin, hydrant gRPC, the hydrant shared ring and hydrant RDMA.

## Setup

- Code: hydrant at commit c4582e2, measured 2026-12-18. The figures it replaces, measured at 696359f on 2026-12-12, are compared in [against the measurement at 696359f](#against-the-measurement-at-696359f).
- Host: AMD Ryzen 9 9950X, 16 cores and 32 threads, Linux 6.8.0-147-generic. The server and every client run on this one machine.
- Pinning: every process of a cell runs on cores 0 to 7 and their siblings 16 to 23, which share one L3 cache. The publisher is on cpu 0, the daemon's pump on 1, its gRPC shards on 2 and 3 and its other threads on 18. The two measuring clients are on 5 and 6. The other gRPC clients run on 4 to 7 and 20 to 23, the other shared-ring readers on 4, 7, 20 and 23, the RDMA exporter on 4, and the other RDMA readers on 7 and 23, or 7 and 20 to 23 from 256 readers. The plugin's host runs on 1 to 3 and 18.
- Other work on the machine was confined to the other cores. A run that saw load on cores 16, 17 or 19, which no cell uses, or another program using the RDMA NIC during an RDMA cell, was set aside and run again.
- Latency: client receive time minus the update's creation stamp, read by two measuring clients beside the others. The tables give the first one, over the whole run.
- Runs: 3 runs per cell, 5 for the light load at 2 clients. A table gives the median of the runs. Each run starts with an empty journal, so the journal's first fill is included. The publisher creates the stream before the daemon starts and publishes its first update once every reader is attached, since a daemon joins the stream at its newest message.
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
| 2 | 8.4 / 258 / 512 | 8.3 / 158 / 1,008 | 2.3 / 164 / 623 | 3.4 / 174 / 999 | 4.4 / 541 / 1,098 |
| 16 | 18.4 / 9,044 / 16,253 | 19.7 / 2,752 / 5,964 | 2.4 / 170 / 582 | 3.7 / 180 / 614 | 6.6 / 8,913 / 15,598 |

| Clients | plugin CPU | gRPC CPU | shared ring CPU | RDMA CPU |
|---|---|---|---|---|
| 2 | 0.13 | 0.38 | 0.14 | 0.14 and 1.0 for the exporter |
| 16 | 0.83 | 0.61 | 0.17, and 1.6 for the 14 sleeping readers | 0.14 and 1.0 for the exporter |

- The RDMA row at 2 clients is two remote readers. Readers opened with `connect_trusting`, which check a frame's sum where it landed and lend the payload from the ring, measured 4.5 / 606 / 1,098.
- The spread between runs is small on this load except for gRPC, the sleeping reader's p99.9 and the plugin at 16 clients: gRPC p99 145 to 162 µs and p99.9 705 to 1,008 µs at 2 clients, p99 1,688 to 3,047 µs at 16; the sleeping reader's p99.9 729 to 1,278 µs at 2 clients; the plugin's p99 8,913 to 13,763 µs at 16.
- This load was not run at 256 or 1,000 clients: that is 16 and 63 GB/s of deliveries.

## Light load

The account updates of a local 3-node cluster driven by `bench-tps`, recorded for 60 s and replayed at their recorded times, without the three accounts of 1 MiB and more that were created during the recording: 48,561 updates, 812 a second, 1.1 KB on average, the largest 131 KB, in about 1,185 bursts of about 41. 1 GiB journal. p50 / p99 / p99.9 in µs.

| Clients | geyser plugin | hydrant gRPC | shared ring, spinning reader | shared ring, sleeping reader | hydrant RDMA |
|---|---|---|---|---|---|
| 2 | 9.9 / 44 / 97 | 7.9 / 62 / 434 | 1.6 / 24 / 106 | 1.7 / 34 / 203 | 4.2 / 49 / 130 |
| 16 | 46 / 180 / 307 | 61 / 143 / 770 | 1.7 / 27 / 176 | 1.7 / 50 / 117 | 7.2 / 352 / 414 |
| 256 | 1,442 / 15,073 / 17,302 | 1,311 / 6,292 / 7,864 | 1.6 / 44 / 2,654 | 2.2 / 81 / 2,523 | 512 / 6,226 / 7,143 |
| 1,000 | 7,602 / 85,983 / 105,855 | 5,833 / 49,807 / 61,293 | 1.6 / 40 / 90 | 4.0 / 410 / 451 | 2,392 / 37,749 / 47,186 |

| Clients | plugin CPU | gRPC CPU | shared ring CPU | RDMA CPU |
|---|---|---|---|---|
| 2 | 0.005 | 0.008 | 0.003 | 1.0 for the exporter |
| 16 | 0.011 | 0.011 | 0.003, and 0.02 for the sleeping readers | 1.0 |
| 256 | 0.20 | 0.11 | 0.005, and 0.27 for the sleeping readers | 1.0 |
| 1,000 | 0.74 | 0.38 | 0.008, and 0.95 for the sleeping readers | 1.0 |

- In every row, every client attached and received the stream: none refused, none silent, no gaps, no reader lapped.
- The p99.9 of this load is the 49th slowest of 48,561 updates and moves from run to run. At 2 clients it ranged from 96 to 1,409 µs for gRPC, from 89 to 3,637 µs for the spinning shared-ring reader, from 77 to 2,425 µs for the sleeping one and from 126 to 150 µs for RDMA; at 16 clients from 664 to 3,211 µs for gRPC; at 256 clients from 90 to 2,916 µs for the spinning reader, two runs of three above 2.6 ms. The p99 at 2 clients ranged from 42 to 72 µs for gRPC, 17 to 37 µs for the spinning shared-ring reader and 46 to 66 µs for RDMA.
- At 2 clients, `connect_trusting` readers measured 4.4 / 64 / 154.
- The RDMA exporter pins 66 MB with 2 readers, 68 MB with 256 and 75 MB with 1,000, and 66 MB on the mainnet-sized load.
- The daemon starts each update one gRPC client later than the last, so no client is always first: among 1,000 clients the medians of the clients' own p50 ran from 5.0 to 6.1 ms, and with the plugin from 6.4 to 8.5 ms.

## What causes each figure

- **Shared ring, spinning reader, flat with reader count:** a reader maps the journal and reads it in place. The daemon copies nothing per reader.
- **Shared ring, sleeping reader, slower with reader count:** the daemon wakes every sleeping reader for each burst, one after another. Among 1,000 sleeping readers the measuring reader waits 4.0 µs at the median and 260 µs at p90, and the readers' own threads use 0.95 cores.
- **gRPC and the plugin at 2 and 16 clients:** within 1.35x of each other at the median, either way. hydrant has a stage in front of its gRPC server (ring, pump, journal); the plugin has none but serialises inside the validator.
- **gRPC ahead of the plugin from 256 clients, and in the tail at 16 on the mainnet-sized load:** the plugin does its per-client work for every subscriber of an update before the next update; hydrant's shards serve clients from the journal in parallel.
- **p99 on the mainnet-sized load:** the updates of 1 MiB, about 41 a second. Each takes hundreds of microseconds to reach a client, milliseconds to reach 16, and the small updates created meanwhile wait behind it.
- **RDMA with many readers:** every reader's bytes cross the one NIC, one reader after another. A burst of about 41 updates is about 44 KB per reader, so one round is 11 MB at 256 readers and 44 MB at 1,000, and a reader waits for its turn.
- **RDMA p90 and p99 at 16 readers on the mainnet-sized load (1.5 ms and 8.9 ms):** sixteen copies of each 1 MiB update through the NIC.

## Validator cost

- Load: a local 3-node cluster driven by `bench-tps` (2,000 transactions a batch, 2 threads), 780 to 860 account updates a second, published by the observing validator itself.
- Runs: same host, 2026-12-18, a 60 s window per run, the observing validator restarted for each run and pinned to cores 3 to 5 and 19 to 21. The cluster's other validators, the faucet and `bench-tps` ran on the rest of cores 0 to 7 and 16 to 23.
- Cost: the time the validator's committing threads spend in the accounts notifier, per update.
- Validator: the branch `loocapro/hydrant-account-publisher` of the Agave fork named in the [README](../README.md), which builds hydrant at commit 54c74fbf: the same validator build as the measurement of 2026-12-12. Its publish path is the code of 696359f. At c4582e2 the lane, not the caller, stamps an update's publish time, so `published_at_ns` left the header the validator fills; these runs measure that validator with the daemon and readers of c4582e2.
- Clients: the gRPC clients run on one core, and all of them were connected during every window. The daemon joins each of the validator's lanes at its newest message and reports what came before as a gap, which ends a gRPC session, so hydrant's gRPC client connects 15 s after the load starts, 30 s before the window; the first such run, whose client connected before the load and was closed by that gap, was run again.

| | clients | validator cost per update, median (range) | runs |
|---|---|---|---|
| geyser plugin | 1 | 329 ns (322 to 347) | 3 |
| geyser plugin | 16 | 280 ns (266 to 304) | 3 |
| hydrant gRPC | 1 | 324 ns (314 to 341) | 3 |
| hydrant shared ring, spinning reader | 1 | 320 ns (316 to 324) | 3 |

On this load the four costs are within 1.2x of each other. On 2026-12-12 they were 348, 283, 326 and 312 ns, each within 20 ns of its median here. The figures published before that, from 2026-12-09 (826 ns for the plugin with one client, 216 ns for hydrant gRPC), were not reproduced.

## Limits found while measuring

- One process held 998 shared-ring readers in these runs: a reader maps the journal only up to its large area and reads large updates with `pread`.
- A default RDMA reader pins a landing ring of 64 MiB, sized for the largest account of 10 MiB at every journal budget. This machine lets a process pin 16 GB, so one process holds about 246 readers. The runs split the readers into processes of at most 200, and the 1,000-reader row pins 64 GB on the reading side, enough on this 123 GB machine that it woke the kernel's page reclaim on the measuring cores in one of four tries at 696359f, and two of five tries at c4582e2 put load on the cores no cell uses and were run again.
- A remote RDMA reader does not sleep: it holds one core.

## Against the measurement at 696359f

These tables replace ones measured at 696359f on 2026-12-12, with the same scripts, pinning, loads and plugin host, and the same h2 patch for gRPC. Between the two commits the journal's readers came to ask for the next record and payload as soon as the head moves, to copy payloads with 64-byte loads, to read the clock less often while idle, and to keep a draft in registers; the RDMA exporter came to park on the journal for readers that started from a slot; a reader came to join the stream at its newest message. p50 / p99 / p99.9 in µs, the median of the runs:

| Cell | 696359f | c4582e2 |
|---|---|---|
| mainnet-sized, 2 clients, geyser plugin | 8.2 / 260 / 541 | 8.4 / 258 / 512 |
| mainnet-sized, 2 clients, gRPC | 8.6 / 148 / 598 | 8.3 / 158 / 1,008 |
| mainnet-sized, 2 clients, shared ring, spinning | 2.2 / 170 / 623 | 2.3 / 164 / 623 |
| mainnet-sized, 2 clients, shared ring, sleeping | 3.3 / 178 / 696 | 3.4 / 174 / 999 |
| mainnet-sized, 2 clients, RDMA | 4.3 / 565 / 1,229 | 4.4 / 541 / 1,098 |
| mainnet-sized, 16 clients, shared ring, spinning | 2.4 / 192 / 737 | 2.4 / 170 / 582 |
| light, 2 clients, geyser plugin | 10.6 / 54 / 114 | 9.9 / 44 / 97 |
| light, 2 clients, gRPC | 8.7 / 97 / 1,688 | 7.9 / 62 / 434 |
| light, 2 clients, shared ring, spinning | 1.6 / 26 / 92 | 1.6 / 24 / 106 |
| light, 2 clients, shared ring, sleeping | 2.0 / 41 / 2,556 | 1.7 / 34 / 203 |
| light, 2 clients, RDMA | 4.2 / 74 / 344 | 4.2 / 49 / 130 |
| light, 16 clients, geyser plugin | 57 / 223 / 356 | 46 / 180 / 307 |
| light, 1,000 clients, shared ring, sleeping | 5.0 / 418 / 934 | 4.0 / 410 / 451 |

- The p50 of every hydrant cell up to 16 clients agrees within 0.8 µs, and the spinning shared-ring reader's within 0.1 µs at every client count: the tens of nanoseconds the journal's readers gained are below the 0.1 µs these tables resolve.
- The sleeping shared-ring reader is 0.1 to 1.0 µs faster at the median on the light load, at every client count.
- The geyser plugin, which no commit touches, moved by as much as hydrant did: 11 µs, or 20 %, at the median with 16 clients on the light load. The p99 and p99.9 move between the two measurements about as much as between runs of one, in both directions.
