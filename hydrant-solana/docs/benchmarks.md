# Measurements

Four ways to receive a validator's account updates, on two loads, at each client count: the Yellowstone geyser plugin, hydrant gRPC, the hydrant shared ring and hydrant RDMA.

## Setup

- Code: hydrant at commit 6289f25, measured 2026-12-23. The figures it replaces, measured at c4582e2 on 2026-12-18, are compared in [against the measurement at c4582e2](#against-the-measurement-at-c4582e2). The [validator cost](#validator-cost) is measured at 96bb0af, the merge that contains 6289f25, on the same day.
- Host: AMD Ryzen 9 9950X, 16 cores and 32 threads, Linux 6.8.0-147-generic. The server and every client run on this one machine.
- Pinning: every process of a cell runs on one half of the processor, 8 cores and their siblings, which share one L3 cache: the mainnet-sized load on cores 8 to 15 and their siblings 24 to 31, the light load on cores 0 to 7 and their siblings 16 to 23, in the same layout. With the cpus of the light load, which are 8 higher for the mainnet-sized one: the publisher is on cpu 0, the daemon's pump on 1, its gRPC shards on 2 and 3 and its other threads on 18. The two measuring clients are on 5 and 6. The other gRPC clients run on 4 to 7 and 20 to 23, the other shared-ring readers on 4, 7, 20 and 23, the RDMA exporter on 4, and the other RDMA readers on 7 and 23, or 7 and 20 to 23 from 256 readers. The plugin's host runs on 1 to 3 and 18. The plugin and hydrant cells of a load ran in turn in one session on the same cores.
- Other work on the machine was confined to the other cores: the two loads ran side by side, one on each half. The validator-cost cluster ran later, on the light load's half. A run that saw load on the siblings of the publisher's, the pump's or the second shard's core (cpus 16, 17 and 19, or 24, 25 and 27), which no cell uses, or another program using the RDMA NIC during an RDMA cell, was set aside and run again.
- Latency: client receive time minus the update's creation stamp, read by two measuring clients beside the others. The tables give the first one, over the whole run.
- Runs: 3 runs per cell, 5 for the light load at 2 clients. A table gives the median of the runs. Each run starts with an empty journal, so the journal's first fill is included. The publisher creates the stream before the daemon starts and publishes its first update once every reader is attached, since a daemon joins the stream at its newest message.
- Every client is subscribed to every account.
- Clients: the row's count includes the two measuring clients.
- Geyser plugin: the Yellowstone plugin in a host program, not in this repository, that feeds it the same load through its account-update call. Its clients are gRPC clients.
- hydrant gRPC: the daemon, with gRPC clients.
- hydrant shared ring: every reader beyond the two measuring ones sleeps between updates on its own thread and is woken for each burst. The two measuring readers either spin, each holding one core, or sleep like the rest: one column each. The daemon runs with its defaults, so its pump sleeps once the validator's ring has been empty for 12 µs; the pump-awake column is the spinning reader again with `--pump-spin-us 100000000`, which keeps the pump polling on its core, measured at 2 and 16 clients.
- hydrant RDMA: one exporter with a spinning serving thread, and spinning readers opened with `Remote::connect`, which check each frame's sum. Both ends are on this machine, through the internal loopback of one RDMA NIC (ConnectX-4 Lx, RoCE v2, MTU 1024), so the figures contain the NIC and both processes but no cable, no switch and no second machine.
- CPU is that of the serving side in cores: the plugin's threads in its host, hydrant's daemon, and the RDMA exporter. The sleeping readers' column is the readers' own threads.

## Mainnet-sized load

A synthetic load: 8,300 updates a second, evenly spaced, for 100 s. Their sizes are those of 93,347 updates of a mainnet capture, taken in order and round again: 7.6 KB on average, half of them 165 bytes or less, about 41 a second of 1 MiB, the largest. 63 MB/s. 2 GiB journal. p50 / p99 / p99.9 in µs.

| Clients | geyser plugin | hydrant gRPC | shared ring, spinning reader | the same, pump awake | shared ring, sleeping reader | hydrant RDMA |
|---|---|---|---|---|---|---|
| 2 | 9.0 / 315 / 647 | 9.0 / 160 / 598 | 2.0 / 182 / 655 | 0.6 / 172 / 565 | 3.3 / 201 / 1,311 | 4.1 / 549 / 1,147 |
| 16 | 19.2 / 9,830 / 17,302 | 21 / 2,916 / 6,357 | 2.2 / 197 / 631 | 0.7 / 192 / 614 | 3.5 / 197 / 672 | 6.3 / 8,913 / 15,598 |

| Clients | plugin CPU | gRPC CPU | shared ring CPU | RDMA CPU |
|---|---|---|---|---|
| 2 | 0.14 | 0.38 | 0.14, and 1.0 with the pump awake | 0.15 and 1.0 for the exporter |
| 16 | 0.86 | 0.64 | 0.19, and 1.6 for the 14 sleeping readers | 0.15 and 1.0 for the exporter |

- The RDMA row at 2 clients is two remote readers. Readers opened with `connect_trusting`, which check a frame's sum where it landed and lend the payload from the ring, measured 4.2 / 623 / 1,196.
- The updates are 120 µs apart, so with the daemon's defaults the pump is asleep when nearly every update arrives, and the spinning reader's median contains its wake. With the pump awake the validator's publish call makes no wake either: its median falls from 541 ns to 161 ns.
- This load was not run at 256 or 1,000 clients: that is 16 and 63 GB/s of deliveries.

The least and the most of the runs, in µs:

| Cell | runs | p50 | p99 | p99.9 |
|---|---|---|---|---|
| 2 clients, geyser plugin | 3 | 8.8 to 9.0 | 307 to 320 | 614 to 664 |
| 2 clients, gRPC | 3 | 8.8 to 9.1 | 158 to 227 | 520 to 1,835 |
| 2 clients, shared ring, spinning | 3 | 2.0 to 2.0 | 178 to 205 | 614 to 893 |
| 2 clients, shared ring, spinning, pump awake | 3 | 0.6 to 0.6 | 166 to 172 | 565 to 590 |
| 2 clients, shared ring, sleeping | 3 | 3.3 to 3.3 | 197 to 205 | 1,114 to 1,475 |
| 2 clients, RDMA | 3 | 4.1 to 4.2 | 549 to 565 | 1,130 to 1,180 |
| 2 clients, RDMA, `connect_trusting` | 3 | 4.2 to 4.2 | 614 to 631 | 1,163 to 1,278 |
| 16 clients, geyser plugin | 3 | 19.2 to 19.5 | 9,699 to 9,962 | 16,646 to 17,564 |
| 16 clients, gRPC | 3 | 21 to 21 | 2,884 to 2,916 | 6,292 to 6,422 |
| 16 clients, shared ring, spinning | 3 | 2.2 to 2.2 | 192 to 199 | 631 to 688 |
| 16 clients, shared ring, spinning, pump awake | 3 | 0.7 to 0.7 | 190 to 201 | 614 to 688 |
| 16 clients, shared ring, sleeping | 3 | 3.5 to 3.6 | 195 to 199 | 639 to 672 |
| 16 clients, RDMA | 3 | 6.3 to 6.5 | 8,913 to 9,699 | 15,598 to 16,777 |

## Light load

The account updates of a local 3-node cluster driven by `bench-tps`, recorded for 60 s and replayed at their recorded times, without the three accounts of 1 MiB and more that were created during the recording: 48,561 updates, 812 a second, 1.1 KB on average, the largest 131 KB, in about 1,185 bursts of about 41. 1 GiB journal. p50 / p99 / p99.9 in µs.

| Clients | geyser plugin | hydrant gRPC | shared ring, spinning reader | the same, pump awake | shared ring, sleeping reader | hydrant RDMA |
|---|---|---|---|---|---|---|
| 2 | 9.9 / 41 / 86 | 8.3 / 67 / 1,688 | 0.7 / 20 / 79 | 0.7 / 9.9 / 63 | 0.8 / 28 / 623 | 3.3 / 55 / 135 |
| 16 | 49 / 186 / 287 | 62 / 135 / 1,130 | 0.8 / 32 / 80 | 0.7 / 11.8 / 95 | 0.8 / 47 / 3,146 | 7.1 / 348 / 414 |
| 256 | 1,425 / 10,617 / 15,729 | 1,098 / 5,308 / 6,750 | 0.8 / 28 / 1,212 |  | 0.9 / 81 / 1,900 | 532 / 6,226 / 6,947 |
| 1,000 | 7,078 / 84,935 / 95,593 | 5,243 / 50,332 / 61,743 | 0.8 / 29 / 81 |  | 3.2 / 410 / 3,015 | 2,392 / 37,749 / 46,662 |

| Clients | plugin CPU | gRPC CPU | shared ring CPU | RDMA CPU |
|---|---|---|---|---|
| 2 | 0.005 | 0.008 | 0.003, and 1.0 with the pump awake | 1.0 for the exporter |
| 16 | 0.012 | 0.011 | 0.003, and 0.02 for the sleeping readers | 1.0 |
| 256 | 0.18 | 0.091 | 0.005, and 0.26 for the sleeping readers | 1.0 |
| 1,000 | 0.75 | 0.38 | 0.009, and 0.95 for the sleeping readers | 1.0 |

- In every row, every client attached and received the stream: none refused, none silent, no gaps, no reader lapped.
- The p99.9 of this load is the 49th slowest of 48,561 updates and moves from run to run, as the table of the runs below shows.
- At 2 clients, `connect_trusting` readers measured 3.3 / 60 / 143.
- The RDMA exporter pins 66 MB with 2 readers, 68 MB with 256 and 75 MB with 1,000, and 66 MB on the mainnet-sized load.
- The daemon starts each update one gRPC client later than the last, so no client is always first: among 1,000 clients the medians of the clients' own p50 ran from 5.2 to 5.4 ms, and with the plugin from 6.2 to 8.3 ms.

The least and the most of the runs, in µs:

| Cell | runs | p50 | p99 | p99.9 |
|---|---|---|---|---|
| 2 clients, geyser plugin | 5 | 9.9 to 10.1 | 38 to 56 | 79 to 215 |
| 2 clients, gRPC | 5 | 7.5 to 8.4 | 64 to 75 | 340 to 2,785 |
| 2 clients, shared ring, spinning | 5 | 0.7 to 0.8 | 17.7 to 48 | 77 to 3,080 |
| 2 clients, shared ring, spinning, pump awake | 5 | 0.7 to 0.7 | 9.7 to 10.4 | 56 to 75 |
| 2 clients, shared ring, sleeping | 5 | 0.8 to 0.8 | 18.9 to 52 | 80 to 2,130 |
| 2 clients, RDMA | 5 | 3.1 to 3.6 | 47 to 106 | 127 to 2,752 |
| 2 clients, RDMA, `connect_trusting` | 5 | 3.2 to 3.3 | 58 to 65 | 143 to 156 |
| 16 clients, geyser plugin | 3 | 49 to 52 | 184 to 192 | 244 to 307 |
| 16 clients, gRPC | 3 | 60 to 64 | 135 to 145 | 410 to 1,376 |
| 16 clients, shared ring, spinning | 3 | 0.8 to 0.8 | 14.8 to 38 | 73 to 2,163 |
| 16 clients, shared ring, spinning, pump awake | 3 | 0.7 to 0.7 | 10.4 to 16.9 | 67 to 150 |
| 16 clients, shared ring, sleeping | 3 | 0.8 to 0.8 | 31 to 52 | 219 to 3,441 |
| 16 clients, RDMA | 3 | 7.1 to 7.4 | 348 to 352 | 401 to 426 |
| 256 clients, geyser plugin | 3 | 1,344 to 1,425 | 10,486 to 12,059 | 14,680 to 20,185 |
| 256 clients, gRPC | 3 | 1,081 to 1,098 | 5,243 to 5,374 | 6,488 to 6,750 |
| 256 clients, shared ring, spinning | 3 | 0.8 to 0.8 | 14.3 to 49 | 73 to 2,097 |
| 256 clients, shared ring, sleeping | 3 | 0.9 to 0.9 | 80 to 86 | 983 to 2,752 |
| 256 clients, RDMA | 3 | 524 to 532 | 6,160 to 6,422 | 6,881 to 7,274 |
| 1,000 clients, geyser plugin | 3 | 6,750 to 7,209 | 72,352 to 87,032 | 88,080 to 102,550 |
| 1,000 clients, gRPC | 3 | 5,243 to 5,636 | 48,759 to 50,856 | 58,196 to 62,390 |
| 1,000 clients, shared ring, spinning | 3 | 0.8 to 0.8 | 27 to 43 | 78 to 100 |
| 1,000 clients, shared ring, sleeping | 3 | 3.1 to 3.6 | 373 to 434 | 1,229 to 3,211 |
| 1,000 clients, RDMA | 3 | 2,392 to 2,458 | 37,749 to 37,749 | 45,613 to 48,234 |

## What causes each figure

- **Shared ring, spinning reader, flat with reader count:** a reader maps the journal and reads it in place. The daemon copies nothing per reader.
- **Shared ring, slower on the mainnet-sized load than on the light one:** the light load comes in bursts, so the pump is awake for all but the first update of a burst; the mainnet-sized load comes one update every 120 µs, and the pump sleeps after 12 µs of an empty ring, so nearly every update waits for the validator's wake call and for the pump's thread to run again. The pump-awake column is the same reader without that wait.
- **Shared ring, sleeping reader, slower with reader count:** the daemon wakes every sleeping reader for each burst, one after another. Among 1,000 sleeping readers the measuring reader waits 3.2 µs at the median and 252 µs at p90, and the readers' own threads use 0.95 cores.
- **gRPC and the plugin at 2 and 16 clients:** within 1.28x of each other at the median, either way. hydrant has a stage in front of its gRPC server (ring, pump, journal); the plugin has none but serialises inside the validator.
- **gRPC ahead of the plugin from 256 clients, and in the tail at 16 on the mainnet-sized load:** the plugin does its per-client work for every subscriber of an update before the next update; hydrant's shards serve clients from the journal in parallel.
- **p99 on the mainnet-sized load:** the updates of 1 MiB, about 41 a second. Each takes hundreds of microseconds to reach a client, milliseconds to reach 16, and the small updates created meanwhile wait behind it.
- **RDMA with many readers:** every reader's bytes cross the one NIC, one reader after another. A burst of about 41 updates is about 44 KB per reader, so one round is 11 MB at 256 readers and 44 MB at 1,000, and a reader waits for its turn.
- **RDMA p90 and p99 at 16 readers on the mainnet-sized load (1.5 ms and 8.9 ms):** sixteen copies of each 1 MiB update through the NIC.

## Validator cost

- Load: a local 3-node cluster driven by `bench-tps` (2,000 transactions a batch, 2 threads), 784 to 860 account updates a second, published by the observing validator itself. Three of the 38 windows were below 800: 784, 784 and 795.
- Runs: same host, 2026-12-23, a 60 s window per run, the observing validator restarted for each run and pinned to cores 3 to 5 and 19 to 21. The cluster's other validators, the faucet, `bench-tps`, the daemon and the clients ran on the rest of cores 0 to 7 and 16 to 23. The other half of the processor ran other benchmarks meanwhile.
- Cost: the time the validator's committing threads spend in the accounts notifier, per update.
- Validator: the source of the branch `loocapro/hydrant-account-publisher` of the Agave fork named in the [README](../README.md), built with hydrant at commit 96bb0af and with the shaq (6124844a) and agave-event-system (5923da36) that hydrant's workspace names. The branch itself pins an older hydrant, so this build is a local one: its two hydrant crates are taken from 96bb0af, and the notifier no longer fills `published_at_ns`, which left the header at c4582e2. The daemon, the reader and the gRPC client are those of 96bb0af.
- The build before it: the figures published until now came from a validator built on 2026-12-12 with hydrant at 54c74fbf and shaq at b0191ecb, 400 commits behind. It ran here in the same session, each run next to the new build's run of the same row, the order of the two swapped every round.
- Runs per row: 3 rounds of every row with both builds. hydrant gRPC has a fourth, since the new build's first window had 784 updates a second, and the pump-awake row has six, since its first three were 285, 352 and 343 ns for the new build against 305, 293 and 294 for the old.
- Clients: the gRPC clients run on one core, and all of them were connected during every window. The daemon joins each of the validator's lanes at its newest message and reports what came before as a gap, which ends a gRPC session, so hydrant's gRPC client connects 15 s after the load starts, 30 s before the window.

| | clients | validator cost per update at 96bb0af, median (range) | runs | the build at 54c74fbf, same session | runs |
|---|---|---|---|---|---|
| geyser plugin | 1 | 346 ns (330 to 360) | 3 | 322 ns (319 to 358) | 3 |
| geyser plugin | 16 | 277 ns (269 to 316) | 3 | 301 ns (267 to 305) | 3 |
| hydrant gRPC | 1 | 340 ns (331 to 361) | 4 | 332 ns (323 to 339) | 4 |
| hydrant shared ring, spinning reader | 1 | 335 ns (322 to 337) | 3 | 311 ns (311 to 370) | 3 |
| hydrant shared ring, spinning reader, pump awake (`--pump-spin-us 100000000`) | 1 | 292 ns (285 to 352) | 6 | 298 ns (280 to 311) | 6 |

On this load the four costs with the daemon's defaults are within 1.3x of each other. The two builds are not told apart: in every row their ranges overlap, the medians differ by 6 to 24 ns, in both directions, and the plugin's rows, where the two builds run the same plugin and no hydrant code, differ by 24 ns too. Earlier on 2026-12-23 the build at 54c74fbf, on the other half of the processor with the daemon of 6289f25, gave 358, 282, 356, 346 and 331 ns for the five rows, and on 2026-12-18 329, 280, 324 and 320 ns for the first four: each within 36 ns of that build's median here. The figures published before 2026-12-12, from 2026-12-09 (826 ns for the plugin with one client, 216 ns for hydrant gRPC), were not reproduced.

## Limits found while measuring

- One process held 998 shared-ring readers in these runs: a reader maps the journal only up to its large area and reads large updates with `pread`.
- A default RDMA reader pins a landing ring of 64 MiB, sized for the largest account of 10 MiB at every journal budget. This machine lets a process pin 16 GB, so one process holds about 246 readers. The runs split the readers into processes of at most 200, and the 1,000-reader row pins 64 GB on the reading side, enough on this 123 GB machine that it woke the kernel's page reclaim on the measuring cores in one of four tries at 696359f, two of five tries at c4582e2 put load on the cores no cell uses and were run again, and so was one of four at 6289f25. Two more cells were run again at 6289f25 because one of their gRPC clients did not connect: the plugin's at 256 clients and hydrant's at 1,000, one try each.
- A remote RDMA reader does not sleep: it holds one core.

## Against the measurement at c4582e2

These tables replace ones measured at c4582e2 on 2026-12-18, with the same scripts, loads, plugin host and layout of cores, and the same h2 patch for gRPC; the mainnet-sized load then ran on cores 0 to 7 and their siblings, where the light load still runs. Between the two commits the daemon's pump came to publish the journal's head with every record while it keeps up with the validator, instead of every 16 records or at the end of its sweep; to read the clock and the lanes' counters on a few of its idle polls instead of every one; to prove that no lane holds an earlier update with one more look at the ring instead of a scan of the lanes; and to encode an account update's prefix and suffix without prost. p50 / p99 / p99.9 in µs, the median of the runs:

| Cell | c4582e2 | 6289f25 |
|---|---|---|
| mainnet-sized, 2 clients, geyser plugin | 8.4 / 258 / 512 | 9.0 / 315 / 647 |
| mainnet-sized, 2 clients, gRPC | 8.3 / 158 / 1,008 | 9.0 / 160 / 598 |
| mainnet-sized, 2 clients, shared ring, spinning | 2.3 / 164 / 623 | 2.0 / 182 / 655 |
| mainnet-sized, 2 clients, shared ring, sleeping | 3.4 / 174 / 999 | 3.3 / 201 / 1,311 |
| mainnet-sized, 2 clients, RDMA | 4.4 / 541 / 1,098 | 4.1 / 549 / 1,147 |
| mainnet-sized, 16 clients, geyser plugin | 18.4 / 9,044 / 16,253 | 19.2 / 9,830 / 17,302 |
| mainnet-sized, 16 clients, gRPC | 19.7 / 2,752 / 5,964 | 21 / 2,916 / 6,357 |
| mainnet-sized, 16 clients, shared ring, spinning | 2.4 / 170 / 582 | 2.2 / 197 / 631 |
| mainnet-sized, 16 clients, shared ring, sleeping | 3.7 / 180 / 614 | 3.5 / 197 / 672 |
| mainnet-sized, 16 clients, RDMA | 6.6 / 8,913 / 15,598 | 6.3 / 8,913 / 15,598 |
| light, 2 clients, geyser plugin | 9.9 / 44 / 97 | 9.9 / 41 / 86 |
| light, 2 clients, gRPC | 7.9 / 62 / 434 | 8.3 / 67 / 1,688 |
| light, 2 clients, shared ring, spinning | 1.6 / 24 / 106 | 0.7 / 20 / 79 |
| light, 2 clients, shared ring, sleeping | 1.7 / 34 / 203 | 0.8 / 28 / 623 |
| light, 2 clients, RDMA | 4.2 / 49 / 130 | 3.3 / 55 / 135 |
| light, 16 clients, geyser plugin | 46 / 180 / 307 | 49 / 186 / 287 |
| light, 16 clients, gRPC | 61 / 143 / 770 | 62 / 135 / 1,130 |
| light, 16 clients, shared ring, spinning | 1.7 / 27 / 176 | 0.8 / 32 / 80 |
| light, 16 clients, shared ring, sleeping | 1.7 / 50 / 117 | 0.8 / 47 / 3,146 |
| light, 16 clients, RDMA | 7.2 / 352 / 414 | 7.1 / 348 / 414 |
| light, 256 clients, geyser plugin | 1,442 / 15,073 / 17,302 | 1,425 / 10,617 / 15,729 |
| light, 256 clients, gRPC | 1,311 / 6,292 / 7,864 | 1,098 / 5,308 / 6,750 |
| light, 256 clients, shared ring, spinning | 1.6 / 44 / 2,654 | 0.8 / 28 / 1,212 |
| light, 256 clients, shared ring, sleeping | 2.2 / 81 / 2,523 | 0.9 / 81 / 1,900 |
| light, 256 clients, RDMA | 512 / 6,226 / 7,143 | 532 / 6,226 / 6,947 |
| light, 1,000 clients, geyser plugin | 7,602 / 85,983 / 105,855 | 7,078 / 84,935 / 95,593 |
| light, 1,000 clients, gRPC | 5,833 / 49,807 / 61,293 | 5,243 / 50,332 / 61,743 |
| light, 1,000 clients, shared ring, spinning | 1.6 / 40 / 90 | 0.8 / 29 / 81 |
| light, 1,000 clients, shared ring, sleeping | 4.0 / 410 / 451 | 3.2 / 410 / 3,015 |
| light, 1,000 clients, RDMA | 2,392 / 37,749 / 47,186 | 2,392 / 37,749 / 46,662 |

- The spinning shared-ring reader's median went from 2.3 to 2.0 µs at 2 clients and 2.4 to 2.2 µs at 16 on the mainnet-sized load, and from 1.6 to 0.7, 1.7 to 0.8, 1.6 to 0.8 and 1.6 to 0.8 µs at 2, 16, 256 and 1,000 clients on the light load.
- The sleeping reader's went from 3.4 to 3.3 and 3.7 to 3.5 µs on the mainnet-sized load, and from 1.7 to 0.8, 1.7 to 0.8, 2.2 to 0.9 and 4.0 to 3.2 µs on the light load.
- gRPC's went from 8.3 to 9.0 and 19.7 to 21 µs on the mainnet-sized load and from 7.9 to 8.3 and 61 to 62 µs at 2 and 16 clients on the light load; RDMA's from 4.4 to 4.1 and 6.6 to 6.3 µs, and from 4.2 to 3.3 and 7.2 to 7.1 µs.
- The geyser plugin, which no commit touches, moved by up to 7 % at the median between the two measurements: that is how far a figure moves with nothing changed. On the mainnet-sized load, which moved to the other half of the processor, its median rose from 8.4 to 9.0 µs at 2 clients and from 18.4 to 19.2 µs at 16, as gRPC's did, and its p99 from 258 to 315 µs at 2 clients, where the spinning shared-ring reader's rose from 164 to 182 µs. The p99 and p99.9 move between the two measurements about as much as between runs of one, in both directions.
