# Measurements

## Setup

- Host: AMD Ryzen 9 9950X, Linux kernel 6.8, server and clients on the same machine, one server per row.
- Load: a mainnet-shaped account stream, about 10,400 updates/s and 59 MB/s, of which about 24 updates/s are about 1.6 MB.
- Latency: client receive time minus the update's creation stamp, read by one probe client beside the others.
- Runs: mean of 2 runs of 210 s (1 run for the shared ring with 16 readers), each starting with an empty 10 GiB journal, so the journal's first fill is included.
- Dates: 2026-12-08, hydrant rows remeasured 2026-12-09.
- Geyser plugin: the Yellowstone plugin in a host program, not in this repository, that feeds it the same load through its account-update call.

## Results

| | clients | p50 | p99 | p99.9 | CPU of the serving side |
|---|---|---|---|---|---|
| geyser plugin | 1 | 17.2 µs | 320 µs | 818 µs | 0.09 cores |
| hydrant gRPC | 1 | 19.4 µs | 203 µs | 703 µs | 0.12 cores |
| hydrant shared ring, spinning reader | 1 | 8.1 µs | 121 µs | 548 µs | 0.05 cores, and the reader holds one core |
| hydrant shared ring, sleeping reader | 1 | 10.4 µs | 182 µs | 1,484 µs | 0.05 cores |
| geyser plugin | 16 | 41.6 µs | 6,125 µs | 11,508 µs | 1.36 cores |
| hydrant gRPC | 16 | 27.6 µs | 2,036 µs | 3,157 µs | 0.74 cores |
| hydrant shared ring, spinning readers | 16 | 12.6 µs | 322 µs | 875 µs | 0.05 cores, and each reader holds one hardware thread |
| hydrant shared ring, sleeping readers | 16 | 18.2 µs | 327 µs | 898 µs | 0.06 cores |

- At 1 client the plugin has the lower median, by 2.2 µs.
- hydrant gRPC has the lower p99 and p99.9 at 1 client and is ahead on every column at 16.
- The plugin's account-update call took 1,040 ns on average in the publishing thread (median 360 ns).

A first measurement was wrong: a test-harness helper ran once a second on any CPU and held sleeping threads' CPUs for one scheduler slice, adding about 2.4 ms to hydrant's p99.9 at one client (2,343 µs for gRPC, 2,487 µs for a sleeping reader). The plugin's harness never had that helper, and the rows above confine the helpers to CPUs no measured thread uses.

## A reader on another machine: RDMA

- One session on 2026-12-10, one run of 330 s per row, the same probes as above. The load is the same generator at about 9,300 updates/s, with about 25 updates/s near 1 MB.
- Measured through the internal loopback of one RDMA NIC (ConnectX-4 Lx, RoCE v2): both ends are on the same machine, so the figures contain the NIC and both processes but no cable, no switch and no second machine.
- One reader. Each reader gets its own exporter thread and about 21 MB of pinned memory on the exporter's machine. Readers on one machine share its NIC: with two readers there the p99 was 278 to 326 µs, and with eighteen the median was 57 µs and the p99 4.1 ms.

| | p50 | p99 | p99.9 | CPU of the serving side |
|---|---|---|---|---|
| geyser plugin, 2 gRPC clients | 17.6 µs | 345 µs | 839 µs | |
| hydrant gRPC, 2 clients | 19.5 µs | 189 µs | 797 µs | 0.12 cores |
| hydrant shared ring, spinning reader | 6.9 µs | 116 µs | 557 µs | 0.04 cores, and the reader holds one core |
| hydrant RDMA, spinning exporter | 11.9 µs | 206 µs | 700 µs | 0.04 cores, one exporter core, and the reader holds one core |
| hydrant RDMA, sleeping exporter (another session) | 13.9 µs | 220 µs | 700 µs | 0.04 cores and 0.06 for the exporter, and the reader holds one core |

- After the journal's first fill the RDMA reader's p50 is 10.5 µs and its p99 83 to 98 µs, against 6.2 µs and 26 to 33 µs for the shared ring.
- A 1 MB update takes about 270 µs to cross the NIC, and the updates behind it wait: that sets the RDMA p99.
- With a publish timer on the synthetic load (60 s per run), one publish takes 221 ns at the median with an RDMA exporter attached, spinning or sleeping, the same as with a shared-ring reader, and 230 ns with no consumer.

## Scaling with clients

- Load: a local 3-node validator cluster driven by `bench-tps`, about 800 account updates/s, every client subscribed to all accounts. A mainnet-rate stream to 1,000 clients is more than one machine can move, so the heavier load above stops at 16.
- Same validator build and the same 10 CPUs for hydrant's daemon and for the plugin's workers; the two alternate, 60 s per run, 10 runs at 1 and 1,000 clients and 3 at 16 and 256; medians.
- Measured on an earlier hydrant build (`054c09d`, before the crates were split).

| clients | hydrant gRPC p50 / p99 | geyser plugin p50 / p99 | hydrant serving CPU | plugin serving CPU | validator CPU, hydrant / plugin |
|---|---|---|---|---|---|
| 1 | 12.9 / 46.3 µs | 14.9 / 58.2 µs | 0.03 cores | 0.02 cores | 0.07 / 0.09 cores |
| 16 | 21.3 / 82.7 µs | 37.0 / 190 µs | 0.03 cores | 0.05 cores | 0.07 / 0.12 cores |
| 256 | 339 / 1,448 µs | 1,768 / 32,228 µs | 0.18 cores | 0.56 cores | 0.07 / 0.64 cores |
| 1,000 | 1,888 / 21,205 µs | 7,421 / 183,851 µs | 0.74 cores | 2.18 cores | 0.07 / 2.26 cores |

- The plugin serves from inside the validator, so its serving CPU is part of the validator's; hydrant's is a separate process.
- Memory per client: about 81 KB in hydrant's daemon, against 408 KB in the validator for the plugin.
- RDMA was not run on this load. The READMEs give estimates for small updates and readers on separate machines:
  - Basis: a probe on the NIC in which one thread writes the same 328-byte frame to N queue pairs, one write each, and a spinning reader times when it becomes visible. With 16 readers the first, middle and last see it after 1.5, 2.9 and 3.9 µs; with 64, after 5.9, 9.4 and 12.1 µs; with 256, after 5.9, 22.7 and 42.9 µs. That is 0.16 µs per reader. Posting costs the thread 150 ns per reader.
  - A reader's median is taken as the shared ring's median on this load (2.2 µs) plus the middle reader's delay, and its p99 as the shared ring's p99 (14.2 µs) plus the last reader's delay: 5 / 18 µs at 16 readers and 25 / 57 µs at 256. The 1,000 row extends the 0.16 µs per reader: 0.09 / 0.18 ms.
  - Larger updates are bounded by the link, not the thread: with 6 KB frames and 256 readers on this NIC's loopback the middle and last readers wait 105 and 221 µs.
  - The exporter on `main` does not work this way yet: it uses a thread and a copy of every update per reader. The one that does is being built.

## What causes each figure

- **hydrant gRPC median, 2.2 µs above the plugin at 1 client:** a stage in front of the gRPC server (ring, pump, journal), and a pump that sleeps between bursts, about 1,900 times a second against about 2,080 bursts a second. A never-sleeping pump gives 18.6 µs (2 runs of 210 s, 18.5 and 18.7) and uses a whole core, so the wake-up is 0.8 µs and the rest of the stage, not broken down further, is 1.4 µs.
- **The stage in front of gRPC:** ring, pump and journal take 6 µs at the median for a spinning shared-ring reader.
- **gRPC p99 at 16 clients:** the 1.6 MB updates, each taking 2.3 ms to reach a client while small updates created meanwhile wait behind it. In a 60 s run, large updates and the ones behind them were 5,139 of the 5,163 slowest (4,415 of 5,163 at 1 client).
- **Plugin p99 at 16 clients:** the same cause, with a large update taking 4.7 ms to reach a client. In a 60 s run, large updates and the ones behind them were 5,161 of its 5,173 slowest.
- **The remaining tails at 1 client:** the host, which other programs also use. A run-queue sampler saw the pump, a shard, the probe or a sleeping reader wait 2.4 to 3.6 ms on its own CPU about 30 times a minute, while an ssh login or a metrics exporter ran there.
- **Spinning reader p99.9 (548 µs) below a sleeping reader's (1,484 µs):** a spinning reader keeps its CPU busy, so the scheduler does not put other work on it.
- **Shared ring at 16 readers:** the host has 8 free physical cores, so 16 readers share them two per core. With 8 readers, one per core, the p50 is 10.2 µs spinning and 13.5 µs sleeping.
- **Medians after the journal's first fill:** a spinning reader's p50 is 6.1 µs alone, 6.3 µs among 8 and 6.9 µs among 16. A sleeping reader's is 8.4 µs alone and 12.0 µs among 8, because the pump wakes four sleepers and a helper thread wakes the rest.
- **hydrant gRPC after the first fill:** 19.1 µs at 1 client and 26.9 µs at 16.
- **Pump CPU after the first fill:** 0.046 cores with both outputs on, 0.044 with gRPC only and 0.041 with the shared ring only. An attached sleeping reader brings it to 0.048.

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

## What the shared ring does not win

- Every batch wakes every follower process.
- 16 follower processes sharing 6 cores with the cluster: median 107 µs over all 16 clients, against 85 µs for hydrant gRPC and 76 µs for the plugin, whose test clients multiplex many connections on few threads.
- 256 sleeping follower processes on small updates, with the same total cores as the gRPC arm: higher median (425 to 436 µs against 346 µs), lower p99 (832 µs against 981 µs).
- In that test the followers used 0.0035 cores per client against 0.0024, and the shared-ring daemon used 0.04 cores against 0.53.
- The shared ring is for readers that each have a core, and gRPC is for hundreds of clients on few cores.
