# Journal benchmarks

Measured with `tools/journal_bench` on 2026-11-21 at commit `dc52285`.

## Setup

- Host: 80 logical CPUs on two sockets (Xeon Gold 6230), Ubuntu 24.04,
  gcc 13, Release build.
- Pinning: every run binds the whole benchmark process, writers, flushers,
  and memory, to NUMA node 1 (`numactl --cpunodebind=1 --membind=1`), the
  socket the NVMe drives are attached to. That gives it 40 logical CPUs.
- Storage: md RAID0 over three Dell P4610 3.2 TB NVMe drives, xfs.
- Journal: direct IO, `O_DSYNC`, 8 MiB chunks, 1 GiB segments with
  recycling (`--trim-lag-mb 256`), 16 flushers and 32 chunks
  (`--flushers 16 --nchunks 32`). The library defaults are 4 flushers and
  8 chunks. "Choose the number of flushers" below compares them.
- 1 KiB records, 32 streams. Up to 128 threads: 15 s warm-up, 20 s
  measured. Above 128: 10 s warm-up, 15 s measured. Single runs; repeats
  vary by about 5%, more for async at the device limit.
- Durable: each commit appends its records, then waits for durability
  (`WaitDurable`). Async: appends never wait.
- Device writes/s counts the journal's `O_DSYNC` chunk writes.

## Device limits

`fio` on the same xfs file system, direct IO, 16 GiB files, 30 s each.

| Workload | fio options | Result |
|---|---|---|
| 4 KiB writes, each synced | `--rw=write --bs=4k --ioengine=psync --sync=1 --numjobs=64` | 155k writes/s, p50 395 µs |
| 4 KiB random writes, not synced | `--rw=randwrite --bs=4k --ioengine=libaio --iodepth=32 --numjobs=16` | 387k writes/s |
| 1 MiB writes, each synced | `--rw=write --bs=1m --ioengine=psync --sync=1 --numjobs=16` | 8.31 GB/s |
| 1 MiB writes, not synced | `--rw=write --bs=1m --ioengine=libaio --iodepth=8 --numjobs=8` | 8.73 GB/s |

A log that synced every commit separately would stop near 155k commits/s.
The journal reaches 1.59M durable commits/s at 128 threads, 10 times that,
because one chunk write carries many commits. With async appends it writes
up to 8.47 GB/s: more than `fio`'s synced 1 MiB writes, and 97% of its
unsynced ones.

## 1 KiB records by concurrency

Durable, one record per commit:

| Threads | Commits/s | Payload MB/s | Device writes/s | p50 µs | p99 µs | p99.9 µs | CPU µs/commit |
|---|---|---|---|---|---|---|---|
| 1 | 71k | 73 | 71k | 13 | 33 | 43 | 12.5 |
| 2 | 84k | 87 | 84k | 23 | 37 | 48 | 19.2 |
| 4 | 166k | 170 | 92k | 23 | 38 | 50 | 13.0 |
| 8 | 311k | 318 | 138k | 24 | 43 | 56 | 12.1 |
| 16 | 544k | 557 | 207k | 27 | 49 | 81 | 12.1 |
| 32 | 831k | 851 | 281k | 36 | 64 | 112 | 13.4 |
| 64 | 1.16M | 1,192 | 252k | 52 | 94 | 117 | 13.0 |
| 128 | 1.59M | 1,629 | 178k | 75 | 159 | 200 | 11.2 |

Durable, ten records per commit (`--batch 10`):

| Threads | Appends/s | Commits/s | Payload MB/s | Device writes/s | p50 µs | p99 µs | p99.9 µs |
|---|---|---|---|---|---|---|---|
| 1 | 494k | 49k | 506 | 49k | 19 | 30 | 49 |
| 2 | 609k | 61k | 623 | 61k | 31 | 57 | 105 |
| 4 | 969k | 97k | 993 | 52k | 39 | 66 | 100 |
| 8 | 1.52M | 152k | 1,561 | 50k | 50 | 93 | 142 |
| 16 | 2.32M | 232k | 2,379 | 65k | 67 | 100 | 138 |
| 32 | 3.12M | 312k | 3,192 | 107k | 104 | 144 | 171 |
| 64 | 3.70M | 370k | 3,785 | 76k | 174 | 300 | 358 |
| 128 | 4.55M | 455k | 4,663 | 49k | 269 | 514 | 701 |

Async, appends never wait (`--no-sync-on-commit`). Latency is the append call:

| Threads | Appends/s | Payload MB/s | Written MB/s | p50 µs | p99.9 µs | CPU µs/append | Cores |
|---|---|---|---|---|---|---|---|
| 1 | 3.03M | 3,105 | 3,211 | 0 | 0 | 0.5 | 1.5 |
| 2 | 3.53M | 3,611 | 3,733 | 0 | 1 | 0.7 | 2.5 |
| 4 | 5.28M | 5,405 | 5,581 | 0 | 1 | 0.9 | 4.6 |
| 8 | 8.01M | 8,203 | 8,458 | 0 | 3 | 1.0 | 8.1 |
| 16 | 8.02M | 8,210 | 8,467 | 1 | 9 | 1.5 | 12.1 |
| 32 | 7.60M | 7,783 | 8,028 | 2 | 640 | 2.7 | 20.3 |
| 64 | 7.64M | 7,828 | 8,074 | 2 | 962 | 3.1 | 24.0 |
| 128 | 7.57M | 7,749 | 7,993 | 2 | 3,384 | 3.2 | 24.2 |

## Past 128 writers

Durable throughput peaks near 512 writers:

| Threads | Batch 1 commits/s | Written GB/s | p50 / p99.9 µs | Batch 10 appends/s | Written GB/s | p50 / p99.9 µs | Async written GB/s |
|---|---|---|---|---|---|---|---|
| 128 | 1.59M | 2.08 | 75 / 200 | 4.55M | 4.91 | 269 / 701 | 7.99 |
| 256 | 1.91M | 2.26 | 121 / 432 | 5.76M | 6.14 | 431 / 1,103 | 7.65 |
| 512 | 2.19M | 2.45 | 208 / 790 | 6.78M | 7.20 | 703 / 1,957 | 7.76 |
| 1024 | 2.15M | 2.34 | 417 / 1,609 | 6.38M | 6.76 | 1,525 / 3,436 | 8.06 |
| 2048 | 1.95M | 2.09 | 948 / 3,358 | 6.31M | 6.67 | 3,132 / 6,530 | 7.60 |

With one record per commit, the limit is the CPU cost of waiting, not the
device. Each commit sleeps on a futex and is woken. An unpinned profile at
512 writers showed about 12 µs of CPU per commit, with 69% of the writers'
CPU in the kernel, while the drives took only 63k writes/s of about 35 KB
with three in flight. Ten records per commit share one sleep and wake, so
batch 10 gets further: 7.20 GB/s at 512 writers, 87% of `fio`'s synced
bandwidth.

## Commits without blocking a thread (async notify)

With async notify, `Append(payload, end, onDurable)` runs a callback once
the record is durable, so a thread keeps many commits in flight
(`--async-notify N`: each
thread keeps N commits in flight and sleeps until half have landed when it
reaches N). One record per commit, 64 in flight per thread, against
blocking `WaitDurable` from one thread per commit. Same build (`bc1c167`,
the platform's jemalloc), 20 s runs:

| Threads | Async notify commits/s | p50 µs | p99.9 µs | Cores | Blocking commits/s | p50 µs | p99.9 µs | Cores |
|---|---|---|---|---|---|---|---|---|
| 1 | 968k | 32 | 135 | 7.1 | 73k | 12 | 39 | 0.9 |
| 2 | 1.59M | 47 | 193 | 7.6 | 85k | 23 | 47 | 1.6 |
| 4 | 2.30M | 75 | 241 | 6.8 | 163k | 23 | 56 | 2.1 |
| 8 | 2.75M | 138 | 439 | 6.2 | 305k | 25 | 63 | 3.7 |
| 16 | 2.85M | 279 | 894 | 5.4 | 547k | 27 | 66 | 6.6 |
| 32 | 3.13M | 559 | 1,329 | 5.7 | 838k | 36 | 82 | 11.2 |
| 64 | 3.90M | 873 | 2,038 | 7.7 | 1.19M | 51 | 111 | 15.0 |
| 128 | 3.99M | 1,763 | 3,640 | 8.7 | 1.59M | 75 | 222 | 17.7 |
| 256 | 4.28M | 3,310 | 6,643 | 10.2 | 1.88M | 122 | 446 | 18.8 |
| 512 | | | | | 2.16M | 211 | 790 | 18.0 |

Four async-notify threads pass the blocking peak, which takes 512 threads,
at about a third of its p50 and CPU. CPU stays at 5-10 cores up to 256
threads; blocking pays a futex sleep and wake per commit. At equal
throughput async notify has the lower latency; past about 2.8M commits/s more
in flight mostly adds latency. `Journal::NotifyDurable` registered after
each commit instead reaches 0.62M commits/s: it never opens the batch
window, so each commit waits out `MinFlushInterval`, and every registration
takes one shared mutex.

More commits in flight trade latency for throughput, one record per commit:

| Threads × in flight | Commits/s | Written GB/s | p50 ms | p99.9 ms | Cores |
|---|---|---|---|---|---|
| 128 × 256 | 5.23M | 5.53 | 4.7 | 11.3 | 15.5 |
| 256 × 256 | 6.01M | 6.34 | 7.6 | 23.0 | 24.3 |
| 512 × 256 | 6.39M | 6.75 | 13.8 | 50.7 | 29.3 |
| 1024 × 256 | 6.48M | 6.84 | 28.1 | 69.6 | 30.8 |

One record per commit stops near 6.5M commits/s on CPU, not the drives:
every record carries its own callback, allocation and list push. Ten
records per commit with the callback on the last (`--batch 10`) carry one
callback per ten records and reach the drives' bandwidth:

| Threads × in flight | Records/s | Written GB/s | p50 µs | p99.9 µs | Cores |
|---|---|---|---|---|---|
| 1 × 64 | 2.75M | 3.26 | 74 | 302 | 4.3 |
| 4 × 64 | 3.94M | 4.26 | 509 | 764 | 4.1 |
| 16 × 64 | 6.00M | 6.38 | 1,319 | 2,483 | 6.3 |
| 64 × 64 | 7.34M | 7.75 | 4,594 | 9,237 | 12.7 |
| 128 × 64 | 7.57M | 8.00 | 9,397 | 15,019 | 13.0 |
| 256 × 64 | 7.57M | 7.99 | 18,537 | 37,263 | 13.6 |

8.00 GB/s is 96% of `fio`'s synced 1 MiB writes.

Async-notify commits write more bytes than they carry: 1.80 GB/s for 0.99 GB/s
of records at 1 thread, 3.36 GB/s for 3.20 GB/s at 32. Each callback opens
its chunk's batch window, so chunks are written small, and every write is
padded to a 4 KiB block.

## Choose the number of flushers

Each flusher keeps one chunk write in flight, and a durable commit waits for
its write. More flushers keep more writes in flight, which raises durable
throughput at high concurrency. Idle flushers nap and cost little, but each
one adds some CPU per commit. Pinned, single runs:

| Flushers, chunks | Batch 1, 8 threads | Batch 1, 128 threads | Batch 10, 128 threads |
|---|---|---|---|
| 4, 8 (default) | 319k/s, 3.1 cores | 1.45M/s, 10 cores | 3.06M/s |
| 8, 16 | 319k/s, 3.6 cores | 1.61M/s, 13 cores | 3.68M/s |
| 16, 32 | 311k/s, 3.8 cores | 1.59M/s, 18 cores | 4.55M/s |
| 32, 64 | 301k/s, 3.9 cores | 1.50M/s, 21 cores | 5.28M/s |

With one record per commit, 8 and 16 flushers are within single-run noise
of each other. With ten records per commit, more flushers keep helping:
16 reach 4.55M appends/s at 128 threads and 32 reach 5.28M. These pages use
16.
