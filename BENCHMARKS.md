# Journal benchmarks

Measured with `tools/journal_bench` on 2026-11-20 at commit `6fe7adf`.

## Setup

- Host: 80 logical CPUs on two sockets (Xeon Gold 6230), Ubuntu 24.04,
  gcc 13, Release build.
- Pinning: every run binds the whole benchmark process, writers, flushers,
  and memory, to NUMA node 0 (`numactl --cpunodebind=0 --membind=0`), which
  gives it 40 logical CPUs.
- Storage: md RAID0 over three Dell P4610 3.2 TB NVMe drives, xfs.
- Journal: direct IO, `O_DSYNC`, 8 MiB chunks, 1 GiB segments with
  recycling (`--trim-lag-mb 256`), 16 flushers and 32 chunks
  (`--flushers 16 --nchunks 32`). The library defaults are 4 flushers and
  8 chunks. "Choose the number of flushers" below compares them.
- 1 KiB records, 32 streams. Up to 128 threads: 15 s warm-up, 20 s
  measured. Above 128: 10 s warm-up, 15 s measured. Single runs.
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
The journal reaches 1.55M durable commits/s at 128 threads, 10 times that,
because one chunk write carries many commits. With async appends it writes
8.2 GB/s, 99% of the device's synced 1 MiB write bandwidth.

## 1 KiB records by concurrency

Durable, one record per commit:

| Threads | Commits/s | Payload MB/s | Device writes/s | p50 µs | p99 µs | p99.9 µs | CPU µs/commit |
|---|---|---|---|---|---|---|---|
| 1 | 72k | 74 | 72k | 13 | 25 | 80 | 12.4 |
| 2 | 84k | 86 | 84k | 23 | 38 | 83 | 18.7 |
| 4 | 163k | 167 | 89k | 23 | 39 | 85 | 12.6 |
| 8 | 306k | 314 | 128k | 25 | 45 | 93 | 11.5 |
| 16 | 540k | 553 | 202k | 27 | 51 | 100 | 11.9 |
| 32 | 841k | 862 | 291k | 35 | 68 | 118 | 13.1 |
| 64 | 1.18M | 1,205 | 257k | 51 | 110 | 145 | 12.5 |
| 128 | 1.55M | 1,585 | 173k | 76 | 181 | 247 | 11.0 |

Durable, ten records per commit (`--batch 10`):

| Threads | Appends/s | Commits/s | Payload MB/s | Device writes/s | p50 µs | p99 µs | p99.9 µs |
|---|---|---|---|---|---|---|---|
| 1 | 482k | 48k | 494 | 48k | 19 | 30 | 88 |
| 2 | 618k | 62k | 633 | 62k | 30 | 49 | 92 |
| 4 | 970k | 97k | 993 | 51k | 39 | 83 | 121 |
| 8 | 1.48M | 148k | 1,518 | 49k | 50 | 118 | 162 |
| 16 | 2.28M | 228k | 2,334 | 67k | 68 | 118 | 158 |
| 32 | 3.06M | 306k | 3,133 | 105k | 105 | 153 | 183 |
| 64 | 3.72M | 372k | 3,809 | 77k | 173 | 297 | 355 |
| 128 | 4.59M | 459k | 4,699 | 49k | 267 | 510 | 704 |

Async, appends never wait (`--no-sync-on-commit`). Latency is the append call:

| Threads | Appends/s | Payload MB/s | Written MB/s | p50 µs | p99.9 µs |
|---|---|---|---|---|---|
| 1 | 3.21M | 3,289 | 3,401 | 0 | 0 |
| 2 | 3.24M | 3,315 | 3,427 | 0 | 1 |
| 4 | 4.58M | 4,690 | 4,844 | 0 | 1 |
| 8 | 7.48M | 7,661 | 7,902 | 0 | 2 |
| 16 | 7.46M | 7,639 | 7,879 | 1 | 66 |
| 32 | 7.50M | 7,680 | 7,921 | 2 | 636 |
| 64 | 7.34M | 7,515 | 7,751 | 2 | 1,772 |
| 128 | 7.77M | 7,955 | 8,205 | 2 | 4,549 |

## Past 128 writers

Durable throughput peaks near 512 writers:

| Threads | Batch 1 commits/s | Written GB/s | p50 / p99.9 µs | Batch 10 appends/s | Written GB/s | p50 / p99.9 µs | Async written GB/s |
|---|---|---|---|---|---|---|---|
| 128 | 1.55M | 2.03 | 76 / 247 | 4.59M | 4.95 | 267 / 704 | 8.20 |
| 256 | 2.00M | 2.37 | 116 / 406 | 5.84M | 6.23 | 421 / 1,110 | 8.15 |
| 512 | 2.18M | 2.44 | 209 / 785 | 6.76M | 7.18 | 708 / 1,906 | 8.09 |
| 1024 | 2.17M | 2.37 | 412 / 1,555 | 6.41M | 6.79 | 1,521 / 3,381 | 7.94 |
| 2048 | 1.96M | 2.11 | 940 / 3,236 | 6.43M | 6.80 | 3,052 / 6,378 | 7.79 |

With one record per commit, the limit is the CPU cost of waiting, not the
device. Each commit sleeps on a futex and is woken. An unpinned profile at
512 writers showed about 12 µs of CPU per commit, with 69% of the writers'
CPU in the kernel, while the drives took only 63k writes/s of about 35 KB
with three in flight. Ten records per commit share one sleep and wake, so
batch 10 gets further: 7.18 GB/s at 512 writers, 86% of `fio`'s synced
bandwidth.

## Choose the number of flushers

Each flusher keeps one chunk write in flight, and a durable commit waits for
its write. More flushers keep more writes in flight, which raises durable
throughput at high concurrency. Idle flushers nap and cost little, but each
one adds some CPU per commit. Pinned, single runs:

| Flushers, chunks | Batch 1, 8 threads | Batch 1, 128 threads | Batch 10, 128 threads |
|---|---|---|---|
| 4, 8 (default) | 319k/s, 3.2 cores | 1.41M/s, 9 cores | 3.06M/s |
| 8, 16 | 303k/s, 3.3 cores | 1.60M/s, 13 cores | 3.67M/s |
| 16, 32 | 306k/s, 3.5 cores | 1.55M/s, 17 cores | 4.59M/s |
| 32, 64 | 296k/s, 3.8 cores | 1.50M/s, 21 cores | 5.20M/s |

With one record per commit, 8 and 16 flushers are within single-run noise
of each other. With ten records per commit, more flushers keep helping:
16 reach 4.59M appends/s at 128 threads and 32 reach 5.20M. These pages use
16.
