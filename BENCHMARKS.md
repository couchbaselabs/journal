# Journal benchmarks

Measured with `tools/journal_bench` on 2026-11-20 at commit `cf56f13`.

## Setup

- Host: 80 cores (Xeon Gold 6230), Ubuntu 24.04, gcc 13, Release build.
- Storage: md RAID0 over three Dell P4610 3.2 TB NVMe drives, xfs.
- Journal: direct IO, `O_DSYNC`, 8 MiB chunks x 12, 2 flushers, 1 GiB
  segments with recycling (`--trim-lag-mb 256`).
- 1 KiB records, 32 streams, 15 s warm-up, 20 s measured. Single runs.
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
The journal reaches 887k durable commits/s, 5.7 times that, because one
chunk write carries many commits. With async appends it writes 8.33 GB/s,
the same as the device's synced 1 MiB write bandwidth.

## 1 KiB records by concurrency

Durable, one record per commit:

| Threads | Commits/s | Payload MB/s | Device writes/s | p50 µs | p99 µs | p99.9 µs |
|---|---|---|---|---|---|---|
| 1 | 72k | 74 | 72k | 12 | 25 | 33 |
| 2 | 81k | 82 | 80k | 23 | 38 | 48 |
| 4 | 152k | 156 | 82k | 23 | 41 | 51 |
| 8 | 264k | 270 | 95k | 28 | 47 | 62 |
| 16 | 436k | 446 | 74k | 34 | 68 | 88 |
| 32 | 685k | 701 | 51k | 42 | 87 | 115 |
| 64 | 887k | 908 | 32k | 65 | 147 | 190 |
| 128 | 797k | 816 | 13k | 172 | 237 | 334 |

Durable, ten records per commit (`--batch 10`):

| Threads | Appends/s | Commits/s | Payload MB/s | Device writes/s | p50 µs | p99 µs | p99.9 µs |
|---|---|---|---|---|---|---|---|
| 1 | 491k | 49k | 503 | 49k | 19 | 28 | 44 |
| 2 | 634k | 63k | 650 | 63k | 30 | 48 | 63 |
| 4 | 1.01M | 101k | 1030 | 52k | 38 | 60 | 81 |
| 8 | 1.43M | 143k | 1467 | 47k | 54 | 89 | 113 |
| 16 | 2.02M | 202k | 2065 | 38k | 77 | 126 | 166 |
| 32 | 2.89M | 289k | 2959 | 27k | 107 | 181 | 236 |
| 64 | 2.10M | 210k | 2145 | 9k | 269 | 572 | 659 |
| 128 | 2.42M | 242k | 2482 | 4k | 484 | 1044 | 1154 |

Async, appends never wait (`--no-sync-on-commit`). Latency is the append call:

| Threads | Appends/s | Payload MB/s | Written MB/s | p50 µs | p99.9 µs |
|---|---|---|---|---|---|
| 1 | 3.36M | 3,436 | 3,551 | 0 | 0 |
| 2 | 1.64M | 1,676 | 1,736 | 0 | 3 |
| 4 | 3.07M | 3,140 | 3,246 | 0 | 4 |
| 8 | 4.85M | 4,970 | 5,132 | 1 | 4 |
| 16 | 7.54M | 7,723 | 7,973 | 1 | 5 |
| 32 | 7.87M | 8,058 | 8,311 | 2 | 265 |
| 64 | 7.89M | 8,077 | 8,330 | 5 | 392 |
| 128 | 7.61M | 7,791 | 8,035 | 6 | 2805 |
