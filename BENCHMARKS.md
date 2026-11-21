# Journal benchmarks

Measured with `tools/journal_bench` on 2026-11-20 at commit `6fe7adf`.

## Setup

- Host: 80 cores (Xeon Gold 6230), Ubuntu 24.04, gcc 13, Release build.
- Storage: md RAID0 over three Dell P4610 3.2 TB NVMe drives, xfs.
- Journal: direct IO, `O_DSYNC`, 8 MiB chunks, 1 GiB segments with
  recycling (`--trim-lag-mb 256`), 16 flushers and 32 chunks
  (`--flushers 16 --nchunks 32`). The library defaults are 4 flushers and
  8 chunks. "Choose the number of flushers" below compares them.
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
The journal reaches 1.74M durable commits/s, 11 times that, because one
chunk write carries many commits. With async appends it writes 7.9 GB/s,
95% of the device's synced 1 MiB write bandwidth.

## 1 KiB records by concurrency

Durable, one record per commit:

| Threads | Commits/s | Payload MB/s | Device writes/s | p50 µs | p99 µs | p99.9 µs | CPU µs/commit |
|---|---|---|---|---|---|---|---|
| 1 | 73k | 74 | 73k | 12 | 25 | 65 | 13.9 |
| 2 | 73k | 75 | 72k | 25 | 65 | 90 | 22.7 |
| 4 | 142k | 145 | 79k | 27 | 44 | 88 | 16.5 |
| 8 | 267k | 274 | 103k | 28 | 48 | 93 | 14.3 |
| 16 | 480k | 492 | 144k | 31 | 63 | 110 | 13.4 |
| 32 | 798k | 818 | 176k | 37 | 80 | 121 | 13.2 |
| 64 | 1.25M | 1,279 | 196k | 48 | 110 | 143 | 13.3 |
| 128 | 1.74M | 1,786 | 178k | 67 | 169 | 236 | 13.1 |

Durable, ten records per commit (`--batch 10`):

| Threads | Appends/s | Commits/s | Payload MB/s | Device writes/s | p50 µs | p99 µs | p99.9 µs |
|---|---|---|---|---|---|---|---|
| 1 | 486k | 49k | 497 | 49k | 19 | 32 | 92 |
| 2 | 582k | 58k | 596 | 58k | 32 | 73 | 101 |
| 4 | 974k | 97k | 998 | 52k | 39 | 70 | 112 |
| 8 | 1.47M | 147k | 1,503 | 54k | 52 | 107 | 152 |
| 16 | 2.18M | 218k | 2,230 | 72k | 70 | 134 | 177 |
| 32 | 2.90M | 290k | 2,971 | 91k | 109 | 177 | 227 |
| 64 | 3.58M | 358k | 3,662 | 76k | 180 | 292 | 365 |
| 128 | 4.42M | 442k | 4,529 | 49k | 275 | 547 | 706 |

Async, appends never wait (`--no-sync-on-commit`). Latency is the append call:

| Threads | Appends/s | Payload MB/s | Written MB/s | p50 µs | p99.9 µs |
|---|---|---|---|---|---|
| 1 | 3.15M | 3,222 | 3,332 | 0 | 1 |
| 2 | 3.23M | 3,312 | 3,424 | 0 | 1 |
| 4 | 3.02M | 3,092 | 3,197 | 1 | 4 |
| 8 | 4.72M | 4,834 | 4,994 | 1 | 5 |
| 16 | 6.75M | 6,911 | 7,148 | 1 | 7 |
| 32 | 7.47M | 7,645 | 7,884 | 2 | 14 |
| 64 | 7.28M | 7,453 | 7,686 | 5 | 851 |
| 128 | 7.43M | 7,604 | 7,840 | 6 | 3052 |

## Past 128 writers

Durable throughput peaks near 512 writers, below the device's bandwidth.
16 flushers, 32 chunks, 15 s measured, single runs:

| Threads | Batch 1 commits/s | Written GB/s | p50 / p99.9 µs | Batch 10 appends/s | Written GB/s | p50 / p99.9 µs |
|---|---|---|---|---|---|---|
| 128 | 1.76M | 2.27 | 67 / 221 | 4.33M | 4.67 | 281 / 728 |
| 256 | 2.08M | 2.45 | 108 / 434 | 5.44M | 5.80 | 448 / 1,243 |
| 512 | 2.23M | 2.49 | 200 / 872 | 5.99M | 6.36 | 790 / 2,304 |
| 1024 | 2.14M | 2.33 | 406 / 1,756 | 5.55M | 5.88 | 1,745 / 4,287 |
| 2048 | 1.90M | 2.04 | 945 / 3,631 | 5.61M | 5.94 | 3,553 / 8,027 |

Async appends, which never sleep, peak at 32 writers and fall once runnable
writers outnumber the 80 cores: 7.53 GB/s at 256 threads, 6.95 at 512,
6.00 at 1024, and 6.51 at 2048.

With one record per commit, the limit is the CPU cost of waiting, not the
device. Each commit sleeps on a futex and is woken, about 12 µs of CPU. At
512 writers the writers spend 69% of their CPU in the kernel, while the
drives take only 63k writes/s of about 35 KB with three in flight. Ten
records per commit share one sleep and wake, so batch 10 gets further.
With 32 flushers and 64 chunks, batch 10 reaches 6.52M appends/s, or
6.95 GB/s, at 512 writers: 84% of `fio`'s synced bandwidth.

## Choose the number of flushers

Each flusher keeps one chunk write in flight, and a durable commit waits for
its write. More flushers keep more writes in flight, which raises durable
throughput at high concurrency. Idle flushers nap and cost little, but each
one adds some CPU per commit. 1 KiB records, single runs at commit
`6fe7adf`:

| Flushers, chunks | Batch 1, 8 threads | Batch 1, 128 threads | Batch 10, 128 threads |
|---|---|---|---|
| 4, 8 (default) | 281k/s, 3.6 cores | 1.31M/s, 12 cores | 2.69M/s |
| 8, 16 | 282k/s, 4.0 cores | 1.63M/s, 17 cores | 3.52M/s |
| 16, 32 | 267k/s, 3.8 cores | 1.74M/s, 23 cores | 4.42M/s |
| 32, 64 | 255k/s, 3.8 cores | 1.66M/s, 37 cores | 5.22M/s |

Sixteen flushers give the best durable throughput with one record per
commit. Thirty-two help only with several records per commit at 128
threads, and they cost 60% more CPU than sixteen at one record per commit.
