# Journal benchmarks

Measured with `tools/journal_bench` on 2026-11-20: the journal at commit
`6fe7adf`, the benchmark at `3be10ab`.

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
The journal reaches 1.54M durable commits/s at 128 threads, 10 times that,
because one chunk write carries many commits. With async appends it writes
up to 8.05 GB/s, 97% of the device's synced 1 MiB write bandwidth.

## 1 KiB records by concurrency

Durable, one record per commit:

| Threads | Commits/s | Payload MB/s | Device writes/s | p50 µs | p99 µs | p99.9 µs | CPU µs/commit |
|---|---|---|---|---|---|---|---|
| 1 | 74k | 76 | 74k | 12 | 25 | 33 | 12.2 |
| 2 | 84k | 86 | 83k | 23 | 38 | 84 | 19.2 |
| 4 | 164k | 167 | 88k | 23 | 38 | 49 | 12.8 |
| 8 | 309k | 316 | 135k | 24 | 45 | 92 | 12.0 |
| 16 | 536k | 549 | 197k | 27 | 57 | 108 | 11.8 |
| 32 | 828k | 848 | 283k | 35 | 91 | 125 | 13.1 |
| 64 | 1.17M | 1,198 | 256k | 51 | 113 | 147 | 12.7 |
| 128 | 1.54M | 1,575 | 171k | 76 | 190 | 257 | 11.0 |

Durable, ten records per commit (`--batch 10`):

| Threads | Appends/s | Commits/s | Payload MB/s | Device writes/s | p50 µs | p99 µs | p99.9 µs |
|---|---|---|---|---|---|---|---|
| 1 | 496k | 50k | 508 | 50k | 19 | 30 | 87 |
| 2 | 618k | 62k | 633 | 62k | 31 | 51 | 99 |
| 4 | 986k | 99k | 1,009 | 52k | 39 | 62 | 105 |
| 8 | 1.53M | 153k | 1,563 | 49k | 50 | 99 | 145 |
| 16 | 2.29M | 229k | 2,341 | 69k | 67 | 129 | 165 |
| 32 | 3.05M | 305k | 3,126 | 105k | 105 | 158 | 191 |
| 64 | 3.64M | 364k | 3,723 | 75k | 176 | 304 | 364 |
| 128 | 4.45M | 445k | 4,555 | 47k | 275 | 520 | 703 |

Async, appends never wait (`--no-sync-on-commit`). Latency is the append call:

| Threads | Appends/s | Payload MB/s | Written MB/s | p50 µs | p99.9 µs |
|---|---|---|---|---|---|
| 1 | 3.12M | 3,200 | 3,309 | 0 | 0 |
| 2 | 3.45M | 3,535 | 3,655 | 0 | 1 |
| 4 | 5.35M | 5,474 | 5,653 | 0 | 1 |
| 8 | 7.50M | 7,684 | 7,924 | 0 | 3 |
| 16 | 7.17M | 7,343 | 7,574 | 1 | 9 |
| 32 | 7.45M | 7,633 | 7,872 | 2 | 687 |
| 64 | 7.40M | 7,582 | 7,820 | 2 | 1,763 |
| 128 | 7.31M | 7,483 | 7,721 | 2 | 4,871 |

## Past 128 writers

Durable throughput peaks near 512 writers:

| Threads | Batch 1 commits/s | Written GB/s | p50 / p99.9 µs | Batch 10 appends/s | Written GB/s | p50 / p99.9 µs | Async written GB/s |
|---|---|---|---|---|---|---|---|
| 128 | 1.54M | 2.01 | 76 / 257 | 4.45M | 4.80 | 275 / 703 | 7.72 |
| 256 | 1.89M | 2.24 | 122 / 441 | 5.67M | 6.05 | 442 / 1,166 | 7.80 |
| 512 | 2.15M | 2.40 | 214 / 792 | 6.64M | 7.05 | 724 / 1,963 | 8.05 |
| 1024 | 2.12M | 2.31 | 423 / 1,595 | 6.35M | 6.73 | 1,549 / 3,446 | 7.89 |
| 2048 | 1.93M | 2.07 | 966 / 3,326 | 6.20M | 6.56 | 3,219 / 6,659 | 7.56 |

With one record per commit, the limit is the CPU cost of waiting, not the
device. Each commit sleeps on a futex and is woken. An unpinned profile at
512 writers showed about 12 µs of CPU per commit, with 69% of the writers'
CPU in the kernel, while the drives took only 63k writes/s of about 35 KB
with three in flight. Ten records per commit share one sleep and wake, so
batch 10 gets further: 7.05 GB/s at 512 writers, 85% of `fio`'s synced
bandwidth.

## Choose the number of flushers

Each flusher keeps one chunk write in flight, and a durable commit waits for
its write. More flushers keep more writes in flight, which raises durable
throughput at high concurrency. Idle flushers nap and cost little, but each
one adds some CPU per commit. Pinned, single runs:

| Flushers, chunks | Batch 1, 8 threads | Batch 1, 128 threads | Batch 10, 128 threads |
|---|---|---|---|
| 4, 8 (default) | 324k/s, 3.2 cores | 1.43M/s, 10 cores | 3.05M/s |
| 8, 16 | 321k/s, 3.7 cores | 1.58M/s, 13 cores | 3.65M/s |
| 16, 32 | 309k/s, 3.7 cores | 1.54M/s, 17 cores | 4.45M/s |
| 32, 64 | 280k/s, 3.6 cores | 1.50M/s, 21 cores | 5.22M/s |

With one record per commit, 8 and 16 flushers are within single-run noise
of each other. With ten records per commit, more flushers keep helping:
16 reach 4.45M appends/s at 128 threads and 32 reach 5.22M. These pages use
16.
