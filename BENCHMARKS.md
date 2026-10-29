# Journal benchmarks

Measured with `tools/journal_bench` (sweeps via `tools/journal_sweep.sh`).

## Setup

- Host: 80 cores, Ubuntu 24.04, gcc 13, Release build.
- Storage: md RAID0 over 3 NVMe (Dell P4610), xfs, direct IO, `O_DSYNC`.
- Journal: 8 MiB chunks x 12, 2 flushers (default), 1 GiB segments with
  recycling (`--trim-lag-mb 256`), 15 s warm-up, 20 s measured.
- 32 streams. Durable = each append waits for durability (`WaitDurable`);
  async = appends never wait.
- Single runs; repeat before relying on a single point.

## 1 KiB records by concurrency

Durable:

| threads | appends/s | MB/s | p50 us | p99 us | p99.9 us |
|---|---|---|---|---|---|
| 1 | 64k | 66 | 13 | 79 | 110 |
| 2 | 82k | 84 | 22 | 67 | 148 |
| 4 | 151k | 155 | 25 | 56 | 107 |
| 8 | 264k | 270 | 27 | 61 | 100 |
| 16 | 417k | 427 | 35 | 75 | 172 |
| 32 | 576k | 590 | 52 | 100 | 171 |
| 64 | 692k | 709 | 89 | 141 | 167 |
| 128 | 737k | 755 | 169 | 262 | 291 |

Async:

| threads | appends/s | MB/s | p50 us | p99 us | p99.9 us |
|---|---|---|---|---|---|
| 1 | 2.97M | 3,039 | <1 | <1 | <1 |
| 2 | 2.64M | 2,700 | <1 | 1 | 1 |
| 4 | 2.03M | 2,076 | 1 | 3 | 5 |
| 8 | 2.92M | 2,989 | 2 | 5 | 6 |
| 16 | 3.61M | 3,693 | 3 | 8 | 11 |
| 32 | 4.14M | 4,237 | 6 | 17 | 23 |
| 64 | 5.77M | 5,914 | 9 | 26 | 36 |
| 128 | 4.99M | 5,109 | 10 | 40 | 4,028 |

### Why async falls off above 64 threads

The ring saturates, it is not CPU oversubscription: the tail appears at 72
threads, below the 80 cores.

| threads | appends/s | p99.9 us | chunk writes | forced seals | backpressure waits |
|---|---|---|---|---|---|
| 64 | 5.70M | 37 | 41,726 | 39,742 | 0 |
| 72 | 5.04M | 749 | 14,112 | 6,905 | 2,155 |
| 80 | 5.17M | 1,014 | 9,764 | 0 | 6,244 |
| 96 | 4.13M | 2,476 | 7,805 | 0 | 6,990 |
| 128 | 5.19M | 3,820 | 9,800 | 13 | 7,282 |

From 72 threads chunks fill to the full 8 MiB before they are written, each
write takes 2-4 ms, and with 2 flushers in flight appends outrun the drain:
writers wait for a free chunk, which costs a whole chunk write.

More flushers raise the drain rate, at 128 threads:

| flushers | appends/s | MB/s | p99.9 us | backpressure waits |
|---|---|---|---|---|
| 2 | 5.20M | 5,320 | 3,878 | 7,084 |
| 4 | 5.71M | 5,849 | 3,167 | 4,046 |
| 8 | 5.65M | 5,785 | 3,176 | 2,265 |

The remaining tail is queueing at the log's drain limit (~5.8 GB/s here).

## Record size by concurrency

From an earlier sweep. Its durable points at 32+ threads are lower than the
1 KiB table above (e.g. 403k vs 576k appends/s at 32 threads) and likely
overlapped other benchmark processes at its start; treat them as a floor.

Durable:

| size | 32 threads | 64 threads | 128 threads |
|---|---|---|---|
| 4 KiB | 239k/s, 981 MB/s | 311k/s, 1,275 MB/s | 363k/s, 1,485 MB/s |
| 16 KiB | 104k/s, 1,712 MB/s | 130k/s, 2,136 MB/s | 158k/s, 2,588 MB/s |
| 64 KiB | 46k/s, 2,988 MB/s | 55k/s, 3,585 MB/s | 51k/s, 3,373 MB/s |

Async:

| size | 32 threads | 64 threads | 128 threads |
|---|---|---|---|
| 4 KiB | 1.16M/s, 4,771 MB/s | 1.48M/s, 6,051 MB/s | 1.69M/s, 6,932 MB/s |
| 16 KiB | 427k/s, 6,992 MB/s | 343k/s, 5,619 MB/s | 354k/s, 5,794 MB/s |
| 64 KiB | 114k/s, 7,460 MB/s | 71k/s, 4,670 MB/s | 90k/s, 5,909 MB/s |

Peaks: 5.77M appends/s (async, 1 KiB, 64 threads), 7.46 GB/s (async, 64 KiB,
32 threads), 3.58 GB/s durable (64 KiB, 64 threads).
