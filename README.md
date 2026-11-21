# Journal

A high-performance write-ahead log for NVMe SSDs, with concurrent writers
and group commit.

Many threads append at the same time, each to its own stream, and all streams
share one log on one device. Records from all writers collect in an in-memory
chunk, and group commit makes the whole chunk durable with one device write.
Each writer waits only for its own records, and the device sees a few large,
aligned writes instead of one small sync per commit.

On three NVMe drives that sustain 155k synced 4 KiB writes per second, Journal
makes 1.74M 1 KiB commits per second durable, with a p99.9 latency under
0.25 ms. With ten records per commit, it makes 4.4M records per second
durable. When appends do not wait, it writes 7.9 GB/s, 95% of the drives'
synced write bandwidth.

![Durable appends per second, and bytes written per second against the device limit, by writer threads](docs/throughput.svg)

![Durable commit latency at p50, p99 and p99.9 with one and ten records per commit, by writer threads](docs/latency.svg)

## Why it is fast

- **No lock on the append path.** An append reserves space with one atomic
  `fetch_add` and copies its record into an in-memory chunk. A writer waits
  only when every chunk is full or being written.
- **Group commit with several writes in flight.** One `O_DIRECT` and
  `O_DSYNC` write makes every record in a chunk durable. Several chunk writes
  run at the same time to keep the NVMe queue busy. A write that finishes
  early does not wait for an earlier one.
- **Wake only the writers a write completes.** A writer that waits for
  durability sleeps on the chunk that holds its record. When that chunk is
  durable, only its writers wake.
- **Aligned, prewritten segments.** Writes are 4 KiB aligned and never cross
  a segment boundary. Journal prepares segments before they are needed,
  writes zeros through them, and recycles trimmed ones. A commit therefore
  rarely pays the file system's cost of converting unwritten extents.
- **No CPU use when idle.** Flusher threads sleep until a record arrives.

## Features

- Any number of streams in one log, each with an id that you choose.
- Two ways to wait for durability: `WaitDurable` blocks the caller, and
  `NotifyDurable` runs a callback. A server can use callbacks to acknowledge
  requests without a thread per request.
- `AppendWith` fills a record in place, at its final position in the log.
  Use it for payloads that depend on that position, such as encryption.
- One scan replays every stream. A tailing reader can resume without losing a
  record.
- Crash safety. Every record has a checksum. Each restart of the log gets a
  new epoch that outranks the earlier ones. Recovery stops at the first torn
  or missing write. A crash test kills the writer process at random points
  and checks that every acknowledged record comes back.
- `Trim` reclaims space, `Rotate` ends a segment early, and the log can open
  read-only.

## Example

```cpp
#include "journal/journal.h"

using namespace journal;

Config cfg;
cfg.Path = "/data/journal";
std::shared_ptr<Journal> log;
Status s = Journal::Open(cfg, log);    // recovers, then starts the flushers

std::unique_ptr<Stream> stream;
s = log->OpenStream(17, stream);

LSN end;
s = stream->Append(Slice(record), end);
s = stream->WaitDurable(end);          // shares one device write with other writers

log->Trim(oldestNeeded);               // reclaims segments below this LSN
```

[`journal/README.md`](journal/README.md) describes the API, the write path,
the on-disk format, recovery, and retention.

## Repository layout

| Path | Contents |
|---|---|
| `journal/` | The library. `journal.h` is the only public header. |
| `journal/tests/` | Unit tests, the crash test, and the stress test. |
| `tools/journal_bench.cc` | The benchmark: N writer threads over M streams. |
| `tools/journal_sweep.sh` | Runs `journal_bench` from 1 to 128 threads, durable and async. |
| `tools/bench_charts.py` | Draws the charts in `docs/` from the sweep results. |
| `util/` | `Status`, `Slice`, and the file IO layer. |

## Build and test

Journal targets Linux, where it uses direct IO and futexes. It also builds and
passes its tests on macOS, for development.

The build needs CMake 3.20, a C++20 compiler, and a configured
[Couchbase Server](https://github.com/couchbase/manifest) source tree. Journal
compiles CRC-32C from the tree's `platform` repository, with folly headers
from `build/tlm/deps` and gsl-lite from `third_party`. The build looks for the
tree in `~/cbdev`. To use another location, set `WAL_CB_ROOT`.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DWAL_CB_ROOT=$HOME/cbdev
cmake --build build
ctest --test-dir build -j16
```

## Run the benchmark

`journal_bench` measures one configuration. By default, every append waits
until it is durable. To append several records per commit, add `--batch N`.
To measure appends that do not wait, add `--no-sync-on-commit`.

```sh
build/journal_bench --path /data/jb --threads 32 --streams 32 --size 1024 \
	--seconds 20 --trim-lag-mb 256
```

Set `--path` to a directory on the device that you want to test.
`--trim-lag-mb 256` trims the log behind the writers, so segments are
recycled as they are in steady state. The benchmark prints appends per second,
MB/s, latency percentiles, and CPU time per append.

## Performance

These results come from `journal_bench` on one host: 80 cores, Ubuntu 24.04,
gcc 13, a Release build, and md RAID0 over three Dell P4610 NVMe drives with
xfs. Each run used 1 KiB records, 32 streams, 8 MiB chunks, 16 flushers, and
32 chunks, with direct IO and `O_DSYNC`. The library defaults are 4 flushers
and 8 chunks, which reach 1.31M durable commits per second at 128 threads.
[`BENCHMARKS.md`](BENCHMARKS.md) compares flusher counts.

### Compared with the device

`fio` measured the drives on the same file system.

| Workload | Device (fio) | Journal |
|---|---|---|
| Small durable writes | 155k synced 4 KiB writes/s, p50 395 µs | 1.74M durable 1 KiB commits/s, p50 67 µs |
| Write bandwidth | 8.31 GB/s with 1 MiB synced writes | 7.9 GB/s with async 1 KiB appends |

A log that synced each commit separately would stop near the device's 155k
synced writes per second. Group commit lets the journal go 11 times past
that, because one chunk write carries many commits: at 128 writers, about ten
commits share each device write.

### Throughput and latency by threads

| Threads | Durable commits/s | p50 / p99.9 (µs) | Durable appends/s, 10 per commit | Async appends/s |
|---|---|---|---|---|
| 1 | 73k | 12 / 65 | 486k | 3.15M |
| 8 | 267k | 28 / 93 | 1.47M | 4.72M |
| 32 | 798k | 37 / 121 | 2.90M | 7.47M |
| 64 | 1.25M | 48 / 143 | 3.58M | 7.28M |
| 128 | 1.74M | 67 / 236 | 4.42M | 7.43M |

Durable throughput keeps rising past 128 writers and peaks near 512: 2.23M
commits/s with one record per commit and 6.0M appends/s (6.4 GB/s) with ten.
With one record per commit, the limit is the CPU cost of putting each
waiting writer to sleep and waking it, not the device. On a two-socket host,
pin the writers to one NUMA node: writers on both sockets share the chunk's
reservation counter, and async throughput at 4 threads rises from 2.9M to
5.0M appends/s when pinned.

[`BENCHMARKS.md`](BENCHMARKS.md) has every thread count, the commit latency
with ten records per commit, runs up to 2048 writers, the two-socket
measurements, the device writes per second, and the `fio`
commands.

## License

Apache 2.0. See [`LICENSE`](LICENSE).
