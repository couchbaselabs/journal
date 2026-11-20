# Journal

Journal is a durable write-ahead log for SSDs, built for many concurrent
writers. Each writer appends to its own stream, and all streams share one log
on one device. Each writer waits only for its own records to become durable,
while the device sees a few large, aligned writes instead of one small sync
per commit.

On three NVMe drives, Journal sustains 737k durable 1 KiB commits per second
with a p99.9 latency under 0.3 ms. Without waiting for durability, it accepts
5.8M appends per second. With 64 KiB records, it writes 3.6 GB/s durably.

![Durable commits per second and async appends per second by writer threads](docs/throughput.svg)

![Durable commit latency at p50, p99 and p99.9 by writer threads](docs/latency.svg)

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
until it is durable. To measure appends that do not wait, add
`--no-sync-on-commit`.

```sh
build/journal_bench --path /data/jb --threads 32 --streams 32 --size 1024 \
	--seconds 20 --trim-lag-mb 256
```

Set `--path` to a directory on the device that you want to test.
`--trim-lag-mb 256` trims the log behind the writers, so segments are
recycled as they are in steady state. The benchmark prints appends per second,
MB/s, latency percentiles, and CPU time per append.

## Performance

The charts and the table come from `journal_bench` on one host: 80 cores,
Ubuntu 24.04, gcc 13, a Release build, and md RAID0 over three NVMe drives
with xfs. Each run used 1 KiB records, 32 streams, 8 MiB chunks, and 2
flushers, with direct IO and `O_DSYNC`.

| Threads | Durable appends/s | Durable p50 (µs) | Durable p99.9 (µs) | Async appends/s |
|---|---|---|---|---|
| 1 | 64k | 13 | 110 | 2.97M |
| 8 | 264k | 27 | 100 | 2.92M |
| 32 | 576k | 52 | 171 | 4.14M |
| 64 | 692k | 89 | 167 | 5.77M |
| 128 | 737k | 169 | 291 | 4.99M |

[`BENCHMARKS.md`](BENCHMARKS.md) has every thread count, other record sizes,
and the reason async throughput drops above 64 threads.

## License

Apache 2.0. See [`LICENSE`](LICENSE).
