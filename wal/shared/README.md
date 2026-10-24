# SharedLog

One write-ahead log shared by every magma instance in a process. Each
instance owns a `Stream`. Appends from all streams land in one ring of
in-memory chunks with a single atomic reservation, one device write makes
every append in a chunk durable, and durability is published in LSN order.

`shared_log.h` is the only public header. The rest of this directory is
internal and moves into magma as `magma/wal/shared/` unchanged.

## Using it

```cpp
SharedLogConfig cfg;
cfg.Path = "/data/@shared_wal";
std::shared_ptr<SharedLog> log;
Status s = SharedLog::Open(cfg, log);          // recovers, starts threads

std::unique_ptr<Stream> stream;
s = log->OpenStream("kvstore-17", stream);     // stable id across restarts

std::unique_ptr<LogReader> reader;             // recovery
s = stream->NewReader(checkpointLsn, reader);
for (; reader->Valid(); reader->Next()) {
    apply(reader->Begin(), reader->End(), reader->Payload());
}
s = reader->GetStatus();

s = log->NewReader(oldestCheckpoint, reader);  // every stream, one scan
for (; reader->Valid(); reader->Next()) {
    route(reader->StreamName(), reader->Begin(), reader->Payload());
    checkpoint(reader->ResumeFrom(), reader->End()); // tailing: see Reading
}

LSN end;
s = stream->Append(Slice(batch), end);         // wait-free reservation
s = stream->WaitDurable(end);                  // group commit; may lead
log->NotifyDurable(end, [=](Status s) {        // or ack without a thread
    reply(s);
});

stream->Trim(oldestNeededLsn);                 // reclaim happens off-thread
uint64_t live = stream->RetainedBytes();       // drives magma's MaxWALSize
```

An `LSN` is a byte position: `segmentId * SegmentSize + offset`. It never
changes and the difference of two LSNs is a byte count. Per-thread staging
belongs to the caller; the log takes one `Slice` per logical record and
fragments anything larger than a chunk.

## Modules

| Module | Owns |
|---|---|
| `SharedLog`, `Stream`, `LogReader` (`shared_log.cc`) | The stream table (name, id, keepFrom, tail), fragmentation and reassembly, the leader/follower group-commit loop, the flusher threads, Open ordering |
| `ChunkRing` | Chunk states, generation pins, closer election, backpressure, the batch window, the claim lock, in-order publication, the failure latch, `Durable()` |
| `LogDirectory`, `Scanner` | File names, segment headers, prewrite, the recycle pool, DSync against FDataSync, atomic manifest replace, reclaim order, the maintenance thread, the record cursor with its stop rules |
| `format.h` | Byte layout and `Geometry`, the one placement rule both writer and reader use |

The call chain from `Append` to the device is `shared_log.cc`, then
`chunk_ring.cc` for the reservation; the flush loop in `shared_log.cc`
claims a chunk from the ring and hands it to `log_directory.cc`.

## Write path

`Append` reserves with one `fetch_add` on the active chunk, copies, and
counts the bytes as committed. The reservation that crosses the chunk's
capacity is its unique closer: it rotates the next slot in and seals this
one. A slot is never reused while a writer holds a pin on it, and `rotate`
publishes the new generation before draining pins, so a writer descheduled
between reading the active index and reserving can only see a generation
mismatch and retry.

`WaitDurable` leads when no flush is running: it claims the oldest chunk
with data (`Urgency::Now` ignores the batch window), writes it, and
publishes it once every earlier generation has published. Otherwise it
sleeps on the chunk holding its LSN, so a publish wakes only the waiters
it satisfies. Background
flushers run the same claim path with `Urgency::Batched`, which holds a
chunk open for `MinFlushInterval` or until `MinFlushBytes` (the byte floor
expires after eight intervals). They spin 256 times before sleeping, so
the next write starts the instant a chunk has data. Up to `NumFlushers`
writes are in flight at once; the claim lock is only ever `try_lock`ed.

`NotifyDurable(lsn, fn)` is the asynchronous form: fn runs once, with OK
on the thread that publishes the chunk holding `lsn` (inline when it is
already durable), with the latched error if the log fails first, or with
`Cancelled` if the log closes first. It is not a waiter and never opens
the batch window, so a server acknowledging many in-flight requests rides
the configured batching instead of forcing a write per request. Each
drain runs the callbacks it popped in LSN order, but drains run
concurrently on the publishing, waiting and registering threads, so
callbacks are unordered across drains, and `WaitDurable` or
`NotifyDurable` may run other registrants' callbacks on the caller's
thread: neither is safe to call holding a lock a callback takes. fn must
be short and must not Append, WaitDurable or otherwise block on the log;
it may be running on the only flusher.

Chunk writes go through a handle opened `O_DSYNC` (and `O_DIRECT` when
`UseDirectIO`), the same kernel path as `pwritev2(RWF_DSYNC)`, or are
followed by `fdatasync` under `WALDurability::FDataSync`. The maintenance
thread builds the next segment once the current one is a quarter used:
rename from the recycle pool or allocate and prewrite, write the header,
sync, rename into place, sync the directory. A write error latches:
`Append` and `WaitDurable` return it and `Durable()` stops.

## On disk

Segments are byte-compatible with shwal v1 (same magic, 32-byte record
header, 4 KiB segment header, 8-byte record alignment, chunks padded to
4 KiB and never straddling a segment). The header word shwal reserved now
carries the restart epoch. `MANIFEST` holds the epoch, the next stream id,
and `{id, name, keepFrom}` per stream; it is replaced atomically at Open,
stream creation and drop, before every reclaim, and at shutdown.

A chunk whose records end exactly on a block boundary, short of its
capacity, is closed with an empty pad record (stream id `~0`, the `Pad`
flag shwal reserved). Without it recovery could not tell that end from a
chunk torn at the same block, because a chunk may run past the point in a
segment where no new chunk can start. Open writes the same pad at a
block-aligned recovered tail inside a torn chunk, stamped with the new
epoch.

Recovery scans from the oldest segment, deriving each chunk's extent from
the segment start, exact fits, padding and pad records, and stops at the
first position that is not a record, chunk padding, or the unused end of a
segment (which only the placement rule at a derived chunk boundary can
name):

- `Unwritten`: a zero block where a chunk should start. With several
  writes in flight a later chunk can land before an earlier one; nothing
  past the hole was ever acknowledged.
- `StaleBytes`: a header whose LSN is not its own position (a recycled
  segment or an earlier life).
- `TornRecord`: a checksum mismatch, or non-zero bytes in padding.
- `OlderEpoch`: a valid record from an earlier epoch. A chunk written
  ahead of a hole by a previous life would otherwise reappear once this
  life's writes fill the hole.
- `SegmentGap`: the next segment file is missing.

Open then zeroes the rest of the block holding the tail (a torn chunk's
leftovers there would read as a torn record in front of this life's data),
sets the epoch to `max(manifest, highest scanned) + 1`, and persists it
before the first write.

## Retention

Each stream pins the log from its `keepFrom`, persisted in the manifest so
a closed stream stays pinned across restarts and a new stream starts at
the current `Durable()` rather than 0. `Trim` raises the stream's
`keepFrom`; the log reclaims every segment wholly below the minimum over
all streams (clamped to `Durable()`), on the maintenance thread, after
persisting the manifest that justifies it. Reclaimed files are parked as
`recycle-<n>.wal` up to `MaxRecycledSegments` and reused, which keeps their
extents written and each sync cheap. `DropStream` forgets a closed stream
for good; ids are never reused, so a new owner never replays a dropped
stream's records.

## Reading

`Stream::NewReader(from)` yields this stream's logical records with
`begin >= from`, fragments reassembled, bounded by the `Durable()` observed
at creation. `SharedLog::NewReader(from)` yields every registered stream's
records the same way in one scan, each tagged with `StreamName()`; pads and
the records of dropped streams are skipped, and a stream whose own start
point is later than `from` filters on `Begin()` itself. Both are read-only
and safe concurrently with appends. `from` below `Start()` is `NotFound`.
A reader that meets a stop rule below its bound reports `Corruption`, or
`NotFound` if the segment was reclaimed under it.

Records come in `End()` order while the fragments of different records
interleave, so a reader restarted at the last `End()` silently loses a
record whose first fragment lies below it, or one straddling the previous
reader's bound. `ResumeFrom()` is the restart point that loses nothing:
the lowest `Begin()` of a record still being assembled, else the current
record's `End()` or where the read ended. Open `NewReader(ResumeFrom())`
and skip the records with `End()` at or below the last `End()` consumed;
every record then arrives exactly once.

## Not here

Per-stream replay indexes (each reader scans from `from`), encryption, a
log-wide sync, logging. QLS seams: no stream cap, control records are
payload the caller frames, LSNs are physical addresses, readers are
bounded by `Durable()`, one scan replays every stream
(`SharedLog::NewReader`), durability is acknowledged without a thread per
request (`NotifyDurable`), an archiver is a stream that never appends and
trims to its archived end.
