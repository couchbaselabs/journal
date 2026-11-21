# Journal

A durable, append-only log that many writers share. Each writer appends
through a `Stream` with an id it chooses. Appends from all streams go into
one ring of in-memory chunks; one device write makes a whole chunk durable,
and durability is published in LSN order. A reader replays every stream in
one scan, and `Trim` drops what no reader needs.

`journal.h` is the only public header.

## Using it

```cpp
using namespace journal;

Config cfg;
cfg.Path = "/data/journal";
std::shared_ptr<Journal> log;
Status s = Journal::Open(cfg, log);            // recovers, starts threads

std::unique_ptr<Stream> stream;
s = log->OpenStream(17, stream);               // the caller's id; not stored

std::unique_ptr<Reader> reader;                // recovery: every stream, one scan
s = log->NewReader(oldestCheckpoint, reader);
for (; reader->Valid(); reader->Next()) {
    route(reader->StreamId(), reader->Begin(), reader->Payload());
    checkpoint(reader->ResumeFrom(), reader->End()); // see Reading
}
s = reader->GetStatus();

LSN end;
s = stream->Append(Slice(batch), end);         // wait-free reservation
s = stream->AppendWith(size, [&](LSN lsn, size_t off, char* dst, size_t len) {
    return seal(lsn, off, dst, len);           // fill in place, once per fragment
}, end);
s = stream->WaitDurable(end);                  // group commit; may lead
s = stream->Append(Slice(batch), end, [=](Status s) {
    reply(s);                                  // async notify: no thread waits
});
log->NotifyDurable(end, [=](Status s) {        // observe an LSN, no flush
    progress(s);
});

LSN newSegment;
log->Rotate(newSegment);                       // next Append is >= newSegment
log->Trim(oldestNeededLsn);                    // reclaim happens off-thread
uint64_t live = log->RetainedBytes();          // live bytes, for a size limit
```

An `LSN` is a byte position, `segmentId * SegmentSize + offset`; the
difference of two LSNs is a byte count. A record larger than a chunk is
split into fragments.

## Modules

| Module | Owns |
|---|---|
| `journal.cc` | `Journal`, `Stream`, `Reader`; fragmentation, group commit, the flusher threads |
| `ChunkRing` | Chunk states, reservation, backpressure, the batch window, in-order publish, the failure latch, `Durable()` |
| `LogDirectory`, `Scanner` | Segment files, headers and epochs, prewrite, recycling, reclaim, the maintenance thread, the record cursor |
| `format.h` | Byte layout and `Geometry`, the placement rule writer and reader share |

## Write path

`Append` reserves with one `fetch_add` on the active chunk, copies, and
marks the bytes committed. The reservation that crosses the chunk's
capacity closes it and rotates the next chunk in. A slot is not reused
until every byte reserved in it is committed.

`AppendWith(size, fill, end)` fills the payload in place, for data bound to
its position such as encryption. `fill(lsn, offset, dst, len)` runs once
per fragment, in order, before the checksum. If it fails, the span becomes
an abort pad that readers skip, its status is returned, and the log is not
failed. `fill` must be short, must not throw, and must not call the log.

`WaitDurable` writes the oldest chunk itself when no flush is running.
Otherwise it sleeps on the chunk holding its LSN, so a publish wakes only
the waiters it satisfies.

Writes finish out of order on striped devices, but durability is published
in generation order: the write that completes the head of the ring
publishes every written chunk behind it. At most `NumFlushers` chunks are
claimed and unpublished at once.

Background flushers hold a chunk open for `MinFlushInterval`, or until
`MinFlushBytes` (that floor expires after eight intervals), so concurrent
commits share a write. A waiter or an async-notify callback opens the
window at once. Idle flushers sleep, so an idle journal uses no CPU.

Chunk writes use `O_DSYNC` (and `O_DIRECT` with `UseDirectIO`), or
`fdatasync` under `Durability::FDataSync`. The maintenance thread prepares
the next segment once the current one is a quarter used. A write error
latches: `Append` and `WaitDurable` return it and `Durable()` stops.

## Async notify

`Append(payload, end, onDurable)` and the matching `AppendWith` commit
without blocking a thread. onDurable runs once on the thread that
publishes the record's chunk (a flusher, or a `WaitDurable` caller writing
it): OK when the record is durable, the latched error if the log fails
first (including a good write published behind a failed one), or
`Cancelled` if the log closes first. It is not called when `Append`
returns an error. Durability is in LSN order, so a commit of
several records needs a callback only on its last. onDurable must be short
and must not call the log.

`NotifyDurable(lsn, fn)` observes durability at any LSN, with the same
outcomes, inline if `lsn` is already durable. It never opens the batch
window, so it rides the configured batching. Callbacks may run on the
calling thread of `WaitDurable` or `NotifyDurable`, so do not call either
while holding a lock a callback takes.

## On disk

Format version 2: 32-byte record headers, a 4 KiB segment header, 8-byte
record alignment, and chunks padded to 4 KiB that never straddle a segment.
Any other version is rejected with `Invalid`. Stream ids live only in the
record headers.

Each record header carries its writer's epoch, and each segment header the
highest epoch written into it. Open takes the highest epoch found plus one,
so this life's records outrank anything a previous life left past a hole.

A chunk that ends on a block boundary short of its capacity gets an empty
pad record, so recovery can tell it from a chunk torn at that block.

`Journal::Rotate` ends the current segment early, so `Trim` can reclaim it.
It seals the active chunk with a `SegmentEnd` record and starts the next
chunk at the next segment's first record position.

Recovery scans from the oldest segment and stops at the first position that
is not a record, chunk padding, or a segment's unused end:

- `Unwritten`: a zero block where a chunk should start. Nothing past the
  hole was acknowledged.
- `StaleBytes`: a header whose LSN is not its own position.
- `TornRecord`: a checksum mismatch, or non-zero padding.
- `OlderEpoch`: a valid record from an earlier epoch.
- `SegmentGap`: the next segment file is missing.

Open then zeroes the rest of the tail block and stamps the new epoch before
the first write.

## Retention

`Trim(keepFrom)` promises the log that nothing below `keepFrom` is needed;
with many streams that is the minimum of their checkpoints. Segments wholly
below `min(keepFrom, Durable() - 1)` are reclaimed on the maintenance
thread, so `Start()` may lag. Lower values are ignored, and the trim point
is not persisted. Reclaimed files are kept for reuse, up to
`MaxRecycledSegments`, which keeps syncs cheap.

## Reading

`NewReader(from)` yields every stream's records with `begin >= from` in one
scan, fragments reassembled, up to the `Durable()` seen at creation. It is
safe alongside appends. `from` below `Start()` is `NotFound`; one that is
not a record boundary or is past `Durable()` is `Invalid`. Damage below the
bound is `Corruption`, or `NotFound` if the segment was reclaimed.

Fragments of different records interleave, so restarting at the last
`End()` can lose a record that began below it. Restart at `ResumeFrom()`
instead, and skip records whose `End()` is at or below the last one
consumed: every record then arrives exactly once.
