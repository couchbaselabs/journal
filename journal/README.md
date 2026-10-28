# Journal

A durable, append-only log that many independent writers share. Each writer
appends through a `Stream` with an id of its choosing. Appends from all streams
land in one ring of in-memory chunks with a single atomic reservation, one
device write makes every append in a chunk durable, and durability is published
in LSN order. Readers replay every stream in one scan, and `Trim` drops what no
reader needs. Magma's shared WAL is built on it, one stream per instance.

`journal.h` is the only public header. The rest of this directory is
internal and moves into magma as `magma/journal/` unchanged.

## Using it

```cpp
using namespace magma::journal;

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
    checkpoint(reader->ResumeFrom(), reader->End()); // tailing: see Reading
}
s = reader->GetStatus();

LSN end;
s = stream->Append(Slice(batch), end);         // wait-free reservation
s = stream->AppendWith(size, [&](LSN lsn, size_t off, char* dst, size_t len) {
    return seal(lsn, off, dst, len);           // fill in place, once per fragment
}, end);
s = stream->WaitDurable(end);                  // group commit; may lead
log->NotifyDurable(end, [=](Status s) {        // or ack without a thread
    reply(s);
});

LSN newSegment;
log->Rotate(newSegment);                       // next Append is >= newSegment
log->Trim(oldestNeededLsn);                    // reclaim happens off-thread
uint64_t live = log->RetainedBytes();          // drives magma's MaxWALSize
```

An `LSN` is a byte position: `segmentId * SegmentSize + offset`. It never
changes and the difference of two LSNs is a byte count. Per-thread staging
belongs to the caller; the log takes one `Slice` per logical record and
fragments anything larger than a chunk.

## Modules

| Module | Owns |
|---|---|
| `Journal`, `Stream`, `Reader` (`journal.cc`) | The open-stream table (id, tail), the trim point, fragmentation and reassembly, the leader/follower group-commit loop, the flusher threads, Open ordering |
| `ChunkRing` | Chunk states, generation pins, closer election, backpressure, the batch window, the claim lock, in-order publication, the failure latch, `Durable()` |
| `LogDirectory`, `Scanner` | File names, segment headers and epoch stamping, prewrite, the recycle pool, DSync against FDataSync, reclaim order, the maintenance thread, the record cursor with its stop rules |
| `format.h` | Byte layout and `Geometry`, the one placement rule both writer and reader use |

The call chain from `Append` to the device is `journal.cc`, then
`chunk_ring.cc` for the reservation; the flush loop in `journal.cc`
claims a chunk from the ring and hands it to `log_directory.cc`.

## Write path

`Append` is `AppendWith` with a copy. It reserves with one `fetch_add` on the
active chunk, fills, and counts the bytes as committed. The reservation that crosses the chunk's
capacity is its unique closer: it rotates the next slot in and seals this
one. A slot is never reused while a writer holds a pin on it, and `rotate`
publishes the new generation before draining pins, so a writer descheduled
between reading the active index and reserving can only see a generation
mismatch and retry.

`AppendWith(size, fill, end)` is for payloads the caller produces in place
(encryption bound to the record's position). The total size is known up
front, the reservation is Append's, and `fill(lsn, offset, dst, len)` runs
once per fragment in order: `lsn` is that fragment's header position,
`offset` its place in the logical payload, `dst` exactly `len` bytes in the
chunk. The crc is computed after it returns. `FillFn` is taken by const
reference and never stored, so nothing is allocated. If `fill` fails, the
span is rewritten as an abort pad: a `Pad` record, stream id `~0`, whose
`TxnSeq` is the abandoned record's and whose payload starts with that
record's stream id. Recovery and readers skip it as any pad, and a reader
drops the fragments it has already assembled for that `(StreamId, TxnSeq)`.
The log is not failed and `fill`'s status is returned. `fill` runs while the
chunk cannot be flushed, so it must be short, must not throw and must not
call the log.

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
followed by `fdatasync` under `Durability::FDataSync`. The maintenance
thread builds the next segment once the current one is a quarter used:
rename from the recycle pool or allocate and prewrite, write the header,
sync, rename into place, sync the directory. A write error latches:
`Append` and `WaitDurable` return it and `Durable()` stops.

## On disk

Segment format version 2: a 32-byte record header, a 4 KiB segment header,
8-byte record alignment, chunks padded to 4 KiB and never straddling a
segment. A segment of any other version is rejected with `Invalid`. Nothing
else is persisted: stream ids live only in the record headers, and the
directory holds segment files and nothing more.

Every record header carries the epoch of the life that wrote it, and every
segment header carries the highest epoch of any life that wrote into it.
Open picks `max(segment headers, scanned records) + 1` and stamps it into
the tail segment's header before returning. A later segment is stamped
before this life's first write into it (when it is built, or when an
earlier life's prepared-ahead file is adopted). The headers matter because
a chunk written ahead of a hole by a previous life leaves no record below
the hole that carries its epoch, yet this life must still outrank it.

A chunk whose records end exactly on a block boundary, short of its
capacity, is closed with an empty pad record (stream id `~0`, the `Pad`
flag). Without it recovery could not tell that end from a
chunk torn at the same block, because a chunk may run past the point in a
segment where no new chunk can start. Open writes the same pad at a
block-aligned recovered tail inside a torn chunk, stamped with the new
epoch.

`Journal::Rotate` ends the current segment early so a later `Trim` can
reclaim it (a caller that drops an encryption key with its segments).
It seals the active chunk with a `SegmentEnd` record (stream id `~0`, no
payload) as the chunk's last record and starts the next chunk at the first
record position of the next segment; the rest of the old segment is never
written. If the marker leaves no room in the chunk, the chunk is sealed
plainly and the marker goes alone into the next one. The marker is part of
the format without a version bump: a log written without Rotate has none.
A reader or recovery that finds a valid marker continues at the next
segment's first record position. The marker obeys the epoch rule, so one
that is torn, or older than the records before it, ends the log like any
other bad record, and the next life writes behind it in the old segment. A
chunk that ends a segment publishes `Durable()` at the next segment's first
record position, after making sure that segment exists, so `Durable()` is
still a position a reader can start from, and `Trim(newSegmentStart)`
reclaims the old segment as soon as something in the new one is durable.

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
and stamps the new epoch into the tail segment's header before the first
write.

## Retention

`Journal::Trim(keepFrom)` is the caller's promise that it needs nothing
below `keepFrom`. With many streams that is the minimum over their
checkpoints, which only the caller can compute. The log reclaims every
segment wholly below `min(keepFrom, Durable() - 1)` on the maintenance
thread, so `Start()` may lag the call. The highest `keepFrom` wins and
lowering it is ignored. It is not persisted: after a restart every segment
that exists is kept until the caller trims again. Reclaimed files are parked
as `recycle-<n>.wal` up to `MaxRecycledSegments` and reused, which keeps
their extents written and each sync cheap. A segment that `Rotate` starts
is built inline without the prewrite, so its first syncs cost more.

## Reading

`Journal::NewReader(from)` yields every stream's logical records with
`begin >= from` in one scan, fragments reassembled, each tagged with
`StreamId()` and bounded by the `Durable()` observed at creation. The caller
routes by id and skips what it does not need. Pads are skipped. A reader is
read-only and safe concurrently with appends. `from` below `Start()` is
`NotFound` and one that is not a record boundary or is past `Durable()` is
`Invalid`. A reader that meets a stop rule below its bound reports
`Corruption`, or `NotFound` if the segment was reclaimed under it. Fragments
interleave across streams, so reassembly is keyed by `(StreamId, TxnSeq)`.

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
(`Journal::NewReader`), durability is acknowledged without a thread per
request (`NotifyDurable`), an archiver is a reader that trims the log to its
archived end.
