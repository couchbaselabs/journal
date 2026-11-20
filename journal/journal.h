// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// Journal: a durable, append-only log that many independent writers share.
//
// Each writer appends through a Stream with an id of its choosing. Appends from
// every stream land in one ring of in-memory chunks with a single atomic
// reservation, and one device write makes every append in that chunk durable
// (group commit). Durability is published strictly in LSN order, so Durable()
// >= x means every byte below x is on disk. Magma's shared WAL is built on it,
// one stream per instance.
//
// This is the only header callers include. Everything under journal/
// other than this file is internal.
#pragma once

#include "include/libmagma/file.h"
#include "include/libmagma/slice.h"
#include "include/libmagma/status.h"

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>

namespace magma::journal {

// Byte position in the log's single address space. Monotonic across
// restarts. The difference of two LSNs is a byte count (including up to
// 4 KiB of padding per flush).
using LSN = uint64_t;

enum class Durability {
    // Segment files are opened O_DSYNC (with O_DIRECT when UseDirectIO), so
    // each chunk write is durable when pwrite returns. On Linux this is the
    // same kernel path as pwritev2(RWF_DSYNC): FUA where the device has it,
    // otherwise an internal cache flush. The kernel cannot refuse it, so
    // there is no runtime fallback to get wrong.
    DSync,
    // pwrite, then fdatasync. For devices where FUA is slower than a flush.
    FDataSync,
};

struct Config {
    // Directory holding the segment files. Created if missing.
    std::string Path;
    // Injection point for file IO. Tests pass TestFileSystem to fail or
    // corrupt writes; magma passes its own (stats / rate-limit wrappers).
    FileSystem FS = DefaultFileSystem();

    // Fixed for the life of a log directory: Open rejects a value that
    // differs from the existing segments (Status::Invalid).
    uint64_t SegmentSize{1ull << 30};
    // Largest single device write. Multiple of 4096, >= 64 KiB. Also fixed
    // for the life of a log directory, because chunk placement at the end
    // of a segment depends on it.
    uint32_t ChunkSize{8u << 20};
    // In-memory chunks. Appends stall only when all are sealed or in flight.
    uint32_t NumChunks{8};
    // Upper bound on concurrent chunk writes (device queue depth for the
    // log), and the number of background flusher threads. Clamped to
    // NumChunks - 1.
    uint32_t NumFlushers{4};
    bool UseDirectIO{true};
    journal::Durability Durability{journal::Durability::DSync};

    // Background flushers hold a chunk open this long so concurrent commits
    // share one write. A waiter in WaitDurable never waits for the window.
    std::chrono::microseconds MinFlushInterval{200};
    // ...and do not seal below this many bytes until 8x the interval has
    // passed: cheap syncs otherwise tempt them into sealing tiny chunks.
    uint32_t MinFlushBytes{64 * 1024};
    // Reclaimed segments parked for reuse (0 disables recycling). Reusing a
    // written file keeps its extents written, which keeps each sync cheap.
    uint32_t MaxRecycledSegments{64};
    // Zero-fill a newly allocated segment on the background thread before
    // first use, so no commit pays for unwritten-extent conversion.
    bool PrewriteSegments{true};

    // Open without writing anything: no tail repair, no epoch stamp, no
    // segment preparation, no recycled files adopted, no background threads,
    // and the directory must already exist. Recovery still finds the tail,
    // and Durable() is where a writer's next chunk would begin, as after a
    // read-write open. Readers work and stop at the recovered tail. Append,
    // AppendWith, Rotate and Trim return Status::ReadOnly. Anything a crashed
    // writer left (a torn chunk, prepare-* files) is left as it is.
    bool ReadOnly{false};
};

// Why the recovery scan in Open stopped. Every value is a normal end of log
// after a crash; none is an error. Exposed so tests and diagnostics can see
// which rule fired.
enum class RecoveryStop {
    EmptyLog,
    // Zero bytes past the 4 KiB padding of the last chunk: never written.
    Unwritten,
    // A header whose LSN is not its own position: bytes left by a recycled
    // segment or an earlier life of this log.
    StaleBytes,
    // Checksum mismatch: a chunk write torn by the crash.
    TornRecord,
    // A valid record from an earlier epoch: a chunk that was written ahead
    // of a hole before a previous crash. See format.h, RecordHeader::Epoch.
    OlderEpoch,
    // The next segment file is missing.
    SegmentGap,
};

struct Stats {
    uint64_t NAppends{0};
    uint64_t NAppendBytes{0}; // including headers and alignment
    uint64_t NChunkWrites{0};
    uint64_t NWriteBytes{0};
    uint64_t NSyncs{0}; // durable writes, either mode
    uint64_t NForcedSeals{0}; // chunks sealed before full
    uint64_t NBackpressureWaits{0}; // rotations that waited for a free chunk
    uint64_t NRotationSpins{0};
    uint64_t NLeaderFlushes{0}; // chunk writes done inline by a waiter
    uint64_t NFollowerWaits{0};
    uint64_t NSegmentsCreated{0};
    uint64_t NSegmentsRecycled{0};
    uint64_t NSegmentsReclaimed{0};
    uint64_t NReclaimErrors{0}; // retried on the next Trim
    // Flush path timing in microseconds. Separates device cost (write,
    // sync) from queueing (seal wait, in-order publish wait).
    uint64_t WriteUsMax{0};
    uint64_t WriteUsTotal{0};
    uint64_t SyncUsMax{0};
    uint64_t SyncUsTotal{0};
    uint64_t SealWaitUsMax{0};
    uint64_t SealWaitUsTotal{0};
    uint64_t PublishWaitUsMax{0};
    uint64_t PublishWaitUsTotal{0};
    LSN Durable{0};
    LSN Start{0};
    LSN RecoveredTail{0};
    RecoveryStop RecoveryStopReason{RecoveryStop::EmptyLog};
};

namespace detail {
struct StreamEntry;
}

class Journal;
class Reader;

// One writer's view of the journal. Created by Journal::OpenStream.
// Thread-safe: any number of threads may Append to one stream.
//
// Destroying a Stream closes it: its id may be opened again. Its records stay
// in the log until Journal::Trim passes them.
class Stream {
public:
    ~Stream();
    Stream(const Stream&) = delete;
    Stream& operator=(const Stream&) = delete;

    // Appends one logical record. Payloads larger than one chunk are split
    // into fragments and reassembled on read; a crash between fragments
    // drops the whole record. Returns the LSN just past the record.
    //
    // Wait-free in the common case. Blocks only when every chunk is sealed
    // or in flight. Fails only once the log has failed (see WaitDurable).
    Status Append(Slice payload, LSN& end);

    // Writes one fragment's payload in place. `lsn` is the LSN of the
    // fragment's record header, `offset` its byte offset within the logical
    // payload, and `dst` exactly `len` bytes inside the log's buffer (not
    // zeroed, not readable beyond `len`).
    using FillFn = std::function<Status(
            LSN lsn, size_t offset, char* dst, size_t len)>;

    // Append for a payload the caller produces in place, such as ciphertext
    // bound to its position. `size` is the total payload size, known up
    // front. The space is reserved exactly as Append does (a payload larger
    // than one fragment is split) and `fill` runs once per fragment, in
    // order. The checksum is computed after it returns. `fill` is called on
    // the appending thread and not kept; it must be short, since the chunk
    // cannot be flushed past it, must not throw, and must not call the log.
    //
    // If `fill` fails, the reserved span is rewritten as a pad record that
    // readers and recovery skip, the fragments already written are dropped
    // by readers, the log is not failed, and `fill`'s status is returned.
    // Later appends are unaffected. Append is AppendWith with a copy.
    Status AppendWith(size_t size, const FillFn& fill, LSN& end);

    // End of this stream's last appended record (0 if none since open).
    LSN Tail() const;

    // Returns once Durable() >= lsn. The caller becomes the flush leader when
    // no flush is running, so a lone writer pays exactly one device write,
    // and then runs the NotifyDurable callbacks its write satisfied (see
    // Journal::NotifyDurable for what that allows). After a write error the
    // log is failed for good: Durable() stops and this returns the latched
    // error instead of pretending the data is safe.
    Status WaitDurable(LSN lsn) const;

private:
    friend class Journal;
    Stream(std::shared_ptr<Journal> log,
           std::unique_ptr<detail::StreamEntry> entry);

    // Keeps the log alive for as long as any stream exists, so a Stream can
    // never outlive the log it points into.
    std::shared_ptr<Journal> log;
    std::unique_ptr<detail::StreamEntry> entry;
};

// Pull cursor over every stream's logical records, fragments reassembled
// (Journal::NewReader). Records come in LSN order of their End(), where a
// fragmented record completes.
// Read-only: it never changes log state, and it is safe while other threads
// append. Holds the log alive.
class Reader {
public:
    ~Reader();
    Reader(const Reader&) = delete;
    Reader& operator=(const Reader&) = delete;

    bool Valid() const;
    void Next();
    // LSN of the record's first byte (its first fragment).
    LSN Begin() const;
    // LSN just past the record.
    LSN End() const;
    // The lowest LSN a new reader must start from to miss nothing this one
    // has not yielded: the lowest Begin() of a record still being
    // assembled, else End() (or where the read ended, once !Valid()).
    // Always a valid `from`. Records come in End() order while their
    // fragments interleave, so a reader restarted at End() alone loses a
    // record whose first fragment lies below it, or one straddling this
    // reader's bound. To resume, open NewReader(ResumeFrom()) and skip the
    // records with End() <= the last End() consumed here; the current
    // record counts as consumed. Every record then arrives exactly once.
    LSN ResumeFrom() const;
    // Valid until Next().
    Slice Payload() const;
    // The stream the record belongs to.
    uint32_t StreamId() const;

    // Once !Valid(): OK when the bound was reached. Otherwise an IO error,
    // NotFound when the records were reclaimed while reading, or Corruption
    // when bytes below Durable() are not what the writer left.
    Status GetStatus() const;

private:
    friend class Journal;
    struct Impl;
    explicit Reader(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl;
};

class Journal : public std::enable_shared_from_this<Journal> {
public:
    // Recovers the existing log in config.Path (finds the tail, starts a new
    // epoch), then starts the flusher and segment-maintenance threads.
    static Status Open(Config config, std::shared_ptr<Journal>& out);

    // Runs when the last Stream and the last caller reference are gone.
    // Writes out everything appended, then joins the threads. When the
    // last reference is a NotifyDurable callback's capture, dropped on the
    // flusher running it, the teardown finishes on a detached thread
    // after the destructor has returned.
    ~Journal();
    Journal(const Journal&) = delete;
    Journal& operator=(const Journal&) = delete;

    // Opens stream `id`. Ids are the caller's, nothing about them is
    // persisted, and records carry them, so the same id replays the same
    // records across restarts. Invalid if the stream is already open (two
    // owners would trim and replay each other's records) or `id` is the
    // reserved pad id (~0u).
    Status OpenStream(uint32_t id, std::unique_ptr<Stream>& out);

    // A reader over every stream's records with begin >= from, in LSN
    // order, bounded by the Durable() observed here: one scan recovers any
    // number of streams, each record tagged with StreamId(). `from` is an
    // End returned by Append or a reader, or Start(). NotFound when
    // from < Start(): those records were reclaimed. Invalid when from is
    // not a record boundary or is past Durable().
    Status NewReader(LSN from, std::unique_ptr<Reader>& out) const;

    // Ends the current segment early: seals the active chunk with an
    // end-of-segment marker and starts the next chunk at the first record
    // position of the next segment. Every Append that starts after Rotate
    // returns gets an LSN >= newSegmentStart, so Trim(newSegmentStart) can
    // reclaim everything written before it once the marker is durable, so
    // Durable() is newSegmentStart. Appends concurrent with Rotate land on
    // either side.
    //
    // When the current segment holds no records yet this does nothing and
    // newSegmentStart is that segment's start. The unwritten rest of the old
    // segment is skipped by recovery and readers once the marker is durable
    // (Durable() then moves to the next segment's first record position); a
    // marker torn by a crash ends the log there, as any torn record does.
    // The last record before the marker is ordinary: its End() is where the
    // marker begins, and a reader started there skips it.
    //
    // Blocks only for backpressure. Fails only once the log has failed.
    Status Rotate(LSN& newSegmentStart);

    // The caller needs nothing below keepFrom: with many streams that is
    // the minimum over their checkpoints. Segments wholly below
    // min(keepFrom, Durable() - 1) are reclaimed on the maintenance thread,
    // or below Durable() when that is the first record position of a segment,
    // as after Rotate once its marker is durable,
    // so Start() may lag. Lowering keepFrom is ignored. Not persisted: a
    // restart keeps whatever segments exist until the caller trims again.
    Status Trim(LSN keepFrom);

    // Bytes the log holds for the caller: Durable() - max(keepFrom, Start()),
    // from the highest keepFrom passed to Trim since Open. Trim is not
    // persisted, so after a restart this counts from Start() until the
    // caller trims again. Recovery replays everything still on disk, so
    // nothing is lost; the caller should Trim once its replay has caught up.
    uint64_t RetainedBytes() const;

    // Everything below this LSN is durable.
    LSN Durable() const;
    // Oldest LSN still on disk.
    LSN Start() const;

    // Runs fn exactly once: with OK once Durable() >= lsn, with the latched
    // write error if the log fails before that, or with Cancelled if the
    // log is destroyed before that. Already satisfied, fn runs inline
    // before this returns. Otherwise it runs on the thread that published
    // the chunk (a flusher or a WaitDurable leader) or on a later caller's
    // thread. A drain pops every callback now satisfied and runs them in
    // LSN order, but drains run concurrently on those threads, so across
    // drains callbacks are concurrent and unordered.
    //
    // WaitDurable and NotifyDurable may therefore run other registrants'
    // callbacks on the caller's thread: do not call them holding a lock a
    // callback takes. fn must be short and must not block on the log. It
    // may be running on the only flusher, so a WaitDurable inside it
    // stalls the flush meant to satisfy it and an Append can wait for a
    // chunk only that flusher would free. fn may register another
    // NotifyDurable; one for an LSN already durable runs inline, nested.
    //
    // Not a waiter: unlike WaitDurable it leaves the batch window closed,
    // so fn fires when MinFlushInterval or MinFlushBytes seals the chunk,
    // or a waiter does. WaitDurable stays the "blocked, flush now" path.
    void NotifyDurable(LSN lsn, std::function<void(Status)> fn);

    Stats GetStats() const;

private:
    friend class Stream;
    struct Impl;
    explicit Journal(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl;
};

} // namespace magma::journal
