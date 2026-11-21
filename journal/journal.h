// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// Journal: a durable, append-only log shared by many writers. Appends from all
// streams fill a ring of in-memory chunks; one device write makes a whole chunk
// durable. Durability is published in LSN order: Durable() >= x means every
// byte below x is on disk. This is the only public header under journal/.
#pragma once

#include "journal/util/file.h"
#include "journal/util/slice.h"
#include "journal/util/status.h"

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>

namespace journal {

// Byte position in the log, monotonic across restarts. LSN differences
// include up to 4 KiB of padding per flush.
using LSN = uint64_t;

enum class Durability {
    // Segment files are opened O_DSYNC; a write is durable when pwrite
    // returns.
    DSync,
    // pwrite, then fdatasync.
    FDataSync,
};

struct Config {
    // Directory holding the segment files. Created if missing.
    std::string Path;
    FileSystem FS = DefaultFileSystem();

    // Fixed for the life of a log directory; Open returns Invalid on a
    // mismatch.
    uint64_t SegmentSize{1ull << 30};
    // Largest single device write. Multiple of 4096, >= 64 KiB. Fixed for the
    // life of a log directory: chunk placement at a segment's end depends on it.
    uint32_t ChunkSize{8u << 20};
    // Appends stall only when every chunk is sealed or in flight.
    uint32_t NumChunks{8};
    // Flusher threads and max concurrent chunk writes. Clamped to
    // NumChunks - 1.
    uint32_t NumFlushers{4};
    bool UseDirectIO{true};
    journal::Durability Durability{journal::Durability::DSync};

    // Flushers hold a chunk open this long so concurrent commits share one
    // write. WaitDurable never waits for this window.
    std::chrono::microseconds MinFlushInterval{200};
    // Flushers do not seal below this size until 8x MinFlushInterval passes.
    uint32_t MinFlushBytes{64 * 1024};
    // Reclaimed segments kept for reuse (0 disables). A reused file's extents
    // are already written, which keeps syncs cheap.
    uint32_t MaxRecycledSegments{64};
    // Zero-fill new segments in the background so no commit pays for
    // unwritten-extent conversion.
    bool PrewriteSegments{true};

    // Open without writing anything: no tail repair, no background threads,
    // and the directory must exist. Readers stop at the recovered tail.
    // Append, AppendWith, Rotate and Trim return Status::ReadOnly.
    bool ReadOnly{false};
};

// Why the recovery scan in Open stopped. Each is a normal end of log after a
// crash, not an error.
enum class RecoveryStop {
    EmptyLog,
    // Only zeros past the last chunk: never written.
    Unwritten,
    // Header LSN does not match its position: left by a recycled segment or
    // an earlier life of this log.
    StaleBytes,
    // Checksum mismatch: a write torn by the crash.
    TornRecord,
    // Valid record from an earlier epoch, written ahead of a hole before a
    // previous crash. See RecordHeader::Epoch.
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
    // Flush path timings, microseconds.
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

// One writer's handle on the journal. Thread-safe. Destroying it frees the id
// for reuse; its records stay until Journal::Trim passes them.
class Stream {
public:
    ~Stream();
    Stream(const Stream&) = delete;
    Stream& operator=(const Stream&) = delete;

    // Appends one record and returns the LSN just past it. Records larger
    // than a chunk are split into fragments; a crash between fragments drops
    // the whole record. Blocks only when every chunk is busy; fails only once
    // the log has failed.
    Status Append(Slice payload, LSN& end);

    // Runs once with the outcome of a durable append: OK, the log's write
    // error, or Cancelled if the log is destroyed first.
    using DurableCallback = std::function<void(Status)>;

    // Append that calls onDurable once the record is durable, so a thread
    // can keep many commits in flight without waiting. Durability is in LSN
    // order, so a callback on a commit's last record covers the whole
    // commit. onDurable is not called if Append returns an error. It runs on
    // a flusher thread: it must be short and must not call the log.
    Status Append(Slice payload, LSN& end, DurableCallback onDurable);

    // Fills one fragment in place: `lsn` is the fragment header's LSN,
    // `offset` its position in the payload, `dst` exactly `len` writable
    // bytes (not zeroed).
    using FillFn = std::function<Status(
            LSN lsn, size_t offset, char* dst, size_t len)>;

    // Append of `size` bytes produced in place by `fill`, called once per
    // fragment in order on this thread. `fill` must be short (it holds back
    // the flush), must not throw, and must not call the log. If it fails, the
    // span becomes padding readers skip, and its status is returned; the log
    // is not failed.
    Status AppendWith(size_t size, const FillFn& fill, LSN& end);
    // AppendWith with a durability callback, as for Append.
    Status AppendWith(size_t size,
                      const FillFn& fill,
                      LSN& end,
                      DurableCallback onDurable);

    // End of this stream's last appended record (0 if none since open).
    LSN Tail() const;

    // Returns once Durable() >= lsn, writing the chunk inline if no flush is
    // running. May run other NotifyDurable callbacks on this thread. After a
    // write error the log is failed for good and this returns that error.
    Status WaitDurable(LSN lsn) const;

private:
    friend class Journal;
    Stream(std::shared_ptr<Journal> log,
           std::unique_ptr<detail::StreamEntry> entry);

    // A Stream keeps its log alive.
    std::shared_ptr<Journal> log;
    std::unique_ptr<detail::StreamEntry> entry;
};

// Cursor over all streams' records, fragments reassembled, in order of End().
// Never changes log state; safe alongside appends. Keeps the log alive.
class Reader {
public:
    ~Reader();
    Reader(const Reader&) = delete;
    Reader& operator=(const Reader&) = delete;

    bool Valid() const;
    void Next();
    // LSN of the record's first fragment.
    LSN Begin() const;
    // LSN just past the record.
    LSN End() const;
    // Where a new reader must start to miss nothing this one has not yielded.
    // Fragments interleave, so this can be below End(). To resume, open
    // NewReader(ResumeFrom()) and skip records with End() <= the last End()
    // consumed (the current record counts as consumed).
    LSN ResumeFrom() const;
    // Valid until Next().
    Slice Payload() const;
    uint32_t StreamId() const;

    // Once !Valid(): OK at the bound, NotFound if records were reclaimed
    // while reading, Corruption if bytes below Durable() are bad, or an IO
    // error.
    Status GetStatus() const;

private:
    friend class Journal;
    struct Impl;
    explicit Reader(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl;
};

class Journal : public std::enable_shared_from_this<Journal> {
public:
    // Recovers the log in config.Path, starts a new epoch and the background
    // threads.
    static Status Open(Config config, std::shared_ptr<Journal>& out);

    // Writes out everything appended, then joins the threads. If the last
    // reference drops inside a NotifyDurable callback, teardown finishes on a
    // detached thread.
    ~Journal();
    Journal(const Journal&) = delete;
    Journal& operator=(const Journal&) = delete;

    // Ids are not persisted but are stored in records, so the same id replays
    // the same records after restart. Invalid if `id` is already open or is
    // the reserved ~0u.
    Status OpenStream(uint32_t id, std::unique_ptr<Stream>& out);

    // Reader over records with begin >= from, bounded by the current
    // Durable(). `from` must be a record boundary (an End(), or Start()).
    // NotFound if from < Start(); Invalid if not a boundary or past Durable().
    Status NewReader(LSN from, std::unique_ptr<Reader>& out) const;

    // Ends the current segment early. Appends starting after this returns get
    // LSN >= newSegmentStart, so Trim(newSegmentStart) reclaims the old
    // segment once the end marker is durable. No-op if the segment is empty.
    // Blocks only for backpressure; fails only once the log has failed.
    Status Rotate(LSN& newSegmentStart);

    // Releases everything below keepFrom; with many streams, pass the minimum
    // of their checkpoints. Segments are reclaimed in the background, so
    // Start() may lag. Lower values are ignored. Not persisted.
    Status Trim(LSN keepFrom);

    // Durable() - max(keepFrom, Start()). Trim is not persisted, so after a
    // restart this counts from Start() until the caller trims again.
    uint64_t RetainedBytes() const;

    // Everything below this LSN is durable.
    LSN Durable() const;
    // Oldest LSN still on disk.
    LSN Start() const;

    // Runs fn exactly once: OK once Durable() >= lsn, the write error if the
    // log fails first, or Cancelled if the log is destroyed first. Runs inline
    // if already durable, else on whichever thread publishes or registers
    // later; callbacks may run concurrently and unordered.
    //
    // fn may run on a WaitDurable/NotifyDurable caller's thread, so do not
    // call those holding a lock fn takes. fn must be short and must not wait
    // on the log: it may be on the only flusher. Unlike WaitDurable this does
    // not force a flush; to acknowledge a commit, pass a callback to
    // Stream::Append, which does.
    void NotifyDurable(LSN lsn, std::function<void(Status)> fn);

    Stats GetStats() const;

private:
    friend class Stream;
    struct Impl;
    explicit Journal(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl;
};

} // namespace journal
