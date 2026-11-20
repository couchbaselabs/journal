// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// Segment files, the maintenance thread, and the record scanner used by
// recovery and Reader. Internal. All file IO goes through Config::FS.
//
// Directory contents:
//   <16 hex digits>.wal     live segment, id = LSN / SegmentSize
//   recycle-<n>.wal         reclaimed segment parked for reuse
//   prepare-<n>.wal         segment being built; removed by Open
//
// Invariants:
//  - Live segment ids form one contiguous run [startSeg, ...]. Reclaim only
//    removes from the front.
//  - A segment's header is durable, under its final name, before any chunk
//    is written into it. A crash mid-creation leaves only a prepare-* file.
//  - Metadata work (rename, fallocate, prewrite, directory fsync) runs on the
//    maintenance thread; Write() does it inline only if the thread fell behind.
#pragma once

#include "journal/format.h"

#include <cstdint>
#include <memory>

namespace journal::detail {

// Read-only cursor over the physical records in [from, bound), in LSN order.
// Uses its own handles, so it is safe on a live log when bound <= Durable().
//
// Skips gaps the placement rule allows (chunk padding, a segment's unused end)
// and follows a valid SegmentEnd to the next segment. Anything else ends the
// scan with a RecoveryStop: the tail for recovery, corruption for a reader
// bounded by Durable().
class Scanner {
public:
    ~Scanner();
    Scanner(const Scanner&) = delete;
    Scanner& operator=(const Scanner&) = delete;

    bool Valid() const;
    void Next();
    // The record under the cursor. Payload is valid until Next().
    const RecordHeader& Header() const;
    Slice Payload() const;
    LSN Begin() const;
    LSN End() const;

    // Non-OK after an IO error or a corrupt segment header; the scan ends.
    Status GetStatus() const;
    // End of the last valid record seen; `from` if none.
    LSN Tail() const;
    // The scan ended at `bound` with everything below it intact.
    bool ReachedBound() const;
    // Why the scan ended, when it ended early. EmptyLog if no segment held
    // the start position.
    RecoveryStop Stop() const;
    uint32_t MaxEpoch() const;
    // Where the next chunk goes: Geometry::NextChunkBase(Tail()), except
    // right after a SegmentEnd marker, where it is the next segment's first
    // record position.
    LSN NextBase() const;

private:
    friend class LogDirectory;
    struct Impl;
    explicit Scanner(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl;
};

class LogDirectory {
public:
    struct Recovery {
        // End of the last valid record.
        LSN tail{0};
        // Where the ring starts: Geometry::NextChunkBase(tail), or the next
        // segment's first record position when the log ends at a SegmentEnd
        // marker.
        LSN next{0};
        RecoveryStop stop{RecoveryStop::EmptyLog};
        // This life's epoch: one more than the highest in any segment header
        // or record. Stamped into the tail segment's header before Open
        // returns, and into every other segment before its first write.
        uint32_t epoch{0};
    };

    // Validates segment headers against the config, scans for the tail, zeroes
    // the rest of the tail's block (torn leftovers would read as a torn record
    // ahead of new data), and picks the new epoch.
    static Status Open(const Config& config,
                       std::unique_ptr<LogDirectory>& out,
                       Recovery& recovery);

    // Stops the maintenance thread (abandoning a queued reclaim) and closes
    // files. Callers must not be inside Write.
    ~LogDirectory();
    LogDirectory(const LogDirectory&) = delete;
    LogDirectory& operator=(const LogDirectory&) = delete;

    // Returns once bytes are durable per config.Durability. bytes: BlockSize
    // multiple, aligned, within one segment. Safe concurrently for disjoint
    // ranges.
    Status Write(LSN lsn, Slice bytes);

    // Makes sure segment `id` exists with this life's epoch and an open write
    // handle, building it inline (not prewritten) if the maintenance thread
    // has not. Waits for a build already in progress.
    Status EnsureSegment(uint64_t id);

    // Asynchronously reclaims every segment wholly below keepFrom (park for
    // reuse up to MaxRecycledSegments, else unlink). Failures are counted
    // and retried by the next call. A newer request replaces a queued one.
    void Reclaim(LSN keepFrom);

    // Positions a cursor at `from`, which must be a record boundary or a
    // segment's first record position, bounded by `bound` (InvalidLSN for
    // no bound).
    std::unique_ptr<Scanner> Scan(LSN from, LSN bound) const;

    // Oldest LSN that may still hold a record on disk.
    LSN Start() const;

    void AddStats(Stats& stats) const;

private:
    struct Impl;
    explicit LogDirectory(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl;
};

} // namespace journal::detail
