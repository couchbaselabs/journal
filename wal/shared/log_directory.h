// LogDirectory: everything the log keeps on disk. Internal.
//
// Owns the segment files (create, prewrite, recycle, reclaim), the manifest,
// the background maintenance thread, and the record scanner used both by
// recovery and by StreamReader. All file IO goes through
// SharedLogConfig::FS.
//
// Directory contents:
//   <16 hex digits>.wal     live segment, id = LSN / SegmentSize
//   recycle-<n>.wal         reclaimed segment parked for reuse
//   prepare-<n>.wal         segment being built; removed by Open
//   MANIFEST                stream registry and epoch (format.h)
//   MANIFEST.tmp            in-progress manifest; ignored and removed by Open
//
// Invariants:
//  - Live segment ids form one contiguous run [startSeg, ...]. Reclaim only
//    removes from the front.
//  - A segment is reclaimed only after a manifest whose keepFrom values
//    justify it is durable, so a restart never finds a stream pinning a
//    segment that is gone.
//  - A segment's header is durable, under its final name, before any chunk
//    is written into it. A crash mid-creation leaves only a prepare-* file.
//  - Metadata work (rename, fallocate, prewrite, directory fsync) runs on the
//    maintenance thread. Write() does it inline only when the thread fell
//    behind, which costs latency, never correctness.
#pragma once

#include "wal/shared/format.h"

#include <cstdint>
#include <memory>

namespace magma::shared_log {

class LogDirectory {
public:
    struct Recovery {
        // End of the last valid record; the ring starts at
        // Geometry::NextChunkBase(tail).
        LSN tail{0};
        RecoveryStop stop{RecoveryStop::EmptyLog};
        // Loaded registry. Its epoch is max(manifest, highest scanned) + 1,
        // already persisted.
        Manifest manifest;
    };

    // Creates the directory if needed, validates segment headers against
    // the config, scans for the tail, and bumps and persists the epoch.
    static Status Open(const SharedLogConfig& config,
                       std::unique_ptr<LogDirectory>& out,
                       Recovery& recovery);

    // Closes files. Callers must not be inside Write.
    ~LogDirectory();
    LogDirectory(const LogDirectory&) = delete;
    LogDirectory& operator=(const LogDirectory&) = delete;

    // Writes bytes at lsn and returns once they are durable per
    // config.Durability. bytes: BlockSize multiple, aligned, within one
    // segment. Safe to call concurrently for disjoint ranges.
    Status Write(LSN lsn, Slice bytes);

    // Atomically and durably replaces the manifest (tmp, fsync, rename,
    // directory fsync). The epoch is the directory's; the caller's is
    // ignored.
    Status SaveManifest(const Manifest& manifest);

    // Oldest LSN that may still hold a record on disk.
    LSN Start() const;

    void AddStats(SharedLogStats& stats) const;

private:
    struct Impl; // segment fd table, recycle pool, maintenance thread
    explicit LogDirectory(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl;
};

} // namespace magma::shared_log
