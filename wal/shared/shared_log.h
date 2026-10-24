// SharedLog: one write-ahead log shared by many magma instances in a process.
//
// Each instance owns a Stream. Appends from every stream land in one ring of
// in-memory chunks with a single atomic reservation, and one device write
// makes every append in that chunk durable (group commit). Durability is
// published strictly in LSN order, so Durable() >= x means every byte below x
// is on disk.
//
// This is the only header callers include. Everything under wal/shared/
// other than this file is internal.
#pragma once

#include "include/libmagma/file.h"
#include "include/libmagma/slice.h"
#include "include/libmagma/status.h"

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

namespace magma {

// Byte position in the log's single address space. Monotonic across
// restarts. The difference of two LSNs is a byte count (including up to
// 4 KiB of padding per flush).
using LSN = uint64_t;

enum class WALDurability {
    // Segment files are opened O_DSYNC (with O_DIRECT when UseDirectIO), so
    // each chunk write is durable when pwrite returns. On Linux this is the
    // same kernel path as pwritev2(RWF_DSYNC): FUA where the device has it,
    // otherwise an internal cache flush. The kernel cannot refuse it, so
    // there is no runtime fallback to get wrong.
    DSync,
    // pwrite, then fdatasync. For devices where FUA is slower than a flush.
    FDataSync,
};

struct SharedLogConfig {
    // Directory holding segment files and the manifest. Created if missing.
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
    WALDurability Durability{WALDurability::DSync};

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

struct SharedLogStats {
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

} // namespace magma
