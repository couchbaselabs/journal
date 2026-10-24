// On-disk format of the shared log. Internal.
//
// Pure data and pure functions: no IO, no threads. Both the writer (ChunkRing)
// and the reader (LogDirectory's scanner) derive placement and validity from
// this file and nowhere else.
//
// Byte-compatible with shwal v1 segments: same magic, same 32-byte record
// header, same placement rule. The one change is that the header's former
// `reserved` word now carries Epoch; shwal v1 wrote 0 there, which reads as
// epoch 0 and is accepted.
#pragma once

#include "include/libmagma/slice.h"
#include "include/libmagma/status.h"
#include "wal/shared/shared_log.h"

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace magma::shared_log {

inline constexpr uint32_t SegmentHeaderSize = 4096;
// Chunk write and O_DIRECT alignment, and the unit of inter-chunk padding.
inline constexpr uint32_t BlockSize = 4096;
inline constexpr uint32_t RecordAlign = 8;
inline constexpr uint64_t SegmentMagic = 0x4c41575748530001ull; // "SHWWAL" v1
inline constexpr LSN InvalidLSN = ~0ull;

inline constexpr uint64_t AlignUp(uint64_t v, uint64_t a) {
    return (v + a - 1) & ~(a - 1);
}

enum RecordFlags : uint16_t {
    FirstFragment = 1u << 0,
    LastFragment = 1u << 1,
    // An empty record closing a chunk whose records end exactly on a block
    // boundary short of its capacity. Recovery could not otherwise tell
    // that end from a chunk torn at the same block. shwal v1 reserved the
    // bit and never wrote it; 1 << 3 (stream registration) stays unused.
    Pad = 1u << 2,
};

// StreamId of a Pad record. No stream is ever given this id.
inline constexpr uint32_t PadStreamId = ~0u;

#pragma pack(push, 1)
struct RecordHeader {
    uint32_t Crc; // crc32c over this header with Crc = 0, then the payload
    uint32_t Len; // payload bytes
    // Must equal the record's own position. This one rule rejects stale
    // bytes from recycled segments and from earlier lives of the log.
    uint64_t Lsn;
    uint32_t StreamId;
    // Per-stream counter; fragments of one logical record share it.
    uint32_t TxnSeq;
    uint16_t Flags;
    uint16_t Type; // always 0
    // Incremented and persisted (manifest) by every Open before the first
    // write. Must not decrease along the log: a chunk that a previous life
    // wrote ahead of a hole would otherwise reappear once this life's writes
    // fill the hole. See RecoveryStop::OlderEpoch.
    uint32_t Epoch;
};

struct SegmentHeader {
    uint64_t Magic;
    uint64_t SegmentId;
    uint64_t SegmentSize;
    uint32_t ChunkSize;
    uint32_t Reserved;
    uint64_t CreateTimeUs;
    uint32_t Crc; // crc32c over the preceding fields
};
#pragma pack(pop)

static_assert(sizeof(RecordHeader) == 32);
static_assert(sizeof(SegmentHeader) == 44);
inline constexpr uint32_t RecordHeaderSize = sizeof(RecordHeader);

// Bytes a record with `payloadLen` occupies, header and alignment included.
inline constexpr uint64_t RecordSize(uint32_t payloadLen) {
    return AlignUp(RecordHeaderSize + uint64_t(payloadLen), RecordAlign);
}

// Placement of chunks in LSN space. The single source of truth for "where
// can the next chunk start", used by the ring to place chunks and by the
// scanner to recognise the unused end of a segment.
struct Geometry {
    uint64_t segmentSize;
    uint32_t chunkSize;

    // First LSN of the chunk that follows one ending at `end`: rounded up to
    // BlockSize, past the segment header, and moved to the next segment when
    // a whole chunk would not fit. A chunk never straddles segments.
    LSN NextChunkBase(LSN end) const;

    uint64_t SegmentOf(LSN lsn) const {
        return lsn / segmentSize;
    }
    uint64_t OffsetInSegment(LSN lsn) const {
        return lsn % segmentSize;
    }
    LSN SegmentStart(uint64_t segmentId) const {
        return segmentId * segmentSize;
    }

    // Largest payload of one physical record. Bigger logical records are
    // fragmented by Stream::Append.
    uint32_t MaxFragmentPayload() const {
        return chunkSize - RecordHeaderSize - BlockSize;
    }
};

// Writes header, payload and zero alignment padding at dst.
// dst must have RecordSize(payload.Len()) bytes.
void EncodeRecord(std::byte* dst,
                  LSN lsn,
                  uint32_t streamId,
                  uint32_t txnSeq,
                  uint16_t flags,
                  uint32_t epoch,
                  Slice payload);

enum class RecordCheck {
    Valid,
    // The record extends past `avail`; read more and retry.
    NeedMore,
    // Zero bytes from `pos` up to the next BlockSize boundary: chunk padding.
    // `out.size` is the number of bytes to skip.
    Padding,
    // Anything else ends the log; the RecoveryStop says why.
    Stop,
};

struct ParsedRecord {
    RecordHeader header;
    Slice payload;
    uint64_t size; // RecordSize(header.Len), or the padding length
};

// Classifies the bytes at p, which sit at log position pos. Pure.
// minEpoch is the highest epoch of the records before pos.
//
// `avail` must reach the next BlockSize boundary past pos, or the end of
// the segment, whichever comes first; the scanner's window guarantees it.
// Call only at positions inside a segment where a chunk may continue: the
// scanner applies Geometry::NextChunkBase for the unused end of a segment.
RecordCheck CheckRecord(const std::byte* p,
                        size_t avail,
                        LSN pos,
                        uint32_t minEpoch,
                        ParsedRecord& out,
                        RecoveryStop& stop);

SegmentHeader MakeSegmentHeader(uint64_t segmentId,
                                const Geometry& geometry,
                                uint64_t nowUs);
// Corruption on bad magic, crc or id; Invalid when its geometry differs from
// `expected` (SegmentSize or ChunkSize changed across restarts).
Status CheckSegmentHeader(const SegmentHeader& header,
                          uint64_t segmentId,
                          const Geometry& expected);

// Durable registry of streams plus the epoch. Replaces shwal's streams.txt,
// which was written but never read back, so stream ids were reassigned by
// registration order on every restart.
struct ManifestStream {
    uint32_t id;
    std::string name;
    LSN keepFrom; // last persisted Trim point; never ahead of the live one
};

struct Manifest {
    uint32_t epoch{0};
    uint32_t nextStreamId{0}; // ids are never reused
    std::vector<ManifestStream> streams;
    // Not persisted. Orders snapshots taken by the writer: a reclaim queued
    // on the maintenance thread must not overwrite a newer registration.
    uint64_t version{0};
};

// Text, one stream per line, crc32c trailer: small, rewritten rarely, and
// readable with cat when debugging a deployment. Names may not contain a
// newline.
std::string EncodeManifest(const Manifest& manifest);
Status DecodeManifest(Slice bytes, Manifest& out);

} // namespace magma::shared_log
