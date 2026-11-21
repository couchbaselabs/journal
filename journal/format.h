// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// On-disk format of the journal. Internal; pure, no IO. The writer and the
// scanner derive placement and validity from here and nowhere else.
#pragma once

#include "journal/util/slice.h"
#include "journal/util/status.h"
#include "journal/journal.h"

#include <cstddef>
#include <cstdint>

namespace journal::detail {

inline constexpr uint32_t SegmentHeaderSize = 4096;
// Chunk write and O_DIRECT alignment, and the unit of inter-chunk padding.
inline constexpr uint32_t BlockSize = 4096;
inline constexpr uint32_t RecordAlign = 8;
// The low 16 bits are the format version; the rest identify the family.
inline constexpr uint64_t SegmentMagicFamily = 0x4c41575748530000ull;
inline constexpr uint64_t SegmentFormatVersion = 2;
inline constexpr uint64_t SegmentMagic =
        SegmentMagicFamily | SegmentFormatVersion;
inline constexpr LSN InvalidLSN = ~0ull;

inline constexpr uint64_t AlignUp(uint64_t v, uint64_t a) {
    return (v + a - 1) & ~(a - 1);
}

enum RecordFlags : uint16_t {
    FirstFragment = 1u << 0,
    LastFragment = 1u << 1,
    // Closes a chunk whose records end on a block boundary short of its
    // capacity, which recovery could not otherwise tell from a tear there.
    // A Pad with a payload is an aborted append (see AbortRecord).
    Pad = 1u << 2,
    // Last record of a segment ended early by Journal::Rotate (StreamId
    // PadStreamId, no payload); the log continues at the next segment's first
    // record position. A torn or older-epoch marker ends the log like any
    // other bad record.
    SegmentEnd = 1u << 3,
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
    // One more than every epoch on disk at Open. Must not decrease along the
    // log, or a chunk an earlier life wrote past a hole would reappear once
    // this life fills the hole. See RecoveryStop::OlderEpoch.
    uint32_t Epoch;
};

struct SegmentHeader {
    uint64_t Magic;
    uint64_t SegmentId;
    uint64_t SegmentSize;
    uint32_t ChunkSize;
    // Highest epoch of any life that wrote into this segment, durable before
    // that life's first write here, so the next Open picks an epoch above any
    // stale chunk past a hole.
    uint32_t Epoch;
    uint64_t CreateTimeUs;
    uint32_t Crc; // crc32c over the preceding fields
};
#pragma pack(pop)

static_assert(sizeof(RecordHeader) == 32);

inline bool IsSegmentEnd(const RecordHeader& h) {
    return (h.Flags & SegmentEnd) && h.StreamId == PadStreamId && h.Len == 0;
}
static_assert(sizeof(SegmentHeader) == 44);
inline constexpr uint32_t RecordHeaderSize = sizeof(RecordHeader);

inline constexpr uint64_t RecordSize(uint32_t payloadLen) {
    return AlignUp(RecordHeaderSize + uint64_t(payloadLen), RecordAlign);
}

// Chunk placement in LSN space, shared by the ring and the scanner.
struct Geometry {
    uint64_t segmentSize;
    uint32_t chunkSize;

    // First LSN of the chunk that follows one ending at `end`: rounded up to
    // BlockSize, past the segment header, and moved to the next segment when
    // a whole chunk would not fit. A chunk never straddles segments.
    LSN NextChunkBase(LSN end) const;

    // First record position of the segment after the one holding `lsn`.
    LSN NextSegmentBase(LSN lsn) const {
        return SegmentStart(SegmentOf(lsn) + 1) + SegmentHeaderSize;
    }

    uint64_t SegmentOf(LSN lsn) const {
        return lsn / segmentSize;
    }
    uint64_t OffsetInSegment(LSN lsn) const {
        return lsn % segmentSize;
    }
    LSN SegmentStart(uint64_t segmentId) const {
        return segmentId * segmentSize;
    }

    // Larger logical records are fragmented by Stream::Append.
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

// Writes the header for `len` payload bytes already at dst + RecordHeaderSize
// and zeroes the alignment padding. dst must have RecordSize(len) bytes.
void FinishRecord(std::byte* dst,
                  LSN lsn,
                  uint32_t streamId,
                  uint32_t txnSeq,
                  uint16_t flags,
                  uint32_t epoch,
                  uint32_t len);

// Rewrites a record whose fill failed as a Pad of the same span: payload is
// the stream id then zeros, TxnSeq is kept. Readers drop the fragments of that
// record already assembled. dst must have RecordSize(len) bytes.
void AbortRecord(std::byte* dst,
                 LSN lsn,
                 uint32_t streamId,
                 uint32_t txnSeq,
                 uint32_t epoch,
                 uint32_t len);

// The stream id an abort pad names, or false when `header` and `payload`
// are not an abort pad (an empty pad, or a data record).
bool ParseAbort(const RecordHeader& header, Slice payload, uint32_t& streamId);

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

// Classifies the bytes at p, at log position pos; minEpoch is the highest
// epoch before pos. `avail` must reach the next BlockSize boundary or the
// segment end, whichever is first. Call only where a chunk may continue; the
// caller handles a segment's unused end via Geometry::NextChunkBase.
RecordCheck CheckRecord(const std::byte* p,
                        size_t avail,
                        LSN pos,
                        uint32_t minEpoch,
                        ParsedRecord& out,
                        RecoveryStop& stop);

SegmentHeader MakeSegmentHeader(uint64_t segmentId,
                                const Geometry& geometry,
                                uint32_t epoch,
                                uint64_t nowUs);
// Raises the header's epoch and refreshes its crc.
void SetSegmentEpoch(SegmentHeader& header, uint32_t epoch);
// Corruption on bad magic, crc or id; Invalid on another format version or a
// geometry that differs from `expected`.
Status CheckSegmentHeader(const SegmentHeader& header,
                          uint64_t segmentId,
                          const Geometry& expected);

} // namespace journal::detail
