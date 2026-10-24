#include "wal/shared/format.h"

#include "wal/shared/crc32c.h"

#include <algorithm>
#include <cstring>

namespace magma::shared_log {

namespace {

bool allZero(const std::byte* p, size_t n) {
    return std::all_of(p, p + n, [](std::byte b) { return b == std::byte{0}; });
}

uint32_t recordCrc(const RecordHeader& header, Slice payload) {
    RecordHeader h = header;
    h.Crc = 0;
    uint32_t c = Crc32c(0, &h, sizeof(h));
    if (payload.Len()) {
        c = Crc32c(c, payload.Data(), payload.Len());
    }
    return c;
}

uint32_t segmentHeaderCrc(const SegmentHeader& header) {
    return Crc32c(0, &header, sizeof(header) - sizeof(header.Crc));
}

} // namespace

LSN Geometry::NextChunkBase(LSN end) const {
    LSN base = AlignUp(end, BlockSize);
    LSN segStart = SegmentStart(SegmentOf(base));
    if (base < segStart + SegmentHeaderSize) {
        base = segStart + SegmentHeaderSize;
    }
    if (segStart + segmentSize - base < chunkSize) {
        base = segStart + segmentSize + SegmentHeaderSize;
    }
    return base;
}

void EncodeRecord(std::byte* dst,
                  LSN lsn,
                  uint32_t streamId,
                  uint32_t txnSeq,
                  uint16_t flags,
                  uint32_t epoch,
                  Slice payload) {
    RecordHeader h{};
    h.Len = static_cast<uint32_t>(payload.Len());
    h.Lsn = lsn;
    h.StreamId = streamId;
    h.TxnSeq = txnSeq;
    h.Flags = flags;
    h.Type = 0;
    h.Epoch = epoch;
    h.Crc = recordCrc(h, payload);

    memcpy(dst, &h, RecordHeaderSize);
    if (payload.Len()) {
        memcpy(dst + RecordHeaderSize, payload.Data(), payload.Len());
    }
    const uint64_t used = RecordHeaderSize + payload.Len();
    const uint64_t size = RecordSize(h.Len);
    if (size > used) {
        memset(dst + used, 0, size - used);
    }
}

RecordCheck CheckRecord(const std::byte* p,
                        size_t avail,
                        LSN pos,
                        uint32_t minEpoch,
                        ParsedRecord& out,
                        RecoveryStop& stop) {
    const bool aligned = pos % BlockSize == 0;
    if (aligned && avail < BlockSize) {
        return RecordCheck::NeedMore;
    }

    RecordHeader h{};
    bool isRecord = false;
    if (avail >= RecordHeaderSize) {
        memcpy(&h, p, RecordHeaderSize);
        isRecord = h.Lsn == pos;
    }

    if (!isRecord) {
        if (!aligned) {
            const size_t gap = AlignUp(pos, BlockSize) - pos;
            if (allZero(p, std::min(gap, avail))) {
                out.size = gap;
                return RecordCheck::Padding;
            }
            stop = RecoveryStop::TornRecord;
            return RecordCheck::Stop;
        }
        stop = allZero(p, BlockSize) ? RecoveryStop::Unwritten
                                     : RecoveryStop::StaleBytes;
        return RecordCheck::Stop;
    }

    const uint64_t size = RecordSize(h.Len);
    if (size > avail) {
        return RecordCheck::NeedMore;
    }
    Slice payload(reinterpret_cast<const char*>(p + RecordHeaderSize), h.Len);
    if (recordCrc(h, payload) != h.Crc) {
        stop = RecoveryStop::TornRecord;
        return RecordCheck::Stop;
    }
    if (h.Epoch < minEpoch) {
        stop = RecoveryStop::OlderEpoch;
        return RecordCheck::Stop;
    }
    out.header = h;
    out.payload = payload;
    out.size = size;
    return RecordCheck::Valid;
}

SegmentHeader MakeSegmentHeader(uint64_t segmentId,
                                const Geometry& geometry,
                                uint32_t epoch,
                                uint64_t nowUs) {
    SegmentHeader h{};
    h.Magic = SegmentMagic;
    h.SegmentId = segmentId;
    h.SegmentSize = geometry.segmentSize;
    h.ChunkSize = geometry.chunkSize;
    h.Epoch = epoch;
    h.CreateTimeUs = nowUs;
    h.Crc = segmentHeaderCrc(h);
    return h;
}

void SetSegmentEpoch(SegmentHeader& header, uint32_t epoch) {
    header.Epoch = epoch;
    header.Crc = segmentHeaderCrc(header);
}

Status CheckSegmentHeader(const SegmentHeader& header,
                          uint64_t segmentId,
                          const Geometry& expected) {
    if (header.Magic != SegmentMagic) {
        if ((header.Magic & ~0xffffull) == SegmentMagicFamily) {
            return Status(Status::Invalid,
                          "segment header: format version " +
                                  std::to_string(header.Magic & 0xffff) +
                                  " is not " +
                                  std::to_string(SegmentFormatVersion));
        }
        return Status(Status::Corruption, "segment header: bad magic");
    }
    if (segmentHeaderCrc(header) != header.Crc) {
        return Status(Status::Corruption, "segment header: bad crc");
    }
    if (header.SegmentId != segmentId) {
        return Status(Status::Corruption,
                      "segment header: id " + std::to_string(header.SegmentId) +
                              " in file " + std::to_string(segmentId));
    }
    if (header.SegmentSize != expected.segmentSize ||
        header.ChunkSize != expected.chunkSize) {
        return Status(Status::Invalid,
                      "segment geometry " + std::to_string(header.SegmentSize) +
                              "/" + std::to_string(header.ChunkSize) +
                              " differs from configured " +
                              std::to_string(expected.segmentSize) + "/" +
                              std::to_string(expected.chunkSize));
    }
    return Status::OK();
}

} // namespace magma::shared_log
