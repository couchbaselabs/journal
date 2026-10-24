#include "wal/shared/format.h"

#include "wal/shared/crc32c.h"

#include <algorithm>
#include <charconv>
#include <cstring>
#include <sstream>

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
                                uint64_t nowUs) {
    SegmentHeader h{};
    h.Magic = SegmentMagic;
    h.SegmentId = segmentId;
    h.SegmentSize = geometry.segmentSize;
    h.ChunkSize = geometry.chunkSize;
    h.CreateTimeUs = nowUs;
    h.Crc = segmentHeaderCrc(h);
    return h;
}

Status CheckSegmentHeader(const SegmentHeader& header,
                          uint64_t segmentId,
                          const Geometry& expected) {
    if (header.Magic != SegmentMagic) {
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

namespace {
constexpr const char* ManifestVersionLine = "shared_log manifest 1";
}

std::string EncodeManifest(const Manifest& manifest) {
    std::ostringstream out;
    out << ManifestVersionLine << '\n';
    out << "epoch " << manifest.epoch << '\n';
    out << "next " << manifest.nextStreamId << '\n';
    for (const auto& s : manifest.streams) {
        out << "stream " << s.id << ' ' << s.keepFrom << ' ' << s.name << '\n';
    }
    std::string body = out.str();
    std::ostringstream trailer;
    trailer << "crc " << std::hex << Crc32c(0, body.data(), body.size())
            << '\n';
    return body + trailer.str();
}

Status DecodeManifest(Slice bytes, Manifest& out) {
    const Status bad(Status::Corruption, "manifest: malformed");
    std::string_view text(bytes.Data(), bytes.Len());
    const size_t crcLine = text.rfind("crc ");
    if (crcLine == std::string_view::npos ||
        (crcLine != 0 && text[crcLine - 1] != '\n')) {
        return bad;
    }
    const std::string_view hex = text.substr(crcLine + 4);
    uint32_t expected = 0;
    const auto [ptr, ec] =
            std::from_chars(hex.data(), hex.data() + hex.size(), expected, 16);
    if (ec != std::errc() || (ptr != hex.data() + hex.size() && *ptr != '\n')) {
        return bad;
    }
    if (Crc32c(0, text.data(), crcLine) != expected) {
        return Status(Status::Corruption, "manifest: bad crc");
    }

    Manifest m;
    std::istringstream in(std::string(text.substr(0, crcLine)));
    std::string line;
    if (!std::getline(in, line) || line != ManifestVersionLine) {
        return bad;
    }
    while (std::getline(in, line)) {
        std::istringstream fields(line);
        std::string key;
        fields >> key;
        if (key == "epoch") {
            fields >> m.epoch;
        } else if (key == "next") {
            fields >> m.nextStreamId;
        } else if (key == "stream") {
            ManifestStream s;
            fields >> s.id >> s.keepFrom;
            std::getline(fields, s.name);
            if (!s.name.empty() && s.name[0] == ' ') {
                s.name.erase(0, 1);
            }
            m.streams.push_back(std::move(s));
        } else {
            return bad;
        }
        if (fields.fail()) {
            return bad;
        }
    }
    out = std::move(m);
    return Status::OK();
}

} // namespace magma::shared_log
