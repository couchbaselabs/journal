#include "wal/shared/log_directory.h"

#include "wal/shared/chunk_ring.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <map>
#include <mutex>
#include <vector>

namespace magma::shared_log {

namespace {

using Clock = std::chrono::steady_clock;

constexpr const char* ManifestName = "MANIFEST";
constexpr const char* ManifestTmpName = "MANIFEST.tmp";
constexpr size_t PrewriteBufferSize = 4u << 20;

uint64_t usSince(Clock::time_point t0) {
    return std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() -
                                                                 t0)
            .count();
}

void bump(std::atomic<uint64_t>& max,
          std::atomic<uint64_t>& total,
          uint64_t v) {
    total.fetch_add(v, std::memory_order_relaxed);
    uint64_t cur = max.load(std::memory_order_relaxed);
    while (v > cur &&
           !max.compare_exchange_weak(cur, v, std::memory_order_relaxed)) {
    }
}

// Block-aligned scratch buffer, zero filled, usable with O_DIRECT.
struct AlignedBuffer {
    explicit AlignedBuffer(size_t n) : size(n) {
        void* p = nullptr;
        if (posix_memalign(&p, BlockSize, n) != 0) {
            throw std::bad_alloc();
        }
        memset(p, 0, n);
        data = static_cast<char*>(p);
    }
    ~AlignedBuffer() {
        free(data);
    }
    char* data;
    size_t size;
};

bool parseSegmentName(const std::string& name, uint64_t& id) {
    if (name.size() != 20 || name.compare(16, 4, ".wal") != 0) {
        return false;
    }
    char* end = nullptr;
    id = strtoull(name.substr(0, 16).c_str(), &end, 16);
    return end && *end == '\0';
}

} // namespace

struct LogDirectory::Impl {
    SharedLogConfig config;
    Geometry geometry;
    std::string dir;
    std::unique_ptr<Directory> dirHandle;
    uint32_t epoch{0};

    // Serializes segment creation between Write's slow path and the
    // maintenance thread.
    std::mutex prepareMutex;
    std::mutex filesMutex;
    std::map<uint64_t, std::unique_ptr<File>> files; // write handles
    std::atomic<uint64_t> startSeg{0};

    std::mutex manifestMutex;

    alignas(64) std::atomic<uint64_t> nSegmentsCreated{0};
    std::atomic<uint64_t> nSegmentsRecycled{0};
    std::atomic<uint64_t> nSegmentsReclaimed{0};
    std::atomic<uint64_t> nReclaimErrors{0};
    alignas(64) std::atomic<uint64_t> nChunkWrites{0};
    std::atomic<uint64_t> nWriteBytes{0};
    std::atomic<uint64_t> nSyncs{0};
    alignas(64) std::atomic<uint64_t> writeUsMax{0};
    std::atomic<uint64_t> writeUsTotal{0};
    std::atomic<uint64_t> syncUsMax{0};
    std::atomic<uint64_t> syncUsTotal{0};

    std::string path(const std::string& name) const {
        return dir + "/" + name;
    }
    std::string segmentPath(uint64_t id) const {
        char buf[32];
        snprintf(buf, sizeof(buf), "%016llx.wal", (unsigned long long)id);
        return path(buf);
    }
    std::string preparePath(uint64_t id) const {
        return path("prepare-" + std::to_string(id) + ".wal");
    }

    Status exists(const std::string& p, bool& out) const {
        size_t size = 0;
        Status s = config.FS.MakeFile(p)->Size(&size);
        if (s) {
            out = true;
            return Status::OK();
        }
        if (s.ErrorCode() == Status::NotFound) {
            out = false;
            return Status::OK();
        }
        return s;
    }

    struct Listing {
        std::vector<uint64_t> live; // sorted
        std::vector<std::string> recycle;
        std::vector<std::string> leftovers; // prepare-*, MANIFEST.tmp
        bool manifest{false};
    };
    Status list(Listing& out) const;
    Status validateSegmentHeaders(const std::vector<uint64_t>& live) const;
    Status loadManifest(Manifest& out) const;
    Status saveManifest(const Manifest& manifest);

    // Creates (or adopts) segment `id` and opens its write handle.
    Status prepareSegment(uint64_t id, bool prewrite);
    Status buildSegment(uint64_t id, bool prewrite);
    Status writeHandle(uint64_t id, File*& out);
    int writeFlags() const;
};

Status LogDirectory::Impl::list(Listing& out) const {
    std::error_code ec;
    std::filesystem::directory_iterator it(dir, ec);
    if (ec) {
        return Status(Status::IOError, "list " + dir + ": " + ec.message());
    }
    for (const auto& entry : it) {
        const std::string name = entry.path().filename().string();
        uint64_t id = 0;
        if (parseSegmentName(name, id)) {
            out.live.push_back(id);
        } else if (name.rfind("recycle-", 0) == 0) {
            out.recycle.push_back(entry.path().string());
        } else if (name.rfind("prepare-", 0) == 0 || name == ManifestTmpName) {
            out.leftovers.push_back(entry.path().string());
        } else if (name == ManifestName) {
            out.manifest = true;
        }
    }
    std::sort(out.live.begin(), out.live.end());
    std::sort(out.recycle.begin(), out.recycle.end());
    return Status::OK();
}

Status LogDirectory::Impl::validateSegmentHeaders(
        const std::vector<uint64_t>& live) const {
    AlignedBuffer block(BlockSize);
    for (uint64_t id : live) {
        auto f = config.FS.MakeFile(segmentPath(id));
        Status s = f->Open(File::ReadOnly);
        if (!s) {
            return s;
        }
        size_t n = 0;
        s = f->Read(0, BlockSize, block.data, &n);
        if (!s) {
            return s;
        }
        if (n < sizeof(SegmentHeader)) {
            return Status(Status::Corruption,
                          segmentPath(id) + ": truncated header");
        }
        SegmentHeader h;
        memcpy(&h, block.data, sizeof(h));
        s = CheckSegmentHeader(h, id, geometry);
        if (!s) {
            return Status(s, segmentPath(id));
        }
    }
    return Status::OK();
}

Status LogDirectory::Impl::loadManifest(Manifest& out) const {
    auto f = config.FS.MakeFile(path(ManifestName));
    Status s = f->Open(File::ReadOnly);
    if (!s) {
        return s;
    }
    size_t size = 0;
    s = f->Size(&size);
    if (!s) {
        return s;
    }
    std::string bytes(size, '\0');
    s = f->Read(0, size, bytes.data());
    if (!s) {
        return s;
    }
    return DecodeManifest(bytes, out);
}

Status LogDirectory::Impl::saveManifest(const Manifest& manifest) {
    std::lock_guard<std::mutex> lk(manifestMutex);
    Manifest m = manifest;
    m.epoch = epoch;
    const std::string bytes = EncodeManifest(m);
    auto f = config.FS.MakeFile(path(ManifestTmpName));
    Status s = f->Open(File::ReadWrite | File::Create | File::Trunc);
    if (!s) {
        return s;
    }
    s = f->Write(0, bytes.data(), bytes.size());
    if (s) {
        s = f->Sync();
    }
    Status closed = f->Close();
    if (!s) {
        return s;
    }
    if (!closed) {
        return closed;
    }
    s = config.FS.Rename(path(ManifestTmpName), path(ManifestName));
    if (!s) {
        return s;
    }
    return dirHandle->Sync();
}

int LogDirectory::Impl::writeFlags() const {
    int flags = File::ReadWrite;
    if (config.UseDirectIO) {
        flags |= File::DirectIO;
    }
    if (config.Durability == WALDurability::DSync) {
        flags |= File::DSyncIO;
    }
    return flags;
}

Status LogDirectory::Impl::buildSegment(uint64_t id, bool prewrite) {
    const std::string tmp = preparePath(id);
    auto f = config.FS.MakeFile(tmp);
    Status s = f->Open(File::ReadWrite | File::Create | File::Trunc);
    if (!s) {
        return s;
    }
    s = f->Preallocate(config.SegmentSize);
    if (!s && s.ErrorCode() != Status::Invalid) {
        return s;
    }
    if (prewrite && config.PrewriteSegments) {
        // Convert the extents now, sequentially, so no commit has to:
        // every sync into an unwritten extent is a filesystem journal
        // transaction otherwise.
        AlignedBuffer zeros(PrewriteBufferSize);
        for (uint64_t off = 0; off < config.SegmentSize;
             off += PrewriteBufferSize) {
            const size_t n = std::min<uint64_t>(PrewriteBufferSize,
                                                config.SegmentSize - off);
            s = f->Write(off, zeros.data, n);
            if (!s) {
                return s;
            }
        }
    }
    AlignedBuffer block(BlockSize);
    const auto now = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::system_clock::now().time_since_epoch());
    SegmentHeader h = MakeSegmentHeader(id, geometry, now.count());
    memcpy(block.data, &h, sizeof(h));
    s = f->Write(0, block.data, BlockSize);
    if (s) {
        s = f->Sync();
    }
    Status closed = f->Close();
    if (!s) {
        return s;
    }
    if (!closed) {
        return closed;
    }
    s = config.FS.Rename(tmp, segmentPath(id));
    if (!s) {
        return s;
    }
    s = dirHandle->Sync();
    if (!s) {
        return s;
    }
    nSegmentsCreated.fetch_add(1, std::memory_order_relaxed);
    return Status::OK();
}

Status LogDirectory::Impl::prepareSegment(uint64_t id, bool prewrite) {
    std::lock_guard<std::mutex> lk(prepareMutex);
    {
        std::lock_guard<std::mutex> fl(filesMutex);
        if (files.count(id)) {
            return Status::OK();
        }
    }
    bool present = false;
    Status s = exists(segmentPath(id), present);
    if (!s) {
        return s;
    }
    if (!present) {
        s = buildSegment(id, prewrite);
        if (!s) {
            return s;
        }
    }
    auto f = config.FS.MakeFile(segmentPath(id));
    s = f->Open(writeFlags());
    if (!s) {
        return s;
    }
    std::lock_guard<std::mutex> fl(filesMutex);
    files[id] = std::move(f);
    return Status::OK();
}

Status LogDirectory::Impl::writeHandle(uint64_t id, File*& out) {
    {
        std::lock_guard<std::mutex> fl(filesMutex);
        auto it = files.find(id);
        if (it != files.end()) {
            out = it->second.get();
            return Status::OK();
        }
    }
    Status s = prepareSegment(id, false);
    if (!s) {
        return s;
    }
    std::lock_guard<std::mutex> fl(filesMutex);
    out = files.at(id).get();
    return Status::OK();
}

LogDirectory::LogDirectory(std::unique_ptr<Impl> impl) : impl(std::move(impl)) {
}

LogDirectory::~LogDirectory() = default;

Status LogDirectory::Open(const SharedLogConfig& config,
                          std::unique_ptr<LogDirectory>& out,
                          Recovery& recovery) {
    auto impl = std::make_unique<Impl>();
    impl->config = config;
    impl->geometry = Geometry{config.SegmentSize, config.ChunkSize};
    impl->dir = config.Path;
    impl->dirHandle = config.FS.MakeDirectory(config.Path);
    Status s = impl->dirHandle->Open(Directory::ReadWrite);
    if (!s) {
        return s;
    }

    Impl::Listing listing;
    s = impl->list(listing);
    if (!s) {
        return s;
    }
    for (const auto& leftover : listing.leftovers) {
        s = config.FS.RemoveAll(leftover, true);
        if (!s) {
            return s;
        }
    }
    s = impl->validateSegmentHeaders(listing.live);
    if (!s) {
        return s;
    }

    Recovery rec;
    if (listing.manifest) {
        s = impl->loadManifest(rec.manifest);
        if (!s) {
            return s;
        }
    }
    rec.tail = listing.live.empty()
                       ? 0
                       : impl->geometry.SegmentStart(listing.live.front()) +
                                 SegmentHeaderSize;
    rec.stop = RecoveryStop::EmptyLog;

    impl->epoch = rec.manifest.epoch + 1;
    rec.manifest.epoch = impl->epoch;
    s = impl->saveManifest(rec.manifest);
    if (!s) {
        return s;
    }
    impl->startSeg.store(
            listing.live.empty()
                    ? impl->geometry.SegmentOf(
                              impl->geometry.NextChunkBase(rec.tail))
                    : listing.live.front(),
            std::memory_order_release);

    recovery = std::move(rec);
    out.reset(new LogDirectory(std::move(impl)));
    return Status::OK();
}

Status LogDirectory::Write(LSN lsn, Slice bytes) {
    Impl& d = *impl;
    const uint64_t segId = d.geometry.SegmentOf(lsn);
    const uint64_t off = d.geometry.OffsetInSegment(lsn);
    File* f = nullptr;
    Status s = d.writeHandle(segId, f);
    if (!s) {
        return s;
    }
    const auto t0 = Clock::now();
    s = f->Write(off, bytes.Data(), bytes.Len());
    if (!s) {
        return s;
    }
    const auto t1 = Clock::now();
    bump(d.writeUsMax, d.writeUsTotal, usSince(t0));
    if (d.config.Durability == WALDurability::FDataSync) {
        s = f->Sync();
        if (!s) {
            return s;
        }
    }
    bump(d.syncUsMax, d.syncUsTotal, usSince(t1));
    d.nChunkWrites.fetch_add(1, std::memory_order_relaxed);
    d.nWriteBytes.fetch_add(bytes.Len(), std::memory_order_relaxed);
    d.nSyncs.fetch_add(1, std::memory_order_relaxed);
    return Status::OK();
}

Status LogDirectory::SaveManifest(const Manifest& manifest) {
    return impl->saveManifest(manifest);
}

LSN LogDirectory::Start() const {
    return impl->geometry.SegmentStart(
                   impl->startSeg.load(std::memory_order_acquire)) +
           SegmentHeaderSize;
}

void LogDirectory::AddStats(SharedLogStats& s) const {
    const Impl& d = *impl;
    s.NChunkWrites += d.nChunkWrites.load(std::memory_order_relaxed);
    s.NWriteBytes += d.nWriteBytes.load(std::memory_order_relaxed);
    s.NSyncs += d.nSyncs.load(std::memory_order_relaxed);
    s.NSegmentsCreated += d.nSegmentsCreated.load(std::memory_order_relaxed);
    s.NSegmentsRecycled += d.nSegmentsRecycled.load(std::memory_order_relaxed);
    s.NSegmentsReclaimed +=
            d.nSegmentsReclaimed.load(std::memory_order_relaxed);
    s.NReclaimErrors += d.nReclaimErrors.load(std::memory_order_relaxed);
    s.WriteUsMax = std::max(s.WriteUsMax,
                            d.writeUsMax.load(std::memory_order_relaxed));
    s.WriteUsTotal += d.writeUsTotal.load(std::memory_order_relaxed);
    s.SyncUsMax =
            std::max(s.SyncUsMax, d.syncUsMax.load(std::memory_order_relaxed));
    s.SyncUsTotal += d.syncUsTotal.load(std::memory_order_relaxed);
    s.Start = Start();
}

} // namespace magma::shared_log
