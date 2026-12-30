// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "journal/log_directory.h"

#include "journal/chunk_ring.h"
#include "journal/thread_name.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <map>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

namespace journal::detail {

namespace {

using Clock = std::chrono::steady_clock;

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

// Zero-filled, block-aligned for O_DIRECT.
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
    const std::string hex = name.substr(0, 16);
    char* end = nullptr;
    id = strtoull(hex.c_str(), &end, 16);
    return end == hex.c_str() + hex.size();
}

std::string segmentPathIn(const std::string& dir, uint64_t id) {
    char buf[32];
    snprintf(buf, sizeof(buf), "%016llx.wal", (unsigned long long)id);
    return dir + "/" + buf;
}

// Reads the header block of segment `id` through a fresh read-only handle
// and validates it. NotFound when the file is missing.
Status readSegmentHeader(const FileSystem& fs,
                         const std::string& dir,
                         uint64_t id,
                         const Geometry& geometry,
                         std::unique_ptr<File>& file,
                         SegmentHeader& header) {
    file = fs.MakeFile(segmentPathIn(dir, id));
    Status s = file->Open(File::ReadOnly);
    if (!s) {
        return s;
    }
    AlignedBuffer block(BlockSize);
    size_t n = 0;
    s = file->Read(0, BlockSize, block.data, &n);
    if (!s) {
        return s;
    }
    if (n < sizeof(SegmentHeader)) {
        return Status(Status::Corruption,
                      segmentPathIn(dir, id) + ": truncated header");
    }
    memcpy(&header, block.data, sizeof(header));
    s = CheckSegmentHeader(header, id, geometry);
    if (!s) {
        return Status(s, segmentPathIn(dir, id));
    }
    return Status::OK();
}

} // namespace

struct Scanner::Impl {
    FileSystem fs;
    std::string dir;
    Geometry geometry;
    LSN bound;

    // A record can be as large as a chunk, so the window holds one plus
    // the block of padding that may precede it.
    AlignedBuffer window;
    LSN windowStart{0};
    size_t windowLen{0};
    std::unique_ptr<File> file;
    uint64_t fileSegment{InvalidLSN};

    LSN pos;
    LSN tail;
    // Base of the current chunk, known only when the scan started at a chunk
    // base (recovery); then an aligned non-record position inside a chunk is a
    // tear, not a segment end. A reader starting mid-chunk lacks it, but
    // nothing below its bound is torn.
    std::optional<LSN> chunkStart;
    uint32_t maxEpoch{0};
    // The last record yielded is a SegmentEnd marker.
    bool sealed{false};
    bool valid{false};
    bool reachedBound{false};
    RecoveryStop stop{RecoveryStop::EmptyLog};
    Status status;
    ParsedRecord current{};
    LSN begin{0};

    Impl(const FileSystem& fs,
         const std::string& dir,
         const Geometry& geometry,
         LSN from,
         LSN bound,
         bool fromChunkBase)
        : fs(fs),
          dir(dir),
          geometry(geometry),
          bound(bound),
          window(geometry.chunkSize + BlockSize),
          pos(from),
          tail(from) {
        if (fromChunkBase) {
            chunkStart = from;
        }
    }

    void end(RecoveryStop why) {
        valid = false;
        stop = why;
    }

    // The scan ended right after a record that ends on a block boundary
    // inside a chunk: the chunk was torn there (or never continued), and
    // the next life must not start writing at that same boundary unmarked.
    bool stoppedInsideChunk() const {
        return chunkStart && !valid && status && !reachedBound && pos == tail &&
               pos != *chunkStart;
    }

    void moveToChunk(LSN base) {
        pos = base;
        if (chunkStart) {
            chunkStart = base;
        }
    }

    void fail(Status s) {
        valid = false;
        status = std::move(s);
    }

    // Opens the segment holding pos, validating its header. A missing
    // segment ends the scan: EmptyLog if nothing was seen yet, else a gap.
    bool openSegment(uint64_t seg) {
        windowLen = 0;
        fileSegment = InvalidLSN;
        SegmentHeader header;
        Status s = readSegmentHeader(fs, dir, seg, geometry, file, header);
        if (s.ErrorCode() == Status::NotFound) {
            end(tail == pos && stop == RecoveryStop::EmptyLog
                        ? RecoveryStop::EmptyLog
                        : RecoveryStop::SegmentGap);
            return false;
        }
        if (!s) {
            fail(s);
            return false;
        }
        fileSegment = seg;
        return true;
    }

    // Slides the window to start at pos. A short read (file shorter than
    // the segment) leaves zeros, which read as unwritten space.
    bool fill(LSN segEnd) {
        const size_t want = std::min<uint64_t>(window.size, segEnd - pos);
        size_t n = 0;
        Status s = file->Read(
                geometry.OffsetInSegment(pos), want, window.data, &n);
        if (!s) {
            fail(s);
            return false;
        }
        if (n < want) {
            memset(window.data + n, 0, want - n);
        }
        windowStart = pos;
        windowLen = want;
        return true;
    }

    void advance() {
        for (;;) {
            if (pos >= bound) {
                valid = false;
                reachedBound = true;
                return;
            }
            if (chunkStart && pos == *chunkStart + geometry.chunkSize) {
                // An exact fit: the next chunk is where the placement rule
                // puts it, possibly in the next segment.
                moveToChunk(geometry.NextChunkBase(pos));
            }
            const uint64_t seg = geometry.SegmentOf(pos);
            const LSN segEnd = geometry.SegmentStart(seg + 1);
            if (fileSegment != seg && !openSegment(seg)) {
                return;
            }
            const size_t need = std::min<uint64_t>(BlockSize, segEnd - pos);
            if (pos < windowStart || pos + need > windowStart + windowLen) {
                if (!fill(segEnd)) {
                    return;
                }
            }
            const size_t avail = windowStart + windowLen - pos;
            const auto* p = reinterpret_cast<const std::byte*>(
                    window.data + (pos - windowStart));
            RecoveryStop why = RecoveryStop::EmptyLog;
            switch (CheckRecord(p, avail, pos, maxEpoch, current, why)) {
            case RecordCheck::Valid:
                if (pos + current.size > bound) {
                    valid = false;
                    reachedBound = true;
                    return;
                }
                begin = pos;
                tail = pos + current.size;
                maxEpoch = std::max(maxEpoch, current.header.Epoch);
                sealed = IsSegmentEnd(current.header);
                valid = true;
                return;
            case RecordCheck::Padding:
                // Padding only ever ends a chunk; the next one starts where
                // the placement rule puts it.
                moveToChunk(geometry.NextChunkBase(pos + current.size));
                continue;
            case RecordCheck::NeedMore:
                if (windowStart == pos &&
                    windowLen ==
                            std::min<uint64_t>(window.size, segEnd - pos)) {
                    // Longer than any record the writer can produce.
                    end(RecoveryStop::TornRecord);
                    return;
                }
                if (!fill(segEnd)) {
                    return;
                }
                continue;
            case RecordCheck::Stop:
                if (!chunkStart && pos % BlockSize == 0) {
                    // Without chunk extents only the placement rule can say
                    // whether this is the unused end of a segment.
                    const LSN nextBase = geometry.NextChunkBase(pos);
                    if (nextBase != pos) {
                        pos = nextBase;
                        continue;
                    }
                }
                end(why);
                return;
            }
        }
    }
};

Scanner::Scanner(std::unique_ptr<Impl> impl) : impl(std::move(impl)) {
}

Scanner::~Scanner() = default;

bool Scanner::Valid() const {
    return impl->valid;
}

void Scanner::Next() {
    Impl& d = *impl;
    if (d.sealed) {
        // The rest of the segment was never written.
        d.moveToChunk(d.geometry.NextSegmentBase(d.begin));
    } else {
        d.pos = d.tail;
    }
    d.advance();
}

const RecordHeader& Scanner::Header() const {
    return impl->current.header;
}

Slice Scanner::Payload() const {
    return impl->current.payload;
}

LSN Scanner::Begin() const {
    return impl->begin;
}

LSN Scanner::End() const {
    return impl->tail;
}

Status Scanner::GetStatus() const {
    return impl->status;
}

LSN Scanner::Tail() const {
    return impl->tail;
}

bool Scanner::ReachedBound() const {
    return impl->reachedBound;
}

RecoveryStop Scanner::Stop() const {
    return impl->stop;
}

uint32_t Scanner::MaxEpoch() const {
    return impl->maxEpoch;
}

LSN Scanner::NextBase() const {
    const Impl& d = *impl;
    return d.sealed ? d.geometry.NextSegmentBase(d.begin)
                    : d.geometry.NextChunkBase(d.tail);
}

struct LogDirectory::Impl {
    Config config;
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

    // Reclaimed segments parked for reuse, oldest first; reusing one skips
    // allocation and prewrite.
    std::mutex poolMutex;
    std::vector<std::string> recyclePool;

    // Writers post a segment to prepare, Reclaim posts a reclaim. Each is a
    // single slot: the newest request wins.
    std::thread maintenance;
    std::atomic<bool> stopping{false};
    std::atomic<uint64_t> wake{0};
    std::atomic<uint64_t> wantSegment{InvalidLSN};
    std::mutex reclaimMutex;
    bool reclaimPending{false};
    LSN reclaimKeepFrom{0};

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
        std::vector<std::string> leftovers; // prepare-*
    };
    Status list(Listing& out) const;
    // Validates every live segment's header and returns the highest epoch.
    Status scanHeaders(const std::vector<uint64_t>& live,
                       uint32_t& maxEpoch) const;
    // Raises segment `id`'s header epoch to this life's, durably. A no-op
    // when it is already there.
    Status stampEpoch(uint64_t id);

    // Zeroes the rest of the tail's block so a torn chunk's leftovers cannot
    // read as a torn record ahead of the next life's chunks. They also hid
    // any whole chunk at `next`, where that life starts, so its first block
    // is wiped before them: else it would be read if that life crashes
    // before its first write lands. None if next's segment does not exist.
    Status cleanTail(LSN tail, std::optional<LSN> next);
    // Writes one block, durably.
    Status writeBlock(LSN at, const AlignedBuffer& block);
    // Writes a pad record at a block-aligned tail that sits inside a torn
    // chunk, so the boundary the next life starts at is a derivable one.
    Status sealTail(LSN tail, uint32_t epoch);

    // Creates (or adopts) segment `id` and opens its write handle.
    Status prepareSegment(uint64_t id, bool prewrite);
    Status buildSegment(uint64_t id, bool prewrite);
    Status writeHandle(uint64_t id, File*& out);
    int writeFlags() const;

    void requestSegment(uint64_t id);
    void notifyMaintenance();
    void maintenanceLoop();
    Status reclaim(LSN keepFrom);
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
        } else if (name.rfind("prepare-", 0) == 0) {
            out.leftovers.push_back(entry.path().string());
        }
    }
    std::sort(out.live.begin(), out.live.end());
    std::sort(out.recycle.begin(), out.recycle.end());
    return Status::OK();
}

Status LogDirectory::Impl::scanHeaders(const std::vector<uint64_t>& live,
                                       uint32_t& maxEpoch) const {
    for (uint64_t id : live) {
        std::unique_ptr<File> f;
        SegmentHeader h;
        Status s = readSegmentHeader(config.FS, dir, id, geometry, f, h);
        if (!s) {
            return s;
        }
        maxEpoch = std::max(maxEpoch, h.Epoch);
    }
    return Status::OK();
}

Status LogDirectory::Impl::stampEpoch(uint64_t id) {
    auto f = config.FS.MakeFile(segmentPath(id));
    Status s = f->Open(File::ReadWrite);
    if (!s) {
        return s;
    }
    AlignedBuffer block(BlockSize);
    size_t n = 0;
    s = f->Read(0, BlockSize, block.data, &n);
    if (s && n < sizeof(SegmentHeader)) {
        s = Status(Status::Corruption, segmentPath(id) + ": truncated header");
    }
    SegmentHeader h;
    if (s) {
        memcpy(&h, block.data, sizeof(h));
        s = CheckSegmentHeader(h, id, geometry);
    }
    if (s && h.Epoch < epoch) {
        SetSegmentEpoch(h, epoch);
        memcpy(block.data, &h, sizeof(h));
        s = f->Write(0, block.data, BlockSize);
        if (s) {
            s = f->Sync();
        }
    }
    Status closed = f->Close();
    return s ? closed : s;
}

Status LogDirectory::Impl::cleanTail(LSN tail, std::optional<LSN> next) {
    const uint64_t inBlock = tail % BlockSize;
    if (inBlock == 0) {
        return Status::OK();
    }
    const LSN blockStart = tail - inBlock;
    AlignedBuffer block(BlockSize);
    {
        auto f = config.FS.MakeFile(segmentPath(geometry.SegmentOf(tail)));
        Status s = f->Open(File::ReadOnly);
        if (!s) {
            return s;
        }
        size_t n = 0;
        s = f->Read(geometry.OffsetInSegment(blockStart),
                    BlockSize,
                    block.data,
                    &n);
        Status closed = f->Close();
        if (!s || !closed) {
            return s ? closed : s;
        }
    }
    const char* rest = block.data + inBlock;
    if (std::all_of(rest, rest + (BlockSize - inBlock), [](char c) {
            return c == 0;
        })) {
        return Status::OK();
    }
    if (next) {
        Status s = writeBlock(*next, AlignedBuffer(BlockSize));
        if (!s) {
            return s;
        }
    }
    memset(block.data + inBlock, 0, BlockSize - inBlock);
    return writeBlock(blockStart, block);
}

Status LogDirectory::Impl::writeBlock(LSN at, const AlignedBuffer& block) {
    auto f = config.FS.MakeFile(segmentPath(geometry.SegmentOf(at)));
    Status s = f->Open(File::ReadWrite);
    if (!s) {
        return s;
    }
    s = f->Write(geometry.OffsetInSegment(at), block.data, BlockSize);
    if (s) {
        s = f->Sync();
    }
    Status closed = f->Close();
    return s ? closed : s;
}

Status LogDirectory::Impl::sealTail(LSN tail, uint32_t epoch) {
    AlignedBuffer block(BlockSize);
    EncodeRecord(reinterpret_cast<std::byte*>(block.data),
                 tail,
                 PadStreamId,
                 0,
                 Pad,
                 epoch,
                 Slice());
    return writeBlock(tail, block);
}

int LogDirectory::Impl::writeFlags() const {
    int flags = File::ReadWrite;
    if (config.UseDirectIO) {
        flags |= File::DirectIO;
    }
    if (config.Durability == Durability::DSync) {
        flags |= File::DSyncIO;
    }
    return flags;
}

Status LogDirectory::Impl::buildSegment(uint64_t id, bool prewrite) {
    const std::string tmp = preparePath(id);
    std::string spare;
    {
        std::lock_guard<std::mutex> pl(poolMutex);
        if (!recyclePool.empty()) {
            spare = recyclePool.front();
            recyclePool.erase(recyclePool.begin());
        }
    }
    bool reused = false;
    if (!spare.empty()) {
        Status s = config.FS.Rename(spare, tmp);
        if (s) {
            reused = true;
        } else if (s.ErrorCode() != Status::NotFound) {
            return s;
        }
    }
    auto f = config.FS.MakeFile(tmp);
    // Prewrite through the direct handle: a buffered prewrite fills the page
    // cache, and every later O_DIRECT write must invalidate its range.
    int flags = File::ReadWrite | File::Create;
    if (!reused) {
        flags |= File::Trunc;
    }
    if (config.UseDirectIO) {
        flags |= File::DirectIO;
    }
    Status s = f->Open(flags);
    if (!s) {
        return s;
    }
    s = f->Preallocate(config.SegmentSize);
    if (!s && s.ErrorCode() != Status::Invalid) {
        return s;
    }
    if (!reused && prewrite && config.PrewriteSegments) {
        // Convert unwritten extents now, so no commit's sync pays a filesystem
        // journal transaction for it.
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
    SegmentHeader h = MakeSegmentHeader(id, geometry, epoch, now.count());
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
    (reused ? nSegmentsRecycled : nSegmentsCreated)
            .fetch_add(1, std::memory_order_relaxed);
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
    } else {
        s = stampEpoch(id);
    }
    if (!s) {
        return s;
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

void LogDirectory::Impl::notifyMaintenance() {
    wake.fetch_add(1, std::memory_order_release);
    wake.notify_one();
}

void LogDirectory::Impl::requestSegment(uint64_t id) {
    {
        std::lock_guard<std::mutex> fl(filesMutex);
        if (files.count(id)) {
            return;
        }
    }
    if (wantSegment.exchange(id, std::memory_order_acq_rel) != id) {
        notifyMaintenance();
    }
}

void LogDirectory::Impl::maintenanceLoop() {
    for (;;) {
        const uint64_t seen = wake.load(std::memory_order_acquire);
        if (stopping.load(std::memory_order_acquire)) {
            return;
        }
        bool worked = false;
        const uint64_t want =
                wantSegment.exchange(InvalidLSN, std::memory_order_acq_rel);
        if (want != InvalidLSN) {
            // A failure here is not lost: the writer's inline path repeats
            // the attempt and reports it.
            (void)prepareSegment(want, true);
            worked = true;
        }
        bool pending = false;
        LSN keepFrom = 0;
        {
            std::lock_guard<std::mutex> rl(reclaimMutex);
            pending = reclaimPending;
            if (pending) {
                reclaimPending = false;
                keepFrom = reclaimKeepFrom;
            }
        }
        if (pending) {
            if (!reclaim(keepFrom)) {
                nReclaimErrors.fetch_add(1, std::memory_order_relaxed);
            }
            worked = true;
        }
        if (!worked) {
            wake.wait(seen, std::memory_order_acquire);
        }
    }
}

Status LogDirectory::Impl::reclaim(LSN keepFrom) {
    Status s;
    const uint64_t limit = geometry.SegmentOf(keepFrom);
    if (limit > startSeg.load(std::memory_order_acquire)) {
        // The segments from here on are what recovery finds the tail in.
        bool present = false;
        s = exists(segmentPath(limit), present);
        if (!s || !present) {
            return s;
        }
    }
    bool removed = false;
    for (uint64_t id = startSeg.load(std::memory_order_acquire); id < limit;
         id++) {
        {
            std::lock_guard<std::mutex> fl(filesMutex);
            files.erase(id);
        }
        const std::string live = segmentPath(id);
        bool present = false;
        s = exists(live, present);
        if (!s) {
            return s;
        }
        if (present) {
            bool parked = false;
            {
                std::lock_guard<std::mutex> pl(poolMutex);
                if (recyclePool.size() < config.MaxRecycledSegments) {
                    const std::string spare =
                            path("recycle-" + std::to_string(id) + ".wal");
                    s = config.FS.Rename(live, spare);
                    if (!s) {
                        return s;
                    }
                    recyclePool.push_back(spare);
                    parked = true;
                }
            }
            if (!parked) {
                s = config.FS.RemoveAll(live, true);
                if (!s) {
                    return s;
                }
            }
            nSegmentsReclaimed.fetch_add(1, std::memory_order_relaxed);
            removed = true;
        }
        startSeg.store(id + 1, std::memory_order_release);
    }
    return removed ? dirHandle->Sync() : Status::OK();
}

LogDirectory::LogDirectory(std::unique_ptr<Impl> impl) : impl(std::move(impl)) {
}

LogDirectory::~LogDirectory() {
    impl->stopping.store(true, std::memory_order_release);
    impl->notifyMaintenance();
    if (impl->maintenance.joinable()) {
        impl->maintenance.join();
    }
}

Status LogDirectory::Open(const Config& config,
                          std::unique_ptr<LogDirectory>& out,
                          Recovery& recovery) {
    auto impl = std::make_unique<Impl>();
    impl->config = config;
    impl->geometry = Geometry{config.SegmentSize, config.ChunkSize};
    impl->dir = config.Path;
    impl->dirHandle = config.FS.MakeDirectory(config.Path);
    const bool readOnly = config.ReadOnly;
    Status s = impl->dirHandle->Open(readOnly ? Directory::ReadOnly
                                              : Directory::ReadWrite);
    if (!s) {
        return s;
    }

    Impl::Listing listing;
    s = impl->list(listing);
    if (!s) {
        return s;
    }
    for (const auto& leftover :
         readOnly ? std::vector<std::string>{} : listing.leftovers) {
        s = config.FS.RemoveAll(leftover, true);
        if (!s) {
            return s;
        }
    }
    uint32_t seenEpoch = 0;
    s = impl->scanHeaders(listing.live, seenEpoch);
    if (!s) {
        return s;
    }

    Recovery rec;
    if (listing.live.empty()) {
        rec.tail = 0;
        rec.next = impl->geometry.NextChunkBase(0);
        rec.stop = RecoveryStop::EmptyLog;
    } else {
        const LSN start = impl->geometry.SegmentStart(listing.live.front()) +
                          SegmentHeaderSize;
        Scanner scan(std::make_unique<Scanner::Impl>(
                config.FS, impl->dir, impl->geometry, start, InvalidLSN, true));
        for (scan.impl->advance(); scan.Valid(); scan.Next()) {
        }
        if (!scan.GetStatus()) {
            return scan.GetStatus();
        }
        rec.tail = scan.Tail();
        rec.next = scan.NextBase();
        rec.stop = scan.Stop();
        seenEpoch = std::max(seenEpoch, scan.MaxEpoch());
        if (readOnly) {
            // Nothing is repaired: the tail is where the scan stopped.
        } else if (rec.tail % BlockSize != 0) {
            const bool exists =
                    std::binary_search(listing.live.begin(),
                                       listing.live.end(),
                                       impl->geometry.SegmentOf(rec.next));
            s = impl->cleanTail(
                    rec.tail,
                    exists ? std::optional<LSN>(rec.next) : std::nullopt);
        } else if (scan.impl->stoppedInsideChunk()) {
            // The pad carries this life's epoch, so whatever the torn chunk
            // left beyond it reads as a ghost.
            s = impl->sealTail(rec.tail, seenEpoch + 1);
            rec.tail += RecordHeaderSize;
            rec.next = impl->geometry.NextChunkBase(rec.tail);
        }
        if (!s) {
            return s;
        }
    }

    impl->epoch = seenEpoch + 1;
    rec.epoch = impl->epoch;
    // The tail segment must carry this epoch before the first write; a new
    // one is stamped when it is built. Done here, ahead of any reader, so
    // the rewrite cannot race a header read.
    const uint64_t tailSeg = impl->geometry.SegmentOf(rec.next);
    if (!readOnly &&
        std::binary_search(listing.live.begin(), listing.live.end(), tailSeg)) {
        s = impl->stampEpoch(tailSeg);
        if (!s) {
            return s;
        }
    }
    impl->startSeg.store(listing.live.empty()
                                 ? impl->geometry.SegmentOf(rec.next)
                                 : listing.live.front(),
                         std::memory_order_release);
    if (!readOnly) {
        impl->recyclePool = std::move(listing.recycle);
        Impl* d = impl.get();
        d->maintenance = std::thread([d] {
            SetThreadName("jnl:maint");
            d->maintenanceLoop();
        });
        d->requestSegment(tailSeg);
    }

    recovery = std::move(rec);
    out.reset(new LogDirectory(std::move(impl)));
    return Status::OK();
}

Status LogDirectory::EnsureSegment(uint64_t id) {
    return impl->prepareSegment(id, false);
}

void LogDirectory::Reclaim(LSN keepFrom) {
    Impl& d = *impl;
    {
        std::lock_guard<std::mutex> rl(d.reclaimMutex);
        d.reclaimPending = true;
        d.reclaimKeepFrom = keepFrom;
    }
    d.notifyMaintenance();
}

std::unique_ptr<Scanner> LogDirectory::Scan(LSN from, LSN bound) const {
    std::unique_ptr<Scanner> scan(new Scanner(std::make_unique<Scanner::Impl>(
            impl->config.FS, impl->dir, impl->geometry, from, bound, false)));
    scan->impl->advance();
    return scan;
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
    if (d.config.Durability == Durability::FDataSync) {
        s = f->Sync();
        if (!s) {
            return s;
        }
    }
    bump(d.syncUsMax, d.syncUsTotal, usSince(t1));
    d.nChunkWrites.fetch_add(1, std::memory_order_relaxed);
    d.nWriteBytes.fetch_add(bytes.Len(), std::memory_order_relaxed);
    d.nSyncs.fetch_add(1, std::memory_order_relaxed);

    // Prepare the next segment early so no writer waits on its creation.
    if (off > d.config.SegmentSize / 4) {
        d.requestSegment(segId + 1);
    }
    return Status::OK();
}

LSN LogDirectory::Start() const {
    return impl->geometry.SegmentStart(
                   impl->startSeg.load(std::memory_order_acquire)) +
           SegmentHeaderSize;
}

void LogDirectory::AddStats(Stats& s) const {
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

} // namespace journal::detail
