#include "wal/shared/shared_log.h"

#include "wal/shared/chunk_ring.h"
#include "wal/shared/log_directory.h"

#include <algorithm>
#include <map>
#include <mutex>
#include <thread>
#include <vector>

namespace magma {

namespace shared_log {

struct StreamEntry {
    StreamEntry(uint32_t id, std::string name, LSN keepFrom)
        : id(id), name(std::move(name)), keepFrom(keepFrom) {
    }
    const uint32_t id;
    const std::string name;
    std::atomic<LSN> keepFrom;
    std::atomic<LSN> tail{0};
    std::atomic<uint32_t> txnSeq{0};
    bool open{false}; // guarded by SharedLog::Impl::streamMutex
};

} // namespace shared_log

using namespace shared_log;

struct SharedLog::Impl {
    SharedLogConfig config;
    Geometry geometry;
    std::unique_ptr<LogDirectory> dir;
    std::unique_ptr<ChunkRing> ring;
    LSN recoveredTail{0};
    RecoveryStop recoveryStop{RecoveryStop::EmptyLog};

    std::mutex streamMutex;
    std::map<uint32_t, std::unique_ptr<StreamEntry>> streams;
    std::map<std::string, StreamEntry*, std::less<>> byName;
    uint32_t nextStreamId{0};

    std::vector<std::thread> flushers;
    std::atomic<bool> stopping{false};
    alignas(64) std::atomic<uint64_t> nLeaderFlushes{0};
    std::atomic<uint64_t> nFollowerWaits{0};

    // Claims one chunk, writes it and publishes it. False when there was
    // nothing to claim.
    bool flushOnce(ChunkRing::Urgency urgency) {
        auto flush = ring->TryClaim(urgency);
        if (!flush) {
            return false;
        }
        Status s = dir->Write(flush->Base(), flush->Bytes());
        ring->Publish(std::move(*flush), s);
        return true;
    }

    // Blocks until lsn is durable, writing a chunk inline whenever no flush
    // is running: a lone writer pays exactly one device write, and under
    // load one leader's write covers every follower that committed in the
    // same window. Waiters only try to lead when nothing is in flight;
    // hundreds of them hammering the claim lock starves the flushers that
    // are making progress.
    Status waitDurable(LSN lsn) {
        uint32_t idle = 0;
        for (;;) {
            LSN cur = ring->Durable();
            if (cur >= lsn) {
                return Status::OK();
            }
            if (Status failure = ring->Failure(); !failure) {
                return failure;
            }
            if (ring->InFlight() == 0 && flushOnce(ChunkRing::Urgency::Now)) {
                nLeaderFlushes.fetch_add(1, std::memory_order_relaxed);
                idle = 0;
                continue;
            }
            if (++idle < 32) {
                CpuRelax();
                continue;
            }
            nFollowerWaits.fetch_add(1, std::memory_order_relaxed);
            ring->WaitDurableChange(cur);
            idle = 0;
        }
    }

    // Background flushers poll the same claim path as inline leaders. They
    // stay hot: a spinning flusher starts the next write the instant a
    // chunk has data, where waking a sleeping thread would land on the
    // critical path of every commit.
    void flusherLoop() {
        const auto nap = std::clamp(config.MinFlushInterval,
                                    std::chrono::microseconds(10),
                                    std::chrono::microseconds(200));
        uint32_t idle = 0;
        while (!stopping.load(std::memory_order_acquire)) {
            if (flushOnce(ChunkRing::Urgency::Batched)) {
                idle = 0;
                continue;
            }
            if (++idle < 256) {
                CpuRelax();
            } else {
                std::this_thread::sleep_for(nap);
            }
        }
        while (!ring->Drained()) {
            if (!flushOnce(ChunkRing::Urgency::Now)) {
                std::this_thread::yield();
            }
        }
    }

    Manifest snapshot() const {
        Manifest m;
        m.nextStreamId = nextStreamId;
        for (const auto& [id, e] : streams) {
            m.streams.push_back(
                    {id, e->name, e->keepFrom.load(std::memory_order_acquire)});
        }
        return m;
    }
};

namespace {

Status validate(const SharedLogConfig& c) {
    if (c.Path.empty()) {
        return Status(Status::Invalid, "SharedLog: Path is empty");
    }
    if (c.ChunkSize % BlockSize != 0 || c.ChunkSize < 64 * 1024) {
        return Status(Status::Invalid,
                      "SharedLog: ChunkSize must be a multiple of 4096 and "
                      "at least 64 KiB");
    }
    if (c.SegmentSize % BlockSize != 0 || c.SegmentSize < 4ull * c.ChunkSize) {
        return Status(Status::Invalid,
                      "SharedLog: SegmentSize must be 4096-aligned and at "
                      "least four chunks");
    }
    if (c.NumChunks < 2) {
        return Status(Status::Invalid, "SharedLog: NumChunks must be >= 2");
    }
    if (c.MinFlushInterval.count() < 0) {
        return Status(Status::Invalid, "SharedLog: negative MinFlushInterval");
    }
    return Status::OK();
}

} // namespace

Stream::Stream(std::shared_ptr<SharedLog> log, StreamEntry& entry)
    : log(std::move(log)), entry(entry) {
}

Stream::~Stream() {
    std::lock_guard<std::mutex> lk(log->impl->streamMutex);
    entry.open = false;
}

Status Stream::Append(Slice payload, LSN& end) {
    SharedLog::Impl& d = *log->impl;
    const uint32_t seq = entry.txnSeq.fetch_add(1, std::memory_order_relaxed);
    const size_t maxPayload = d.geometry.MaxFragmentPayload();
    RecordSpan span{};
    Status s;
    if (payload.Len() <= maxPayload) {
        s = d.ring->Append(
                entry.id, seq, FirstFragment | LastFragment, payload, span);
    } else {
        for (size_t off = 0; off < payload.Len(); off += maxPayload) {
            const size_t n = std::min(maxPayload, payload.Len() - off);
            uint16_t flags = 0;
            if (off == 0) {
                flags |= FirstFragment;
            }
            if (off + n == payload.Len()) {
                flags |= LastFragment;
            }
            s = d.ring->Append(
                    entry.id, seq, flags, payload.SubSlice(off, n), span);
            if (!s) {
                break;
            }
        }
    }
    if (!s) {
        return s;
    }
    end = span.end;
    LSN prev = entry.tail.load(std::memory_order_relaxed);
    while (prev < end && !entry.tail.compare_exchange_weak(
                                 prev, end, std::memory_order_release)) {
    }
    return Status::OK();
}

LSN Stream::Tail() const {
    return entry.tail.load(std::memory_order_acquire);
}

Status Stream::WaitDurable(LSN lsn) const {
    return log->impl->waitDurable(lsn);
}

SharedLog::SharedLog(std::unique_ptr<Impl> impl) : impl(std::move(impl)) {
}

SharedLog::~SharedLog() {
    Impl& d = *impl;
    d.stopping.store(true, std::memory_order_release);
    for (auto& t : d.flushers) {
        t.join();
    }
    (void)d.dir->SaveManifest(d.snapshot());
    d.dir.reset();
    d.ring.reset();
}

Status SharedLog::Open(SharedLogConfig config,
                       std::shared_ptr<SharedLog>& out) {
    Status s = validate(config);
    if (!s) {
        return s;
    }
    auto impl = std::make_unique<Impl>();
    Impl& d = *impl;
    d.config = std::move(config);
    d.geometry = Geometry{d.config.SegmentSize, d.config.ChunkSize};

    LogDirectory::Recovery rec;
    s = LogDirectory::Open(d.config, d.dir, rec);
    if (!s) {
        return s;
    }
    d.recoveredTail = rec.tail;
    d.recoveryStop = rec.stop;

    const uint32_t maxInFlight = std::clamp<uint32_t>(
            d.config.NumFlushers, 1, d.config.NumChunks - 1);
    d.ring = std::make_unique<ChunkRing>(
            d.geometry,
            d.config.NumChunks,
            maxInFlight,
            BatchWindow{d.config.MinFlushInterval, d.config.MinFlushBytes},
            rec.manifest.epoch,
            d.geometry.NextChunkBase(rec.tail));

    d.nextStreamId = rec.manifest.nextStreamId;
    for (const auto& ms : rec.manifest.streams) {
        auto e = std::make_unique<StreamEntry>(ms.id, ms.name, ms.keepFrom);
        d.byName[e->name] = e.get();
        d.streams[ms.id] = std::move(e);
        d.nextStreamId = std::max(d.nextStreamId, ms.id + 1);
    }

    for (uint32_t i = 0; i < maxInFlight; i++) {
        d.flushers.emplace_back([p = &d] { p->flusherLoop(); });
    }
    out.reset(new SharedLog(std::move(impl)));
    return Status::OK();
}

Status SharedLog::OpenStream(std::string_view name,
                             std::unique_ptr<Stream>& out) {
    if (name.find('\n') != std::string_view::npos) {
        return Status(Status::Invalid, "SharedLog: stream name has a newline");
    }
    Impl& d = *impl;
    std::lock_guard<std::mutex> lk(d.streamMutex);
    StreamEntry* e = nullptr;
    auto it = d.byName.find(name);
    if (it != d.byName.end()) {
        e = it->second;
        if (e->open) {
            return Status(Status::Invalid,
                          "SharedLog: stream '" + std::string(name) +
                                  "' is already open");
        }
    } else {
        // Registered durably before the first append can carry the id, and
        // pinning from the current durable point rather than from 0.
        auto entry = std::make_unique<StreamEntry>(
                d.nextStreamId++, std::string(name), d.ring->Durable());
        e = entry.get();
        d.streams[e->id] = std::move(entry);
        d.byName[e->name] = e;
        Status s = d.dir->SaveManifest(d.snapshot());
        if (!s) {
            d.byName.erase(e->name);
            d.streams.erase(e->id);
            return s;
        }
    }
    e->open = true;
    out.reset(new Stream(shared_from_this(), *e));
    return Status::OK();
}

Status SharedLog::DropStream(std::string_view name) {
    Impl& d = *impl;
    std::lock_guard<std::mutex> lk(d.streamMutex);
    auto it = d.byName.find(name);
    if (it == d.byName.end()) {
        return Status::OK();
    }
    StreamEntry* e = it->second;
    if (e->open) {
        return Status(Status::Invalid,
                      "SharedLog: stream '" + std::string(name) + "' is open");
    }
    std::unique_ptr<StreamEntry> removed = std::move(d.streams.at(e->id));
    d.streams.erase(e->id);
    d.byName.erase(it);
    Status s = d.dir->SaveManifest(d.snapshot());
    if (!s) {
        d.byName[removed->name] = removed.get();
        d.streams[removed->id] = std::move(removed);
        return s;
    }
    return Status::OK();
}

LSN SharedLog::Durable() const {
    return impl->ring->Durable();
}

LSN SharedLog::Start() const {
    return impl->dir->Start();
}

SharedLogStats SharedLog::GetStats() const {
    const Impl& d = *impl;
    SharedLogStats s;
    d.ring->AddStats(s);
    d.dir->AddStats(s);
    s.NLeaderFlushes = d.nLeaderFlushes.load(std::memory_order_relaxed);
    s.NFollowerWaits = d.nFollowerWaits.load(std::memory_order_relaxed);
    s.RecoveredTail = d.recoveredTail;
    s.RecoveryStopReason = d.recoveryStop;
    return s;
}

} // namespace magma
