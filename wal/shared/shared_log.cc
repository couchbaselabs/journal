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
    uint64_t manifestVersion{0}; // guarded by streamMutex

    std::vector<std::thread> flushers;
    std::atomic<bool> stopping{false};
    alignas(64) std::atomic<uint64_t> nLeaderFlushes{0};
    std::atomic<uint64_t> nFollowerWaits{0};

    // Durability notifications, drained by whichever thread publishes or
    // registers. nPending mirrors the map's size so the publish path pays
    // one load while nothing is registered.
    std::mutex notifyMutex;
    std::multimap<LSN, std::function<void(Status)>> pending;
    std::atomic<size_t> nPending{0};

    // Claims one chunk, writes it and publishes it. False when there was
    // nothing to claim.
    bool flushOnce(ChunkRing::Urgency urgency) {
        auto flush = ring->TryClaim(urgency);
        if (!flush) {
            return false;
        }
        Status s = dir->Write(flush->Base(), flush->Bytes());
        ring->Publish(std::move(*flush), s);
        notifyDurable();
        return true;
    }

    // Pops every pending fn with an LSN <= upTo and runs them with `s`,
    // outside the mutex and in LSN order within this drain. Drains run
    // concurrently, so across them callbacks are unordered.
    void fire(LSN upTo, const Status& s) {
        std::vector<std::function<void(Status)>> ready;
        {
            std::lock_guard<std::mutex> lk(notifyMutex);
            auto end = pending.upper_bound(upTo);
            for (auto it = pending.begin(); it != end; ++it) {
                ready.push_back(std::move(it->second));
            }
            pending.erase(pending.begin(), end);
            nPending.store(pending.size(), std::memory_order_relaxed);
        }
        for (auto& fn : ready) {
            fn(s);
        }
    }

    // Fires what the ring has made durable, and everything else with the
    // error once it has failed.
    void notifyDurable() {
        // Pairs with the fence in NotifyDurable. A registration and a
        // publish each store then load the other's word, so without the
        // fences both could see the old value and the notification would
        // wait for a publish that may never come.
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (nPending.load(std::memory_order_relaxed) == 0) {
            return;
        }
        fire(ring->Durable(), Status::OK());
        if (Status failure = ring->Failure(); !failure) {
            fire(InvalidLSN, failure);
        }
    }

    // Blocks until lsn is durable, writing a chunk inline whenever no flush
    // is running: a lone writer pays exactly one device write, and under
    // load one leader's write covers every follower that committed in the
    // same window. Waiters only try to lead when nothing is in flight;
    // hundreds of them hammering the claim lock starves the flushers that
    // are making progress.
    Status waitDurable(LSN lsn) {
        uint32_t tries = 0;
        for (;;) {
            if (ring->Durable() >= lsn) {
                return Status::OK();
            }
            if (Status failure = ring->Failure(); !failure) {
                return failure;
            }
            if (ring->InFlight() == 0) {
                if (flushOnce(ChunkRing::Urgency::Now)) {
                    nLeaderFlushes.fetch_add(1, std::memory_order_relaxed);
                    tries = 0;
                    continue;
                }
                // The claim lock was lost to a flusher's poll. Retry rather
                // than sleep: a lone writer that sleeps here waits for the
                // flusher's next pass.
                if (++tries < 32) {
                    CpuRelax();
                    continue;
                }
            }
            nFollowerWaits.fetch_add(1, std::memory_order_relaxed);
            ring->WaitDurable(lsn);
            tries = 0;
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

    bool onFlusher() const {
        const std::thread::id me = std::this_thread::get_id();
        for (const auto& t : flushers) {
            if (t.get_id() == me) {
                return true;
            }
        }
        return false;
    }

    // The destructor body: stops the flushers, fires what is left, saves
    // the manifest and closes the directory.
    void shutdown() {
        stopping.store(true, std::memory_order_release);
        for (auto& t : flushers) {
            t.join();
        }
        // The flushers drained the ring, so once what it published has
        // fired the rest was never appended. A callback may register
        // another, so the pass repeats until nothing is pending.
        notifyDurable();
        while (nPending.load(std::memory_order_relaxed) != 0) {
            fire(InvalidLSN,
                 Status(Status::Cancelled,
                        "SharedLog: closed before the LSN was appended"));
        }
        (void)dir->SaveManifest(snapshot());
        dir.reset();
        ring.reset();
    }

    // Positions a reader at `from` over the records of `streams` (id to
    // name), bounded by the current Durable().
    Status newReader(std::shared_ptr<const SharedLog> self,
                     std::map<uint32_t, std::string> streams,
                     LSN from,
                     std::unique_ptr<LogReader>& out) const;

    // Caller holds streamMutex, or is the destructor with no streams left.
    Manifest snapshot() {
        Manifest m;
        m.version = ++manifestVersion;
        m.nextStreamId = nextStreamId;
        for (const auto& [id, e] : streams) {
            m.streams.push_back(
                    {id, e->name, e->keepFrom.load(std::memory_order_acquire)});
        }
        return m;
    }

    // Reclaims whatever every stream has released. Caller holds
    // streamMutex. The floor stays inside the segment holding the last
    // durable byte: segments past it may still be written into, and
    // recovery finds the tail only in a segment that exists.
    void reclaimLocked() {
        LSN floor = ring->Durable() - 1;
        for (const auto& [id, e] : streams) {
            floor = std::min(floor,
                             e->keepFrom.load(std::memory_order_acquire));
        }
        if (geometry.SegmentOf(floor) > geometry.SegmentOf(dir->Start())) {
            dir->Reclaim(floor, snapshot());
        }
    }
};

struct LogReader::Impl {
    std::shared_ptr<const SharedLog> log; // keeps `dir` alive
    const LogDirectory* dir;
    std::unique_ptr<Scanner> scan;
    // The streams this reader yields, by id. Pad records, dropped streams
    // and streams registered after the snapshot all miss the lookup.
    std::map<uint32_t, std::string> streams;
    LSN from;
    LSN bound;

    struct Partial {
        LSN begin{0};
        std::string bytes;
    };
    // Fragments of different streams interleave, so a record in flight is
    // identified by (StreamId, TxnSeq).
    std::map<std::pair<uint32_t, uint32_t>, Partial> partial;
    std::string assembled;

    bool valid{false};
    LSN begin{0};
    LSN end{0};
    Slice payload;
    std::string_view name;
    Status status;

    // Moves to the next complete record of one of `streams`, or ends the
    // read and classifies why.
    void advance() {
        for (; scan->Valid(); scan->Next()) {
            const RecordHeader& h = scan->Header();
            auto stream = streams.find(h.StreamId);
            if (stream == streams.end()) {
                continue;
            }
            name = stream->second;
            const bool first = h.Flags & FirstFragment;
            const bool last = h.Flags & LastFragment;
            if (first && last) {
                begin = scan->Begin();
                end = scan->End();
                payload = scan->Payload();
                valid = true;
                return;
            }
            const std::pair<uint32_t, uint32_t> key{h.StreamId, h.TxnSeq};
            auto it = partial.find(key);
            if (first) {
                it = partial.insert_or_assign(key, Partial{}).first;
                it->second.begin = scan->Begin();
            } else if (it == partial.end()) {
                continue; // its first fragment lies before `from`
            }
            Partial& p = it->second;
            p.bytes.append(scan->Payload().Data(), scan->Payload().Len());
            if (last) {
                assembled = std::move(p.bytes);
                begin = p.begin;
                end = scan->End();
                payload = Slice(assembled);
                partial.erase(it);
                valid = true;
                return;
            }
        }
        valid = false;
        if (!scan->GetStatus()) {
            status = scan->GetStatus();
        } else if (!scan->ReachedBound()) {
            if (from < dir->Start()) {
                status = Status(Status::NotFound,
                                "SharedLog: records below " +
                                        std::to_string(from) +
                                        " were reclaimed during the read");
            } else {
                status = Status(Status::Corruption,
                                "SharedLog: log ends at " +
                                        std::to_string(scan->Tail()) + " (" +
                                        StopName(scan->Stop()) +
                                        ") below durable " +
                                        std::to_string(bound));
            }
        }
    }

    static const char* StopName(RecoveryStop stop) {
        switch (stop) {
        case RecoveryStop::EmptyLog:
            return "empty";
        case RecoveryStop::Unwritten:
            return "unwritten";
        case RecoveryStop::StaleBytes:
            return "stale bytes";
        case RecoveryStop::TornRecord:
            return "torn record";
        case RecoveryStop::OlderEpoch:
            return "older epoch";
        case RecoveryStop::SegmentGap:
            return "segment missing";
        }
        return "unknown";
    }
};

LogReader::LogReader(std::unique_ptr<Impl> impl) : impl(std::move(impl)) {
}

LogReader::~LogReader() = default;

bool LogReader::Valid() const {
    return impl->valid;
}

void LogReader::Next() {
    impl->scan->Next();
    impl->advance();
}

LSN LogReader::Begin() const {
    return impl->begin;
}

LSN LogReader::End() const {
    return impl->end;
}

LSN LogReader::ResumeFrom() const {
    const Impl& d = *impl;
    LSN at = d.scan->ReachedBound() ? d.bound : d.scan->Tail();
    for (const auto& [key, p] : d.partial) {
        at = std::min(at, p.begin);
    }
    return at;
}

Slice LogReader::Payload() const {
    return impl->payload;
}

std::string_view LogReader::StreamName() const {
    return impl->name;
}

Status LogReader::GetStatus() const {
    return impl->status;
}

Status SharedLog::Impl::newReader(std::shared_ptr<const SharedLog> self,
                                  std::map<uint32_t, std::string> streams,
                                  LSN from,
                                  std::unique_ptr<LogReader>& out) const {
    if (from < dir->Start()) {
        return Status(Status::NotFound,
                      "SharedLog: records below " + std::to_string(from) +
                              " were reclaimed");
    }
    const LSN bound = ring->Durable();
    if (from > bound) {
        return Status(Status::Invalid,
                      "SharedLog: read from " + std::to_string(from) +
                              " is past durable " + std::to_string(bound));
    }
    auto impl = std::make_unique<LogReader::Impl>();
    impl->log = std::move(self);
    impl->dir = dir.get();
    impl->scan = dir->Scan(from, bound);
    impl->streams = std::move(streams);
    impl->from = from;
    impl->bound = bound;
    impl->advance();
    if (!impl->valid && impl->status.ErrorCode() == Status::Corruption &&
        impl->scan->Tail() == from) {
        return Status(Status::Invalid,
                      "SharedLog: " + std::to_string(from) +
                              " is not a record boundary");
    }
    out.reset(new LogReader(std::move(impl)));
    return Status::OK();
}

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

void Stream::Trim(LSN keepFrom) {
    LSN prev = entry.keepFrom.load(std::memory_order_relaxed);
    while (prev < keepFrom &&
           !entry.keepFrom.compare_exchange_weak(
                   prev, keepFrom, std::memory_order_acq_rel)) {
    }
    SharedLog::Impl& d = *log->impl;
    std::lock_guard<std::mutex> lk(d.streamMutex);
    d.reclaimLocked();
}

uint64_t Stream::RetainedBytes() const {
    const LSN durable = log->Durable();
    const LSN from = std::max(entry.keepFrom.load(std::memory_order_acquire),
                              log->Start());
    return durable > from ? durable - from : 0;
}

Status Stream::NewReader(LSN from, std::unique_ptr<LogReader>& out) const {
    return log->impl->newReader(log, {{entry.id, entry.name}}, from, out);
}

SharedLog::SharedLog(std::unique_ptr<Impl> impl) : impl(std::move(impl)) {
}

SharedLog::~SharedLog() {
    // A callback that owned the last reference ran inside fire() on a
    // flusher, which cannot join itself. A thread of its own takes the
    // Impl and the teardown; the flusher returns through fire() and
    // flusherLoop touching only the Impl, sees stopping, drains and exits
    // into that thread's join. A WaitDurable leader or a NotifyDurable
    // caller holds a reference for the call, so the last one never drops
    // there.
    if (impl->onFlusher()) {
        std::thread([impl = std::move(impl)] { impl->shutdown(); }).detach();
        return;
    }
    impl->shutdown();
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
    d.reclaimLocked();
    return Status::OK();
}

Status SharedLog::NewReader(LSN from, std::unique_ptr<LogReader>& out) const {
    Impl& d = *impl;
    std::map<uint32_t, std::string> streams;
    {
        std::lock_guard<std::mutex> lk(d.streamMutex);
        for (const auto& [id, e] : d.streams) {
            streams.emplace(id, e->name);
        }
    }
    return d.newReader(shared_from_this(), std::move(streams), from, out);
}

LSN SharedLog::Durable() const {
    return impl->ring->Durable();
}

LSN SharedLog::Start() const {
    return impl->dir->Start();
}

void SharedLog::NotifyDurable(LSN lsn, std::function<void(Status)> fn) {
    Impl& d = *impl;
    {
        std::lock_guard<std::mutex> lk(d.notifyMutex);
        d.pending.emplace(lsn, std::move(fn));
        d.nPending.store(d.pending.size(), std::memory_order_relaxed);
    }
    // Drains inline when lsn is already durable, and otherwise closes the
    // race with a publish that ran before the registration was visible.
    d.notifyDurable();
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
