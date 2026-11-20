// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "journal/journal.h"

#include "journal/chunk_ring.h"
#include "journal/log_directory.h"
#include "journal/thread_name.h"

#include <algorithm>
#include <cstring>
#include <map>
#include <mutex>
#include <set>
#include <thread>
#include <vector>

namespace magma::journal {

namespace detail {

// Written on every append. Own cache line, so appends to different streams do
// not bounce a line shared by small heap neighbours.
struct alignas(64) StreamEntry {
    explicit StreamEntry(uint32_t id) : id(id) {
    }
    const uint32_t id;
    std::atomic<LSN> tail{0};
    std::atomic<uint32_t> txnSeq{0};
};

} // namespace detail

using namespace detail;

struct Journal::Impl {
    Config config;
    Geometry geometry;
    std::unique_ptr<LogDirectory> dir;
    std::unique_ptr<ChunkRing> ring;
    LSN recoveredTail{0};
    // Config::ReadOnly: there is no ring. Durable() is where a writer's next
    // chunk would begin, as at the start of a read-write open, and readers stop
    // at the recovered tail, since the bytes between may be a torn chunk.
    LSN readOnlyDurable{0};
    LSN readOnlyTail{0};
    RecoveryStop recoveryStop{RecoveryStop::EmptyLog};

    std::mutex streamMutex;
    std::set<uint32_t> openStreams;
    std::atomic<LSN> keepFrom{0};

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
        // Publishing a chunk that ends a segment moves Durable() into the
        // next one, so that segment must exist by then.
        Status s;
        if (flush->SealsSegment()) {
            s = dir->EnsureSegment(geometry.SegmentOf(flush->Base()) + 1);
        }
        if (s) {
            s = dir->Write(flush->Base(), flush->Bytes());
        }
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
            if (ring->Failed()) {
                return ring->Failure();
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

    // Background flushers poll the same claim path as inline leaders. After
    // a write they poll briefly, then nap: a commit with nothing in flight
    // writes its own chunk inline, and one that sleeps behind a write wakes
    // a napping flusher (ChunkRing::Nap), so the nap is off its critical
    // path. Polling longer only races lone writers for their own chunks.
    // After ~100 ms without a write of their own they sleep until a record
    // arrives, so an idle journal costs no CPU, and the wake costs an
    // appender at most once per such idle period.
    void flusherLoop() {
        const auto nap = std::clamp(config.MinFlushInterval,
                                    std::chrono::microseconds(10),
                                    std::chrono::microseconds(200));
        constexpr uint32_t spins = 16;
        const uint32_t parkAfter =
                spins + uint32_t(std::chrono::microseconds(100'000) / nap);
        uint32_t idle = 0;
        while (!stopping.load(std::memory_order_acquire)) {
            if (flushOnce(ChunkRing::Urgency::Batched)) {
                idle = 0;
                continue;
            }
            if (++idle < spins) {
                CpuRelax();
            } else if (idle < parkAfter) {
                ring->Nap(nap);
            } else {
                ring->WaitForRecords(stopping);
                idle = 0;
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

    // The destructor body: stops the flushers, fires what is left and
    // closes the directory.
    void shutdown() {
        stopping.store(true, std::memory_order_release);
        if (ring) {
            ring->WakeFlushers();
        }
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
                        "Journal: closed before the LSN was appended"));
        }
        dir.reset();
        ring.reset();
    }

    // Reclaims whatever the caller has released. The floor stays inside the
    // segment holding the last durable byte: segments past it may still be
    // written into, and recovery finds the tail only in a segment that
    // exists. When Durable() is a segment's first record position, that
    // segment exists and holds nothing yet, so everything before it can go.
    void reclaim() {
        const LSN durable = ring->Durable();
        const bool emptySegment =
                durable == geometry.SegmentStart(geometry.SegmentOf(durable)) +
                                   SegmentHeaderSize;
        const LSN floor = std::min(keepFrom.load(std::memory_order_acquire),
                                   emptySegment ? durable : durable - 1);
        if (geometry.SegmentOf(floor) > geometry.SegmentOf(dir->Start())) {
            dir->Reclaim(floor);
        }
    }
};

struct Reader::Impl {
    std::shared_ptr<const Journal> log; // keeps `dir` alive
    const LogDirectory* dir;
    std::unique_ptr<Scanner> scan;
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
    uint32_t streamId{0};
    Status status;

    // Moves to the next complete record, or ends the read and classifies
    // why.
    void advance() {
        for (; scan->Valid(); scan->Next()) {
            const RecordHeader& h = scan->Header();
            if (h.StreamId == PadStreamId) {
                uint32_t aborted = 0;
                if (ParseAbort(h, scan->Payload(), aborted)) {
                    partial.erase({aborted, h.TxnSeq});
                }
                continue;
            }
            streamId = h.StreamId;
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
                                "Journal: records below " +
                                        std::to_string(from) +
                                        " were reclaimed during the read");
            } else {
                status = Status(
                        Status::Corruption,
                        "Journal: log ends at " + std::to_string(scan->Tail()) +
                                " (" + StopName(scan->Stop()) +
                                ") below durable " + std::to_string(bound));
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

Reader::Reader(std::unique_ptr<Impl> impl) : impl(std::move(impl)) {
}

Reader::~Reader() = default;

bool Reader::Valid() const {
    return impl->valid;
}

void Reader::Next() {
    impl->scan->Next();
    impl->advance();
}

LSN Reader::Begin() const {
    return impl->begin;
}

LSN Reader::End() const {
    return impl->end;
}

LSN Reader::ResumeFrom() const {
    const Impl& d = *impl;
    LSN at = d.scan->ReachedBound() ? d.bound : d.scan->Tail();
    for (const auto& [key, p] : d.partial) {
        at = std::min(at, p.begin);
    }
    return at;
}

Slice Reader::Payload() const {
    return impl->payload;
}

uint32_t Reader::StreamId() const {
    return impl->streamId;
}

Status Reader::GetStatus() const {
    return impl->status;
}

namespace {

Status validate(const Config& c) {
    if (c.Path.empty()) {
        return Status(Status::Invalid, "Journal: Path is empty");
    }
    if (c.ChunkSize % BlockSize != 0 || c.ChunkSize < 64 * 1024) {
        return Status(Status::Invalid,
                      "Journal: ChunkSize must be a multiple of 4096 and "
                      "at least 64 KiB");
    }
    if (c.SegmentSize % BlockSize != 0 || c.SegmentSize < 4ull * c.ChunkSize) {
        return Status(Status::Invalid,
                      "Journal: SegmentSize must be 4096-aligned and at "
                      "least four chunks");
    }
    if (c.NumChunks < 2) {
        return Status(Status::Invalid, "Journal: NumChunks must be >= 2");
    }
    if (c.MinFlushInterval.count() < 0) {
        return Status(Status::Invalid, "Journal: negative MinFlushInterval");
    }
    return Status::OK();
}

} // namespace

static Status ReadOnlyStatus() {
    return Status(Status::ReadOnly, "Journal: opened read-only");
}

Stream::Stream(std::shared_ptr<Journal> log, std::unique_ptr<StreamEntry> entry)
    : log(std::move(log)), entry(std::move(entry)) {
}

Stream::~Stream() {
    std::lock_guard<std::mutex> lk(log->impl->streamMutex);
    log->impl->openStreams.erase(entry->id);
}

Status Stream::Append(Slice payload, LSN& end) {
    const auto copy = [&payload](LSN, size_t offset, char* dst, size_t len) {
        if (len) {
            memcpy(dst, payload.Data() + offset, len);
        }
        return Status::OK();
    };
    return AppendWith(payload.Len(), copy, end);
}

Status Stream::AppendWith(size_t size, const FillFn& fill, LSN& end) {
    Journal::Impl& d = *log->impl;
    if (d.config.ReadOnly) {
        return ReadOnlyStatus();
    }
    const uint32_t seq = entry->txnSeq.fetch_add(1, std::memory_order_relaxed);
    const size_t maxPayload = d.geometry.MaxFragmentPayload();
    RecordSpan span{};
    size_t offset = 0;
    do {
        const size_t len = std::min(maxPayload, size - offset);
        uint16_t flags = 0;
        if (offset == 0) {
            flags |= FirstFragment;
        }
        if (offset + len == size) {
            flags |= LastFragment;
        }
        const auto fragment = [&](LSN lsn, char* dst) {
            return fill(lsn, offset, dst, len);
        };
        Status s = d.ring->AppendWith(entry->id,
                                      seq,
                                      flags,
                                      static_cast<uint32_t>(len),
                                      FillRef(fragment),
                                      span);
        if (!s) {
            return s;
        }
        offset += len;
    } while (offset < size);
    end = span.end;
    LSN prev = entry->tail.load(std::memory_order_relaxed);
    while (prev < end && !entry->tail.compare_exchange_weak(
                                 prev, end, std::memory_order_release)) {
    }
    return Status::OK();
}

LSN Stream::Tail() const {
    return entry->tail.load(std::memory_order_acquire);
}

Status Stream::WaitDurable(LSN lsn) const {
    if (log->impl->config.ReadOnly) {
        return lsn <= log->Durable() ? Status::OK() : ReadOnlyStatus();
    }
    return log->impl->waitDurable(lsn);
}

Journal::Journal(std::unique_ptr<Impl> impl) : impl(std::move(impl)) {
}

Journal::~Journal() {
    // A callback that owned the last reference ran inside fire() on a
    // flusher, which cannot join itself. A thread of its own takes the
    // Impl and the teardown; the flusher returns through fire() and
    // flusherLoop touching only the Impl, sees stopping, drains and exits
    // into that thread's join. A WaitDurable leader or a NotifyDurable
    // caller holds a reference for the call, so the last one never drops
    // there.
    if (impl->onFlusher()) {
        std::thread([impl = std::move(impl)] {
            detail::SetThreadName("jnl:shutdown");
            impl->shutdown();
        }).detach();
        return;
    }
    impl->shutdown();
}

Status Journal::Open(Config config, std::shared_ptr<Journal>& out) {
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
    if (d.config.ReadOnly) {
        d.readOnlyDurable = rec.next;
        d.readOnlyTail =
                rec.stop == RecoveryStop::EmptyLog ? rec.next : rec.tail;
        out.reset(new Journal(std::move(impl)));
        return Status::OK();
    }

    const uint32_t maxInFlight = std::clamp<uint32_t>(
            d.config.NumFlushers, 1, d.config.NumChunks - 1);
    d.ring = std::make_unique<ChunkRing>(
            d.geometry,
            d.config.NumChunks,
            maxInFlight,
            BatchWindow{d.config.MinFlushInterval, d.config.MinFlushBytes},
            rec.epoch,
            rec.next);

    for (uint32_t i = 0; i < maxInFlight; i++) {
        d.flushers.emplace_back([p = &d, i] {
            detail::SetThreadName("jnl:flusher:" + std::to_string(i));
            p->flusherLoop();
        });
    }
    out.reset(new Journal(std::move(impl)));
    return Status::OK();
}

Status Journal::OpenStream(uint32_t id, std::unique_ptr<Stream>& out) {
    if (id == PadStreamId) {
        return Status(Status::Invalid, "Journal: stream id ~0u is reserved");
    }
    Impl& d = *impl;
    auto entry = std::make_unique<StreamEntry>(id);
    std::lock_guard<std::mutex> lk(d.streamMutex);
    if (!d.openStreams.insert(id).second) {
        return Status(Status::Invalid,
                      "Journal: stream " + std::to_string(id) +
                              " is already open");
    }
    out.reset(new Stream(shared_from_this(), std::move(entry)));
    return Status::OK();
}

Status Journal::NewReader(LSN from, std::unique_ptr<Reader>& out) const {
    const Impl& d = *impl;
    if (from < d.dir->Start()) {
        return Status(Status::NotFound,
                      "Journal: records below " + std::to_string(from) +
                              " were reclaimed");
    }
    const LSN durable = Durable();
    const LSN bound = d.config.ReadOnly ? d.readOnlyTail : durable;
    if (from > durable) {
        return Status(Status::Invalid,
                      "Journal: read from " + std::to_string(from) +
                              " is past durable " + std::to_string(durable));
    }
    auto reader = std::make_unique<Reader::Impl>();
    reader->log = shared_from_this();
    reader->dir = d.dir.get();
    reader->scan = d.dir->Scan(from, bound);
    reader->from = from;
    reader->bound = bound;
    reader->advance();
    if (!reader->valid && reader->status.ErrorCode() == Status::Corruption &&
        reader->scan->Tail() == from) {
        return Status(Status::Invalid,
                      "Journal: " + std::to_string(from) +
                              " is not a record boundary");
    }
    out.reset(new Reader(std::move(reader)));
    return Status::OK();
}

Status Journal::Rotate(LSN& newSegmentStart) {
    Impl& d = *impl;
    if (d.config.ReadOnly) {
        return ReadOnlyStatus();
    }
    bool rotated = false;
    return d.ring->Rotate(newSegmentStart, rotated);
}

Status Journal::Trim(LSN keepFrom) {
    Impl& d = *impl;
    if (d.config.ReadOnly) {
        return ReadOnlyStatus();
    }
    LSN prev = d.keepFrom.load(std::memory_order_relaxed);
    while (prev < keepFrom &&
           !d.keepFrom.compare_exchange_weak(
                   prev, keepFrom, std::memory_order_acq_rel)) {
    }
    d.reclaim();
    return Status::OK();
}

uint64_t Journal::RetainedBytes() const {
    const LSN durable = Durable();
    const LSN from =
            std::max(impl->keepFrom.load(std::memory_order_acquire), Start());
    return durable > from ? durable - from : 0;
}

LSN Journal::Durable() const {
    if (impl->config.ReadOnly) {
        return impl->readOnlyDurable;
    }
    return impl->ring->Durable();
}

LSN Journal::Start() const {
    return impl->dir->Start();
}

void Journal::NotifyDurable(LSN lsn, std::function<void(Status)> fn) {
    Impl& d = *impl;
    if (d.config.ReadOnly) {
        fn(lsn <= Durable() ? Status::OK() : ReadOnlyStatus());
        return;
    }
    {
        std::lock_guard<std::mutex> lk(d.notifyMutex);
        d.pending.emplace(lsn, std::move(fn));
        d.nPending.store(d.pending.size(), std::memory_order_relaxed);
    }
    // Drains inline when lsn is already durable, and otherwise closes the
    // race with a publish that ran before the registration was visible.
    d.notifyDurable();
}

Stats Journal::GetStats() const {
    const Impl& d = *impl;
    Stats s;
    if (d.ring) {
        d.ring->AddStats(s);
    }
    s.Durable = Durable();
    d.dir->AddStats(s);
    s.NLeaderFlushes = d.nLeaderFlushes.load(std::memory_order_relaxed);
    s.NFollowerWaits = d.nFollowerWaits.load(std::memory_order_relaxed);
    s.RecoveredTail = d.recoveredTail;
    s.RecoveryStopReason = d.recoveryStop;
    return s;
}

} // namespace magma::journal
