// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "journal/chunk_ring.h"

#include <cassert>
#include <cstdlib>
#include <cstring>
#include <thread>

namespace magma::journal::detail {

namespace {

using Clock = std::chrono::steady_clock;

enum ChunkState : uint32_t { Free = 0, Active = 1, Sealed = 2 };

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

// A small number fixed per thread, for striping.
uint32_t ThreadIndex() {
    static std::atomic<uint32_t> next{0};
    static thread_local const uint32_t mine =
            next.fetch_add(1, std::memory_order_relaxed);
    return mine;
}

} // namespace

struct alignas(HotLine) ChunkRing::Chunk {
    // Reservation cursor. Writers fetch_add. Reset only by rotate.
    alignas(HotLine) std::atomic<uint64_t> tail{0};
    // Bytes fully copied into this chunk.
    alignas(HotLine) std::atomic<uint64_t> committed{0};
    alignas(HotLine) std::atomic<uint32_t> state{Free};
    // A WaitDurable caller sleeps on this generation while it is open: it
    // opens the batch window and has woken the napping flushers. Reset by
    // rotate.
    mutable std::atomic<bool> awaited{false};
    // Rotate() calls that hold a pointer to this chunk. Appends take none
    // (see AppendWith).
    alignas(HotLine) std::atomic<uint64_t> pins{0};
    // Generation this slot serves. Stored before rotate waits for pins to
    // drain, so a Rotate that pins late always sees the mismatch.
    alignas(HotLine) std::atomic<uint64_t> gen{0};
    // Bumped by every publish of this slot, success or failure. Waiters
    // for an LSN in the chunk sleep on one, and each counts itself in and
    // out, so nothing read per append shares these lines. Striped by thread:
    // a chunk's waiters arrive together, and on one futex word they queue
    // on one kernel hash-bucket lock.
    struct alignas(HotLine) Published {
        WakeWord word;
    };
    static constexpr uint32_t WakeStripes = 4;
    Published published[WakeStripes];
    const WakeWord& publishedFor(uint32_t thread) const {
        return published[thread % WakeStripes].word;
    }

    // Written only by the closer (or the constructor) before the chunk is
    // made active; read by writers and the flusher after that. A waiter
    // reads base without a pin, so it is atomic against the next rotate.
    alignas(HotLine) std::atomic<LSN> base{0};
    uint64_t end{0};
    // What Durable() becomes once this chunk publishes: base + end, or the
    // next segment's first record position when the chunk ends a segment
    // (the unwritten rest is skipped, and a reader may start at Durable()).
    LSN durableTo{0};
    bool sealsSegment{false};
    Clock::time_point activated;
    // Set by Publish once the chunk's write returns, for whichever Publish
    // reaches it in generation order. Guarded by publishMutex.
    bool written{false};
    Status writeStatus;
    Clock::time_point writtenAt;
    std::byte* data{nullptr};
};

struct ChunkRing::Counters {
    // Counted on every append, so striped by thread: one line shared by
    // every appender would bounce between cores on each record.
    struct alignas(64) AppendStripe {
        std::atomic<uint64_t> nAppends{0};
        std::atomic<uint64_t> nAppendBytes{0};
    };
    static constexpr uint32_t NumStripes = 16;
    AppendStripe appends[NumStripes];

    AppendStripe& stripe() {
        return appends[ThreadIndex() % NumStripes];
    }

    alignas(64) std::atomic<uint64_t> nForcedSeals{0};
    std::atomic<uint64_t> nBackpressureWaits{0};
    std::atomic<uint64_t> nRotationSpins{0};
    alignas(64) std::atomic<uint64_t> sealWaitUsMax{0};
    std::atomic<uint64_t> sealWaitUsTotal{0};
    std::atomic<uint64_t> publishWaitUsMax{0};
    std::atomic<uint64_t> publishWaitUsTotal{0};
};

ChunkRing::Flush::Flush(Chunk& c, uint64_t g) : chunk(&c), gen(g) {
}

ChunkRing::Flush::Flush(Flush&& o) noexcept : chunk(o.chunk), gen(o.gen) {
    o.chunk = nullptr;
}

ChunkRing::Flush::~Flush() {
    assert(chunk == nullptr && "Flush dropped without Publish");
}

LSN ChunkRing::Flush::Base() const {
    return chunk->base.load(std::memory_order_relaxed);
}

Slice ChunkRing::Flush::Bytes() const {
    return Slice(reinterpret_cast<const char*>(chunk->data),
                 AlignUp(chunk->end, BlockSize));
}

bool ChunkRing::Flush::SealsSegment() const {
    return chunk->sealsSegment;
}

ChunkRing::ChunkRing(const Geometry& geometry,
                     uint32_t numChunks,
                     uint32_t maxInFlight,
                     BatchWindow window,
                     uint32_t epoch,
                     LSN base)
    : geometry(geometry),
      numChunks(numChunks),
      maxInFlight(maxInFlight),
      window(window),
      epoch(epoch),
      chunks(new Chunk[numChunks]),
      durable(base),
      counters(std::make_unique<Counters>()) {
    for (uint32_t i = 0; i < numChunks; i++) {
        Chunk& c = chunks[i];
        void* p = nullptr;
        if (posix_memalign(&p, BlockSize, geometry.chunkSize) != 0) {
            throw std::bad_alloc();
        }
        memset(p, 0, geometry.chunkSize);
        c.data = static_cast<std::byte*>(p);
        // Inactive slots look closed, so a stale reservation cannot fit.
        c.tail.store(geometry.chunkSize, std::memory_order_relaxed);
        c.gen.store(~0ull, std::memory_order_relaxed);
    }
    Chunk& first = chunks[0];
    first.gen.store(0, std::memory_order_relaxed);
    first.base.store(base, std::memory_order_relaxed);
    first.tail.store(0, std::memory_order_relaxed);
    first.activated = Clock::now();
    first.state.store(Active, std::memory_order_release);
}

ChunkRing::~ChunkRing() {
    for (uint32_t i = 0; i < numChunks; i++) {
        free(chunks[i].data);
    }
}

ChunkRing::Chunk& ChunkRing::slot(uint64_t gen) const {
    return chunks[gen % numChunks];
}

void ChunkRing::rotate(Chunk& closing, bool endSegment) {
    const uint64_t g = closing.gen.load(std::memory_order_relaxed);
    Chunk& n = slot(g + 1);
    uint32_t st = n.state.load(std::memory_order_acquire);
    while (st != Free) {
        counters->nBackpressureWaits.fetch_add(1, std::memory_order_relaxed);
        n.state.wait(st, std::memory_order_acquire);
        st = n.state.load(std::memory_order_acquire);
    }
    // Invalidate the slot for a stale Rotate before draining pins: with
    // both sides sequentially consistent, a Rotate either pins before
    // this store and is waited for, or sees the new generation and leaves.
    n.gen.store(g + 1, std::memory_order_seq_cst);
    while (n.pins.load(std::memory_order_seq_cst) != 0) {
        CpuRelax();
    }
    // A block-aligned end short of capacity gets an empty pad record, so
    // recovery can tell it from a chunk torn at that block (see
    // RecordFlags::Pad). The closer owns [end, capacity): no copy races it.
    const LSN closingBase = closing.base.load(std::memory_order_relaxed);
    if (endSegment) {
        FinishRecord(closing.data + closing.end,
                     closingBase + closing.end,
                     PadStreamId,
                     0,
                     SegmentEnd,
                     epoch,
                     0);
        closing.end += RecordHeaderSize;
        closing.committed.fetch_add(RecordHeaderSize,
                                    std::memory_order_release);
    } else if (closing.end % BlockSize == 0 &&
               closing.end < geometry.chunkSize) {
        EncodeRecord(closing.data + closing.end,
                     closingBase + closing.end,
                     PadStreamId,
                     0,
                     Pad,
                     epoch,
                     Slice());
        closing.end += RecordHeaderSize;
        closing.committed.fetch_add(RecordHeaderSize,
                                    std::memory_order_release);
    }
    const LSN nextBase =
            endSegment ? geometry.NextSegmentBase(closingBase)
                       : geometry.NextChunkBase(closingBase + closing.end);
    closing.sealsSegment = endSegment;
    closing.durableTo = endSegment ? nextBase : closingBase + closing.end;
    n.base.store(nextBase, std::memory_order_relaxed);
    n.end = 0;
    n.committed.store(0, std::memory_order_relaxed);
    n.activated = Clock::now();
    n.awaited.store(false, std::memory_order_relaxed);
    n.state.store(Active, std::memory_order_release);
    // Before the tail opens: a stale appender can reserve in g+1 as soon as
    // it does, and if it closes g+1 its activeGen store must come after
    // this one.
    activeGen.store(g + 1, std::memory_order_release);
    n.tail.store(0, std::memory_order_release);

    closing.state.store(Sealed, std::memory_order_release);
    closing.state.notify_all();
}

Status ChunkRing::Append(uint32_t streamId,
                         uint32_t txnSeq,
                         uint16_t flags,
                         Slice payload,
                         RecordSpan& span) {
    const auto copy = [&](LSN, char* dst) {
        if (payload.Len()) {
            memcpy(dst, payload.Data(), payload.Len());
        }
        return Status::OK();
    };
    return AppendWith(streamId,
                      txnSeq,
                      flags,
                      static_cast<uint32_t>(payload.Len()),
                      FillRef(copy),
                      span);
}

Status ChunkRing::AppendWith(uint32_t streamId,
                             uint32_t txnSeq,
                             uint16_t flags,
                             uint32_t len,
                             FillRef fill,
                             RecordSpan& span) {
    if (failed.load(std::memory_order_acquire)) {
        return Failure();
    }
    const uint64_t n = RecordSize(len);
    const uint64_t capacity = geometry.chunkSize;
    // No pin and no generation check: a slot that is not active has its
    // tail at or past capacity, so a stale reservation fails, and one that
    // succeeds is a real reservation in whatever generation the slot now
    // serves (rotate opens the tail last, with release). The slot cannot be
    // recycled until our bytes are counted in `committed`.
    for (;;) {
        const uint64_t idx = activeGen.load(std::memory_order_acquire);
        Chunk& c = slot(idx);
        const uint64_t pos = c.tail.fetch_add(n, std::memory_order_acq_rel);

        if (pos + n <= capacity) {
            const LSN lsn = c.base.load(std::memory_order_relaxed) + pos;
            std::byte* dst = c.data + pos;
            const Status filled =
                    fill(lsn, reinterpret_cast<char*>(dst + RecordHeaderSize));
            if (filled) {
                FinishRecord(dst, lsn, streamId, txnSeq, flags, epoch, len);
            } else {
                AbortRecord(dst, lsn, streamId, txnSeq, epoch, len);
            }
            const bool exactFit = pos + n == capacity;
            c.committed.fetch_add(n, std::memory_order_release);
            if (pos == 0) {
                recordsWake.Bump();
            }
            if (filled) {
                Counters::AppendStripe& k = counters->stripe();
                k.nAppends.fetch_add(1, std::memory_order_relaxed);
                k.nAppendBytes.fetch_add(n, std::memory_order_relaxed);
            }
            span = {lsn, lsn + n};
            if (exactFit) {
                // No later reservation can land inside this chunk, so this
                // writer is its closer.
                c.end = capacity;
                rotate(c);
            }
            return filled;
        }

        if (pos < capacity) {
            // Unique closer: exactly one reservation moves tail from below
            // capacity to at or above it.
            c.end = pos;
            rotate(c);
        } else {
            // Someone else is closing; wait for the new generation.
            counters->nRotationSpins.fetch_add(1, std::memory_order_relaxed);
            for (int i = 0; i < 64; i++) {
                if (activeGen.load(std::memory_order_acquire) != idx) {
                    break;
                }
                CpuRelax();
            }
            if (activeGen.load(std::memory_order_acquire) == idx) {
                std::this_thread::yield();
            }
        }
        if (failed.load(std::memory_order_acquire)) {
            return Failure();
        }
    }
}

Status ChunkRing::Rotate(LSN& newSegmentStart, bool& rotated) {
    const uint64_t capacity = geometry.chunkSize;
    for (;;) {
        if (failed.load(std::memory_order_acquire)) {
            return Failure();
        }
        const uint64_t idx = activeGen.load(std::memory_order_acquire);
        Chunk& c = slot(idx);
        c.pins.fetch_add(1, std::memory_order_seq_cst);
        if (c.gen.load(std::memory_order_seq_cst) != idx) {
            c.pins.fetch_sub(1, std::memory_order_release);
            continue;
        }
        const LSN base = c.base.load(std::memory_order_relaxed);
        const uint64_t segment = geometry.SegmentOf(base);
        if (base == geometry.SegmentStart(segment) + SegmentHeaderSize &&
            c.tail.load(std::memory_order_acquire) == 0) {
            c.pins.fetch_sub(1, std::memory_order_release);
            newSegmentStart = geometry.SegmentStart(segment);
            rotated = false;
            return Status::OK();
        }
        const uint64_t pos =
                c.tail.fetch_add(capacity, std::memory_order_acq_rel);
        if (pos >= capacity) {
            // A writer is closing this chunk: wait for the next one.
            c.pins.fetch_sub(1, std::memory_order_release);
            while (activeGen.load(std::memory_order_acquire) == idx &&
                   !failed.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            continue;
        }
        // The unique closer, as in Append. The marker needs room in the
        // chunk; when the last record leaves none, seal it plainly and
        // end the segment in the next chunk, which is empty.
        c.end = pos;
        const bool room = pos + RecordHeaderSize <= capacity;
        rotate(c, room);
        c.pins.fetch_sub(1, std::memory_order_release);
        recordsWake.Bump();
        if (room) {
            newSegmentStart = geometry.SegmentStart(segment + 1);
            rotated = true;
            return Status::OK();
        }
    }
}

bool ChunkRing::forceSeal(Chunk& c) {
    const uint64_t pos =
            c.tail.fetch_add(geometry.chunkSize, std::memory_order_acq_rel);
    if (pos >= geometry.chunkSize) {
        return false; // a writer beat us to it
    }
    c.end = pos;
    rotate(c);
    counters->nForcedSeals.fetch_add(1, std::memory_order_relaxed);
    return true;
}

bool ChunkRing::windowOpen(const Chunk& c) const {
    if (c.awaited.load(std::memory_order_acquire)) {
        return true;
    }
    const auto age = std::chrono::duration_cast<std::chrono::microseconds>(
            Clock::now() - c.activated);
    const uint64_t have = c.committed.load(std::memory_order_acquire);
    const bool tooSoon = age < window.minInterval;
    const bool tooSmall = window.minBytes && have < window.minBytes &&
                          age < window.minInterval * 8;
    return !(tooSoon || tooSmall);
}

std::optional<ChunkRing::Flush> ChunkRing::TryClaim(Urgency urgency) {
    Chunk* c = nullptr;
    uint64_t g = 0;
    {
        // try_lock, never block: a waiting writer must not convoy behind
        // every other waiting writer just to discover there is no work.
        if (!claimMutex.try_lock()) {
            return std::nullopt;
        }
        std::lock_guard<std::mutex> lk(claimMutex, std::adopt_lock);
        if (inFlight.load(std::memory_order_relaxed) >= maxInFlight) {
            return std::nullopt;
        }
        g = claimGen.load(std::memory_order_relaxed);
        Chunk& cc = slot(g);
        if (cc.gen.load(std::memory_order_acquire) != g) {
            return std::nullopt; // generation g does not exist yet
        }
        const uint32_t st = cc.state.load(std::memory_order_acquire);
        if (st == Free) {
            return std::nullopt;
        }
        if (st == Active) {
            if (cc.committed.load(std::memory_order_acquire) == 0) {
                return std::nullopt;
            }
            // Hold the chunk open for the batch window so commits gather
            // into one write. Sealing on the very first commit produces
            // batches of one and drives the sync rate straight back up.
            if (urgency == Urgency::Batched && !windowOpen(cc)) {
                return std::nullopt;
            }
            forceSeal(cc);
        }
        claimGen.store(g + 1, std::memory_order_relaxed);
        inFlight.fetch_add(1, std::memory_order_acq_rel);
        c = &cc;
    }

    // A natural closer may still be inside rotate(), and writers may still
    // be copying their reservations.
    const auto t0 = Clock::now();
    while (c->state.load(std::memory_order_acquire) != Sealed) {
        CpuRelax();
    }
    while (c->committed.load(std::memory_order_acquire) < c->end) {
        CpuRelax();
    }
    bump(counters->sealWaitUsMax, counters->sealWaitUsTotal, usSince(t0));

    const uint64_t padded = AlignUp(c->end, BlockSize);
    if (padded > c->end) {
        memset(c->data + c->end, 0, padded - c->end);
    }
    return Flush(*c, g);
}

void ChunkRing::Publish(Flush&& flush, const Status& writeStatus) {
    Chunk& mine = *flush.chunk;
    flush.chunk = nullptr;

    // Durability is published strictly in generation order, so a reader
    // never sees a hole. Writes finish out of order (striped devices), and
    // a flusher that waited here for the ones ahead would hold its write
    // slot idle; instead the write that completes the head publishes the
    // whole written prefix.
    // Waking sleepers is a syscall per chunk; done under the lock it would
    // queue every other flusher's Publish behind it.
    uint64_t first;
    uint64_t last;
    {
        std::lock_guard<std::mutex> lk(publishMutex);
        first = publishGen.load(std::memory_order_relaxed);
        mine.written = true;
        mine.writeStatus = writeStatus;
        mine.writtenAt = Clock::now();
        for (;;) {
            const uint64_t g = publishGen.load(std::memory_order_relaxed);
            Chunk& c = slot(g);
            if (c.gen.load(std::memory_order_acquire) != g || !c.written) {
                break;
            }
            c.written = false;
            bump(counters->publishWaitUsMax,
                 counters->publishWaitUsTotal,
                 usSince(c.writtenAt));
            if (!c.writeStatus) {
                std::lock_guard<std::mutex> fl(failureMutex);
                if (!failed.load(std::memory_order_relaxed)) {
                    failure = c.writeStatus;
                    failed.store(true, std::memory_order_release);
                }
            } else if (!failed.load(std::memory_order_acquire)) {
                durable.store(c.durableTo, std::memory_order_release);
            }
            c.writeStatus = Status::OK();
            c.state.store(Free, std::memory_order_release);
            publishGen.store(g + 1, std::memory_order_release);
        }
        last = publishGen.load(std::memory_order_relaxed);
    }
    // A slot may already serve a later generation: its waiters then see a
    // spurious wake and re-check.
    for (uint64_t g = first; g < last; ++g) {
        Chunk& c = slot(g);
        for (auto& p : c.published) {
            p.word.Bump();
        }
        c.state.notify_all();
    }
    // A chunk stays in flight until it publishes, not until its write
    // returns: else a flusher that finished out of order claims at once,
    // seals the active chunk early and writes smaller batches.
    // After the wakes: the ring may be destroyed once Drained() holds.
    if (last > first) {
        inFlight.fetch_sub(static_cast<uint32_t>(last - first),
                           std::memory_order_acq_rel);
    }
}

LSN ChunkRing::Durable() const {
    return durable.load(std::memory_order_acquire);
}

const ChunkRing::Chunk* ChunkRing::holding(LSN lsn) const {
    // Newest first. A slot seen Active or Sealed under its generation has
    // that generation's base (rotate stores base before the state), or a
    // later generation's, which lies past lsn, so the first base below
    // lsn is the chunk holding it.
    const uint64_t active = activeGen.load(std::memory_order_acquire);
    const uint64_t oldest = publishGen.load(std::memory_order_acquire);
    for (uint64_t g = active + 1; g-- > oldest;) {
        const Chunk& c = slot(g);
        if (c.gen.load(std::memory_order_acquire) != g ||
            c.state.load(std::memory_order_acquire) == Free) {
            continue;
        }
        if (c.base.load(std::memory_order_relaxed) < lsn) {
            return &c;
        }
    }
    return nullptr;
}

void ChunkRing::WaitDurable(LSN lsn) const {
    while (durable.load(std::memory_order_acquire) < lsn &&
           !failed.load(std::memory_order_acquire)) {
        const Chunk* c = holding(lsn);
        if (c == nullptr) {
            // Published between the two loads; the next load sees it.
            CpuRelax();
            continue;
        }
        const WakeWord& published = c->publishedFor(ThreadIndex());
        const uint32_t seq = published.Load();
        if (durable.load(std::memory_order_acquire) >= lsn ||
            failed.load(std::memory_order_acquire)) {
            return;
        }
        // A sleeper on a still-open chunk opens its batch window (else a
        // waiter that lost the claim race to a batching flusher sleeps until
        // the window expires) and wakes napping flushers (else the chunk can
        // sit unclaimed for a whole nap). A claimed chunk needs no one. Once
        // per generation: every waiter writing one shared word would bounce
        // it between cores on every commit.
        if (c->state.load(std::memory_order_acquire) == Active &&
            !c->awaited.load(std::memory_order_relaxed) &&
            !c->awaited.exchange(true, std::memory_order_acq_rel)) {
            napWake.Bump();
        }
        published.Wait(seq);
    }
}

uint32_t ChunkRing::InFlight() const {
    return inFlight.load(std::memory_order_acquire);
}

bool ChunkRing::Failed() const {
    return failed.load(std::memory_order_acquire);
}

Status ChunkRing::Failure() const {
    if (!Failed()) {
        return Status::OK();
    }
    std::lock_guard<std::mutex> lk(failureMutex);
    return failure;
}

bool ChunkRing::Drained() const {
    if (inFlight.load(std::memory_order_acquire) != 0) {
        return false;
    }
    const uint64_t g = claimGen.load(std::memory_order_acquire);
    const Chunk& c = slot(g);
    if (c.gen.load(std::memory_order_acquire) != g) {
        return true;
    }
    const uint32_t st = c.state.load(std::memory_order_acquire);
    return st == Free ||
           (st == Active && c.committed.load(std::memory_order_acquire) == 0);
}

void ChunkRing::WaitForRecords(const std::atomic<bool>& stopping) const {
    // Word before state: a record or stop that the checks miss has bumped
    // the word since, so the wait returns.
    const uint32_t seen = recordsWake.Load();
    if (Drained() && !stopping.load(std::memory_order_acquire)) {
        recordsWake.Wait(seen);
    }
}

void ChunkRing::Nap(std::chrono::microseconds d) const {
    napWake.WaitFor(napWake.Load(), d);
}

void ChunkRing::WakeFlushers() {
    recordsWake.Bump();
}

void ChunkRing::AddStats(Stats& s) const {
    const Counters& k = *counters;
    for (const Counters::AppendStripe& a : k.appends) {
        s.NAppends += a.nAppends.load(std::memory_order_relaxed);
        s.NAppendBytes += a.nAppendBytes.load(std::memory_order_relaxed);
    }
    s.NForcedSeals += k.nForcedSeals.load(std::memory_order_relaxed);
    s.NBackpressureWaits +=
            k.nBackpressureWaits.load(std::memory_order_relaxed);
    s.NRotationSpins += k.nRotationSpins.load(std::memory_order_relaxed);
    s.SealWaitUsMax = std::max(s.SealWaitUsMax,
                               k.sealWaitUsMax.load(std::memory_order_relaxed));
    s.SealWaitUsTotal += k.sealWaitUsTotal.load(std::memory_order_relaxed);
    s.PublishWaitUsMax =
            std::max(s.PublishWaitUsMax,
                     k.publishWaitUsMax.load(std::memory_order_relaxed));
    s.PublishWaitUsTotal +=
            k.publishWaitUsTotal.load(std::memory_order_relaxed);
    s.Durable = Durable();
}

} // namespace magma::journal::detail
