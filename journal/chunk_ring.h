// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// ChunkRing: the in-memory log, from Append to Durable. Internal; no IO.
//
// Slot g % numChunks serves one generation g at a time:
//
//   Free --rotate--> Active --close--> Sealed --claim--> (in flight)
//        <---------------------------- publish ------------------+
//
// Invariants:
//  - Exactly one thread closes g: the first whose fetch_add on the tail
//    crosses capacity. Only the closer rotates g+1 in.
//  - Only the active chunk's tail is below capacity, so a stale writer's
//    reservation fails or lands in the generation the slot now serves.
//  - A sealed chunk is claimed once and published only after all earlier
//    generations: Durable() advances in LSN order with no holes.
//  - Durable() never advances after a failed publish.
#pragma once

#include "journal/format.h"
#include "journal/wake_word.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>

#if defined(__x86_64__)
#include <emmintrin.h>
#endif

namespace journal::detail {

inline void CpuRelax() {
#if defined(__x86_64__)
    _mm_pause();
#elif defined(__aarch64__)
    asm volatile("yield" ::: "memory");
#endif
}

struct RecordSpan {
    LSN begin;
    LSN end;
};

// Runs once with a record's outcome: OK when durable, the write error, or
// Cancelled if the ring is destroyed first.
using DurableFn = std::function<void(Status)>;

// Non-owning ref to a `Status(LSN, char* dst)` that fills a reserved
// record's payload. Never stored, so an append allocates nothing.
class FillRef {
public:
    template <class F>
    explicit FillRef(const F& fn)
        : ctx(&fn), call([](const void* c, LSN lsn, char* dst) {
              return (*static_cast<const F*>(c))(lsn, dst);
          }) {
    }
    Status operator()(LSN lsn, char* dst) const {
        return call(ctx, lsn, dst);
    }

private:
    const void* ctx;
    Status (*call)(const void*, LSN, char*);
};

// Spacing for hot words: adjacent-line prefetch pairs 64-byte lines, so
// 64 bytes apart still false-shares.
inline constexpr size_t HotLine = 128;

struct BatchWindow {
    std::chrono::microseconds minInterval;
    uint32_t minBytes;
};

class ChunkRing {
public:
    struct Chunk; // defined in chunk_ring.cc

    // A sealed chunk claimed for writing. Move-only; must be handed back to
    // Publish exactly once.
    class Flush {
    public:
        Flush(Flush&&) noexcept;
        Flush(const Flush&) = delete;
        ~Flush();
        // LSN of the first byte; BlockSize aligned.
        LSN Base() const;
        // Zero padded to BlockSize, O_DIRECT aligned. Never crosses a segment.
        Slice Bytes() const;
        // Ends with a SegmentEnd marker: the next segment must exist before
        // this one is published.
        bool SealsSegment() const;

    private:
        friend class ChunkRing;
        Flush(Chunk& chunk, uint64_t gen);
        Chunk* chunk;
        uint64_t gen;
    };

    enum class Urgency {
        // Background flushers: respect the batch window.
        Batched,
        // A waiter needs durability now: seal whatever is there.
        Now,
    };

    // base: first LSN of generation 0 (Geometry::NextChunkBase of the
    // recovered tail). epoch: stamped into every record header.
    ChunkRing(const Geometry& geometry,
              uint32_t numChunks,
              uint32_t maxInFlight,
              BatchWindow window,
              uint32_t epoch,
              LSN base);
    ~ChunkRing();
    ChunkRing(const ChunkRing&) = delete;
    ChunkRing& operator=(const ChunkRing&) = delete;

    // Reserves and commits one record of `len` payload bytes. Wait-free
    // unless the chunk is full: the closer rotates, the rest spin briefly.
    // Blocks only for backpressure. Fails once the ring has failed.
    //
    // `fill` runs once with the record's LSN and its `len` payload bytes,
    // before the crc. It must be short (it delays the flush), must not throw
    // and must not touch the log. If it fails the record becomes an abort
    // pad, is published, `span` is set, the ring is not failed, and fill's
    // status is returned. Requires len <= geometry.MaxFragmentPayload().
    //
    // A non-null `onDurable` is moved onto the record's chunk if the record
    // is committed, and runs on the thread that publishes the chunk; it must
    // be short and must not call the ring. It opens the chunk's batch window
    // like a WaitDurable sleeper.
    Status AppendWith(uint32_t streamId,
                      uint32_t txnSeq,
                      uint16_t flags,
                      uint32_t len,
                      FillRef fill,
                      RecordSpan& span,
                      DurableFn* onDurable = nullptr);

    // AppendWith that copies `payload`.
    Status Append(uint32_t streamId,
                  uint32_t txnSeq,
                  uint16_t flags,
                  Slice payload,
                  RecordSpan& span);

    // Seals the active chunk with a SegmentEnd marker; every reservation
    // after return has LSN >= newSegmentStart (concurrent ones may land in
    // either chunk). If the active chunk is its segment's first and empty,
    // does nothing: `rotated` is false and newSegmentStart is that segment's
    // start. Blocks only for backpressure; fails once the ring has failed.
    Status Rotate(LSN& newSegmentStart, bool& rotated);

    // Claims the oldest generation with data, sealing it if still active and
    // `urgency` allows. Never blocks on the claim lock; the winner covers the
    // loser. Returns nothing if there is no data, the window is closed, or
    // maxInFlight chunks are unpublished. Spins until copies into it finish.
    std::optional<Flush> TryClaim(Urgency urgency);

    // Hands back a claimed chunk with its write status. Never waits: publishes
    // every written chunk at the ring's head in generation order; one behind
    // an unfinished write is left to that write's Publish.
    void Publish(Flush&& flush, const Status& writeStatus);

    LSN Durable() const;
    // Blocks until Durable() >= lsn or the ring has failed. Sleeps on the
    // chunk holding lsn, so a publish wakes only the waiters it satisfies.
    // A sleeper on an open chunk opens that chunk's batch window.
    void WaitDurable(LSN lsn) const;
    uint32_t InFlight() const;
    // OK until a publish fails, then that error forever.
    bool Failed() const;
    Status Failure() const;
    // True when nothing is sealed, in flight, or appended but unclaimed.
    // Meaningful only once no appender is running (shutdown).
    bool Drained() const;
    // Idle flusher sleep while drained, until a record lands in an empty
    // chunk, a Rotate, WakeFlushers or `stopping`. May return early.
    void WaitForRecords(const std::atomic<bool>& stopping) const;
    // Sleeps up to `d`; cut short when a WaitDurable sleeper arrives on an
    // unclaimed chunk.
    void Nap(std::chrono::microseconds d) const;
    // Call after setting the flag passed to WaitForRecords.
    void WakeFlushers();

    void AddStats(Stats& stats) const;

private:
    Chunk& slot(uint64_t gen) const;
    // The unpublished chunk whose bytes include lsn - 1; if none, the oldest
    // unpublished chunk; nullptr if every chunk has published. Sets gen to
    // the returned chunk's generation.
    const Chunk* holding(LSN lsn, uint64_t& gen) const;
    // Makes g+1 active; called only by g's closer. endSegment: add a
    // SegmentEnd marker (caller left room after `closing.end`) and start g+1
    // in the next segment.
    void rotate(Chunk& closing, bool endSegment = false);
    bool forceSeal(Chunk& chunk);
    bool windowOpen(const Chunk& chunk) const;
    // Pushes fn onto c's callbacks and opens c's batch window.
    void attachCallback(Chunk& c, DurableFn fn);

    const Geometry geometry;
    const uint32_t numChunks;
    const uint32_t maxInFlight;
    const BatchWindow window;
    const uint32_t epoch;

    std::unique_ptr<Chunk[]> chunks;
    // Read by every append and wait, set once: kept off the hot written lines.
    std::atomic<bool> failed{false};

    // Read by every append, written once per rotation.
    alignas(HotLine) std::atomic<uint64_t> activeGen{0};

    // Guards only the choice of the next generation to claim; the write
    // itself runs outside it so up to maxInFlight writes overlap.
    alignas(HotLine) std::mutex claimMutex;
    std::atomic<uint64_t> claimGen{0}; // advanced under claimMutex
    // Read by every waiter; off claimMutex's line, which every try writes.
    alignas(HotLine) std::atomic<uint32_t> inFlight{0};
    // Never held across a write.
    alignas(HotLine) std::mutex publishMutex;
    // Advanced under publishMutex; read by every wait (holding()).
    alignas(HotLine) std::atomic<uint64_t> publishGen{0};
    // Bumped by each chunk's first record: idle flushers sleep at no
    // per-append cost.
    alignas(HotLine) WakeWord recordsWake;
    // Bumped by the first WaitDurable sleeper on an open chunk, the one time
    // a napping flusher delays a commit.
    alignas(HotLine) mutable WakeWord napWake;
    // Bumped by each rotation and by failure: writers that find the active
    // chunk closing sleep here, since a full ring holds the closer for a
    // whole chunk write.
    alignas(HotLine) WakeWord rotatedWake;

    alignas(HotLine) std::atomic<LSN> durable{0};
    alignas(HotLine) mutable std::mutex failureMutex;
    Status failure; // guarded by failureMutex; set once

    struct Counters; // relaxed atomics, cache-line separated
    std::unique_ptr<Counters> counters;
};

} // namespace journal::detail
