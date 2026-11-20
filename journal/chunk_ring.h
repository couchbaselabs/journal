// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// ChunkRing: the in-memory part of the log, from Append to Durable. Internal.
//
// Owns every lock-free protocol in the library and does no IO, so it is
// tested with threads and a fake device (publish in any order).
//
// Chunk life cycle, one generation g at a time per slot g % numChunks:
//
//   Free --rotate--> Active --close--> Sealed --claim--> (in flight)
//        <---------------------------- publish ------------------+
//
// Invariants:
//  - Exactly one thread closes generation g: the one whose fetch_add on the
//    reservation cursor first crosses capacity (or a forced seal doing the
//    same fetch_add). The closer alone rotates g+1 in.
//  - Only the active chunk's reservation cursor is below capacity. A writer
//    descheduled between loading the active index and reserving either
//    fails the reservation and retries, or reserves in whatever generation
//    the slot then serves; either way it never writes into a chunk that is
//    sealed, in flight or free.
//  - A sealed chunk is claimed once (claim lock), written by one flusher,
//    and published only after every earlier generation has published:
//    Durable() advances in LSN order with no holes.
//  - Durable() never advances after a failed publish.
#pragma once

#include "journal/format.h"
#include "journal/wake_word.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>

#if defined(__x86_64__)
#include <emmintrin.h>
#endif

namespace magma::journal::detail {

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

// Non-owning reference to a callable `Status(LSN lsn, char* dst)`: fills the
// payload of a reserved record. Passed by value and never stored, so an
// append allocates nothing for it.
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

// Words written per chunk or per wait sit HotLine apart: Intel's
// adjacent-line prefetch couples lines in 128-byte pairs, so 64 bytes apart
// a write still invalidates the neighbour that every append or wait reads.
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
        // The chunk's bytes, zero padded up to BlockSize. Aligned for
        // O_DIRECT. Never crosses a segment (Geometry guarantees it).
        Slice Bytes() const;
        // The chunk ends with a SegmentEnd marker: the next segment must
        // exist before this one is published.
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

    // Reserve, fill, publish one physical record of `len` payload bytes.
    // Wait-free unless the active chunk is full: then the unique closer
    // rotates and the rest spin briefly on the new generation. Rotation
    // blocks only when the next slot is still sealed or in flight
    // (backpressure). Fails with the ring's error once it has failed.
    //
    // `fill` runs once, after the reservation and before the record is
    // counted as committed, with the record's LSN and exactly `len` bytes
    // inside the chunk. The crc is computed after it returns. It must be
    // short (it delays the chunk's flush), must not throw, and must not
    // touch the log. If it fails the span becomes an abort pad (see
    // AbortRecord), is published like any record, `span` is set, and the
    // ring is not failed: AppendWith returns fill's status.
    // Requires len <= geometry.MaxFragmentPayload().
    Status AppendWith(uint32_t streamId,
                      uint32_t txnSeq,
                      uint16_t flags,
                      uint32_t len,
                      FillRef fill,
                      RecordSpan& span);

    // AppendWith that copies `payload`.
    Status Append(uint32_t streamId,
                  uint32_t txnSeq,
                  uint16_t flags,
                  Slice payload,
                  RecordSpan& span);

    // Seals the active chunk with a SegmentEnd marker and starts the next at
    // the first record position of the next segment, so every reservation
    // made after this returns has an LSN >= newSegmentStart. Concurrent
    // appends land in either chunk. When the active chunk is the first of
    // its segment and nothing is reserved in it, nothing is done:
    // `rotated` is false and newSegmentStart is that segment's start.
    // Otherwise newSegmentStart is the next segment's start. Like an
    // append it blocks only for backpressure, and fails with the ring's
    // error once it has failed.
    Status Rotate(LSN& newSegmentStart, bool& rotated);

    // Claims the oldest generation that has data, sealing it if it is still
    // active (subject to `urgency`). Never blocks on the claim lock: a
    // waiter that loses the race is covered by the winner. Returns nothing
    // when there is no data, the window says wait, or maxInFlight claimed
    // chunks are not yet published. Waits (spinning) for in-progress copies
    // into the claimed chunk to finish.
    std::optional<Flush> TryClaim(Urgency urgency);

    // Returns a claimed chunk and its write's outcome. Never waits: it
    // publishes, in generation order, every written chunk at the head of
    // the ring (each advances Durable() to its end, or latches its failed
    // status, and frees its slot). A chunk behind an unfinished write is
    // left for that write's Publish.
    void Publish(Flush&& flush, const Status& writeStatus);

    LSN Durable() const;
    // Blocks until Durable() >= lsn or the ring has failed. Sleeps on the
    // chunk holding lsn, so a publish wakes only the waiters it satisfies.
    // A sleeper on an open chunk opens that chunk's batch window.
    void WaitDurable(LSN lsn) const;
    uint32_t InFlight() const;
    // OK until a publish fails; then that error, forever. Failed() is the
    // one-load check for hot loops.
    bool Failed() const;
    Status Failure() const;
    // True when nothing is sealed, in flight, or appended but unclaimed.
    // Meaningful only once no appender is running (shutdown).
    bool Drained() const;
    // For an idle flusher: sleeps while the ring is drained, until the next
    // record lands in an empty chunk, a Rotate, or WakeFlushers. Returns at
    // once if `stopping` is set. May return early.
    void WaitForRecords(const std::atomic<bool>& stopping) const;
    // For a flusher between polls: sleeps up to `d`, less if a writer starts
    // sleeping in WaitDurable on a chunk nobody has claimed.
    void Nap(std::chrono::microseconds d) const;
    // Call after setting the flag passed to WaitForRecords.
    void WakeFlushers();

    void AddStats(Stats& stats) const;

private:
    Chunk& slot(uint64_t gen) const;
    // The unpublished chunk whose bytes include lsn - 1, or nullptr once it
    // has published.
    const Chunk* holding(LSN lsn) const;
    // Prepares slot g+1 and makes it active. Only the closer of g calls it.
    // endSegment: close with a SegmentEnd marker and start g+1 in the next
    // segment. The caller has left room for the marker after `closing.end`.
    void rotate(Chunk& closing, bool endSegment = false);
    bool forceSeal(Chunk& chunk);
    bool windowOpen(const Chunk& chunk) const;

    const Geometry geometry;
    const uint32_t numChunks;
    const uint32_t maxInFlight;
    const BatchWindow window;
    const uint32_t epoch;

    std::unique_ptr<Chunk[]> chunks;
    // Read by every append and wait, set once: it lives with the constants
    // above, away from every word that is written per append or per chunk.
    std::atomic<bool> failed{false};

    // Read by every append, written once per rotation.
    alignas(HotLine) std::atomic<uint64_t> activeGen{0};

    // Guards only the choice of the next generation to claim; the write
    // itself runs outside it so up to maxInFlight writes overlap.
    alignas(HotLine) std::mutex claimMutex;
    std::atomic<uint64_t> claimGen{0}; // advanced under claimMutex
    // Read by every waiter; apart from claimMutex, which flushers and
    // waiters write on every try.
    alignas(HotLine) std::atomic<uint32_t> inFlight{0};
    // Serializes publishing; held only to drain written chunks, never
    // across a write.
    alignas(HotLine) std::mutex publishMutex;
    // Advanced under publishMutex; read by every wait (holding()).
    alignas(HotLine) std::atomic<uint64_t> publishGen{0};
    // Bumped by the first record of each chunk, so an idle flusher can sleep
    // without a per-append cost.
    alignas(HotLine) WakeWord recordsWake;
    // Bumped by the first WaitDurable sleeper on a still-open chunk: the
    // one moment a napping flusher is on a commit's critical path.
    alignas(HotLine) mutable WakeWord napWake;

    alignas(HotLine) std::atomic<LSN> durable{0};
    alignas(HotLine) mutable std::mutex failureMutex;
    Status failure; // guarded by failureMutex; set once

    struct Counters; // relaxed atomics, cache-line separated
    std::unique_ptr<Counters> counters;
};

} // namespace magma::journal::detail
