// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "journal/chunk_ring.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <ctime>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <thread>
#include <vector>

using namespace journal;
using namespace journal;
using namespace journal::detail;
using namespace std::chrono_literals;

namespace {

constexpr uint32_t ChunkSize = 64 * 1024;
const Geometry Geo{1u << 20, ChunkSize};

struct Seen {
    uint32_t stream;
    uint32_t seq;
    LSN begin;
    LSN end;
    std::string payload;
};

// Walks one flushed chunk with the format's own rules and returns its
// records. Fails the test on anything but records followed by padding or
// an unwritten tail.
std::vector<Seen> parseChunk(const ChunkRing::Flush& f, uint32_t epoch) {
    std::vector<Seen> out;
    const auto* p = reinterpret_cast<const std::byte*>(f.Bytes().Data());
    const size_t len = f.Bytes().Len();
    EXPECT_EQ(0u, len % BlockSize);
    EXPECT_EQ(0u, f.Base() % BlockSize);
    size_t off = 0;
    while (off < len) {
        ParsedRecord rec{};
        RecoveryStop stop{};
        auto rc = CheckRecord(p + off, len - off, f.Base() + off, 0, rec, stop);
        if (rc == RecordCheck::Valid) {
            EXPECT_EQ(epoch, rec.header.Epoch);
            if (rec.header.StreamId == PadStreamId) {
                EXPECT_EQ(0u, rec.header.Len);
                off += rec.size;
                continue;
            }
            out.push_back({rec.header.StreamId,
                           rec.header.TxnSeq,
                           f.Base() + off,
                           f.Base() + off + rec.size,
                           rec.payload.ToString()});
            off += rec.size;
        } else if (rc == RecordCheck::Padding) {
            off += rec.size;
        } else {
            EXPECT_EQ(RecordCheck::Stop, rc);
            EXPECT_EQ(RecoveryStop::Unwritten, stop) << "at " << off;
            break;
        }
    }
    return out;
}

std::unique_ptr<ChunkRing> makeRing(uint32_t numChunks = 4,
                                    uint32_t maxInFlight = 2,
                                    BatchWindow window = {0us, 0},
                                    LSN base = SegmentHeaderSize) {
    return std::make_unique<ChunkRing>(
            Geo, numChunks, maxInFlight, window, 3, base);
}

} // namespace

TEST(ChunkRingTest, AppendWithFillsInPlaceAndAbortsAFailedFill) {
    auto ring = makeRing();
    RecordSpan ok{}, bad{}, next{};
    LSN seen = 0;
    ASSERT_TRUE(ring->AppendWith(1,
                                 0,
                                 FirstFragment | LastFragment,
                                 5,
                                 FillRef([&](LSN lsn, char* dst) {
                                     seen = lsn;
                                     memcpy(dst, "hello", 5);
                                     return Status::OK();
                                 }),
                                 ok));
    EXPECT_EQ(ok.begin, seen);
    const Status st =
            ring->AppendWith(2,
                             9,
                             FirstFragment | LastFragment,
                             3,
                             FillRef([&](LSN, char* dst) {
                                 memcpy(dst, "xyz", 3);
                                 return Status(Status::IOError, "boom");
                             }),
                             bad);
    EXPECT_EQ(Status::IOError, st.ErrorCode());
    EXPECT_FALSE(ring->Failed());
    EXPECT_EQ(ok.end, bad.begin);
    EXPECT_EQ(bad.begin + RecordSize(3), bad.end);
    ASSERT_TRUE(ring->Append(1, 1, FirstFragment | LastFragment, "z", next));
    EXPECT_EQ(bad.end, next.begin);

    auto f = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f);
    const auto* p = reinterpret_cast<const std::byte*>(f->Bytes().Data());
    ParsedRecord rec{};
    RecoveryStop stop{};
    const size_t at = bad.begin - f->Base();
    ASSERT_EQ(RecordCheck::Valid,
              CheckRecord(p + at, 4096 - at, bad.begin, 0, rec, stop));
    EXPECT_EQ(PadStreamId, rec.header.StreamId);
    EXPECT_EQ(9u, rec.header.TxnSeq);
    EXPECT_EQ(bad.end - bad.begin, rec.size);
    uint32_t aborted = 0;
    ASSERT_TRUE(ParseAbort(rec.header, rec.payload, aborted));
    EXPECT_EQ(2u, aborted);
    ring->Publish(std::move(*f), Status::OK());
    EXPECT_EQ(next.end, ring->Durable());

    Stats s;
    ring->AddStats(s);
    EXPECT_EQ(2u, s.NAppends) << "an aborted fill is not an append";
}

TEST(ChunkRingTest, RotateEndsTheSegmentWithAMarkerAndStartsTheNext) {
    auto ring = makeRing();
    LSN start = 0;
    bool rotated = true;
    ASSERT_TRUE(ring->Rotate(start, rotated));
    EXPECT_FALSE(rotated) << "nothing in the segment yet";
    EXPECT_EQ(0u, start);

    RecordSpan a{}, b{};
    ASSERT_TRUE(ring->Append(1, 0, FirstFragment | LastFragment, "aaa", a));
    ASSERT_TRUE(ring->Rotate(start, rotated));
    EXPECT_TRUE(rotated);
    EXPECT_EQ(Geo.SegmentStart(1), start);
    ASSERT_TRUE(ring->Append(1, 1, FirstFragment | LastFragment, "bbb", b));
    EXPECT_EQ(Geo.NextSegmentBase(a.begin), b.begin);
    EXPECT_GE(b.begin, start);

    // The new segment's first chunk is empty of marker and of records
    // until bbb; rotating it again ends that segment too.
    auto f = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f);
    EXPECT_TRUE(f->SealsSegment());
    EXPECT_EQ(a.begin, f->Base());
    const auto* p = reinterpret_cast<const std::byte*>(f->Bytes().Data());
    ParsedRecord rec{};
    RecoveryStop stop{};
    ASSERT_EQ(RecordCheck::Valid,
              CheckRecord(p + (a.end - a.begin),
                          BlockSize - (a.end - a.begin),
                          a.end,
                          0,
                          rec,
                          stop));
    EXPECT_TRUE(IsSegmentEnd(rec.header));
    EXPECT_EQ(3u, rec.header.Epoch);
    EXPECT_EQ(1u, parseChunk(*f, 3).size());
    ring->Publish(std::move(*f), Status::OK());
    EXPECT_EQ(b.begin, ring->Durable())
            << "durability skips the unwritten rest of the segment";

    auto g = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(g);
    EXPECT_FALSE(g->SealsSegment());
    ring->Publish(std::move(*g), Status::OK());
    EXPECT_EQ(b.end, ring->Durable());
}

TEST(ChunkRingTest, RotateWithNoRoomForAMarkerEndsTheSegmentInTheNextChunk) {
    auto ring = makeRing();
    // 61440 + 4080 leaves 16 bytes of the 64 KiB chunk, short of a marker.
    RecordSpan big{}, rest{}, after{};
    ASSERT_TRUE(ring->Append(1,
                             0,
                             FirstFragment | LastFragment,
                             std::string(Geo.MaxFragmentPayload(), 'x'),
                             big));
    ASSERT_TRUE(ring->Append(
            1, 1, FirstFragment | LastFragment, std::string(4048, 'y'), rest));
    ASSERT_EQ(rest.begin + 4080, rest.end);
    ASSERT_EQ(ChunkSize - 16, rest.end - big.begin);
    LSN start = 0;
    bool rotated = false;
    ASSERT_TRUE(ring->Rotate(start, rotated));
    EXPECT_TRUE(rotated);
    ASSERT_TRUE(ring->Append(1, 2, FirstFragment | LastFragment, "z", after));
    EXPECT_EQ(Geo.NextSegmentBase(big.begin), after.begin);

    auto f = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f);
    EXPECT_FALSE(f->SealsSegment()) << "no room: sealed like any chunk";
    EXPECT_EQ(2u, parseChunk(*f, 3).size());
    ring->Publish(std::move(*f), Status::OK());

    auto g = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(g);
    EXPECT_TRUE(g->SealsSegment()) << "the marker sits in a chunk of its own";
    EXPECT_EQ(Geo.NextChunkBase(rest.end), g->Base());
    EXPECT_EQ(0u, parseChunk(*g, 3).size());
    ring->Publish(std::move(*g), Status::OK());
    EXPECT_EQ(after.begin, ring->Durable());
}

TEST(ChunkRingTest, AppendThenClaimAndPublish) {
    auto ring = makeRing();
    EXPECT_EQ(SegmentHeaderSize, ring->Durable());
    EXPECT_FALSE(ring->TryClaim(ChunkRing::Urgency::Now));
    EXPECT_TRUE(ring->Drained());

    RecordSpan a{}, b{};
    ASSERT_TRUE(ring->Append(1, 0, FirstFragment | LastFragment, "aaa", a));
    ASSERT_TRUE(
            ring->Append(2, 7, FirstFragment | LastFragment, "bbbbbbbbb", b));
    EXPECT_EQ(SegmentHeaderSize, a.begin);
    EXPECT_EQ(a.begin + RecordSize(3), a.end);
    EXPECT_EQ(a.end, b.begin);
    EXPECT_EQ(b.begin + RecordSize(9), b.end);
    EXPECT_FALSE(ring->Drained());
    EXPECT_EQ(SegmentHeaderSize, ring->Durable());

    auto f = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f);
    EXPECT_EQ(1u, ring->InFlight());
    EXPECT_EQ(SegmentHeaderSize, f->Base());
    EXPECT_EQ(BlockSize, f->Bytes().Len());
    auto recs = parseChunk(*f, 3);
    ASSERT_EQ(2u, recs.size());
    EXPECT_EQ("aaa", recs[0].payload);
    EXPECT_EQ(2u, recs[1].stream);
    EXPECT_EQ(7u, recs[1].seq);
    EXPECT_EQ(b.end, recs[1].end);

    EXPECT_FALSE(ring->TryClaim(ChunkRing::Urgency::Now));
    ring->Publish(std::move(*f), Status::OK());
    EXPECT_EQ(0u, ring->InFlight());
    EXPECT_EQ(b.end, ring->Durable());
    EXPECT_TRUE(ring->Drained());

    Stats s;
    ring->AddStats(s);
    EXPECT_EQ(2u, s.NAppends);
    EXPECT_EQ(RecordSize(3) + RecordSize(9), s.NAppendBytes);
    EXPECT_EQ(1u, s.NForcedSeals);
}

TEST(ChunkRingTest, ExactFitCloserRotatesWithoutAForcedSeal) {
    auto ring = makeRing();
    const uint32_t payload = ChunkSize / 4 - RecordHeaderSize;
    std::string body(payload, 'x');
    RecordSpan s{};
    for (int i = 0; i < 4; i++) {
        ASSERT_TRUE(ring->Append(1, i, FirstFragment | LastFragment, body, s));
    }
    EXPECT_EQ(SegmentHeaderSize + ChunkSize, s.end);

    // Sealed by the fourth writer: claimable even though the window is
    // closed, and the next append lands at the next chunk base.
    auto ring2 = makeRing(4, 2, {1h, 1u << 30});
    for (int i = 0; i < 4; i++) {
        ASSERT_TRUE(ring2->Append(1, i, FirstFragment | LastFragment, body, s));
    }
    auto f = ring2->TryClaim(ChunkRing::Urgency::Batched);
    ASSERT_TRUE(f);
    EXPECT_EQ(ChunkSize, f->Bytes().Len());
    EXPECT_EQ(4u, parseChunk(*f, 3).size());

    RecordSpan next{};
    ASSERT_TRUE(ring2->Append(1, 4, FirstFragment | LastFragment, "y", next));
    EXPECT_EQ(Geo.NextChunkBase(s.end), next.begin);
    ring2->Publish(std::move(*f), Status::OK());
    Stats st;
    ring2->AddStats(st);
    EXPECT_EQ(0u, st.NForcedSeals);
}

TEST(ChunkRingTest, OverflowingRecordClosesTheChunkAndStartsTheNext) {
    auto ring = makeRing();
    std::string big(ChunkSize / 2, 'b');
    RecordSpan a{}, b{};
    ASSERT_TRUE(ring->Append(1, 0, FirstFragment | LastFragment, big, a));
    ASSERT_TRUE(ring->Append(1, 1, FirstFragment | LastFragment, big, b));
    // b did not fit after a: the chunk closed at a.end and b starts the
    // next chunk, so the gap between them is at most one block of padding.
    EXPECT_EQ(Geo.NextChunkBase(a.end), b.begin);
    auto f = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f);
    EXPECT_EQ(a.end - a.begin, parseChunk(*f, 3)[0].end - a.begin);
    EXPECT_EQ(AlignUp(RecordSize(ChunkSize / 2), BlockSize), f->Bytes().Len());
    ring->Publish(std::move(*f), Status::OK());
    EXPECT_EQ(a.end, ring->Durable());
}

TEST(ChunkRingTest, BatchWindowHoldsBatchedClaimsNotUrgentOnes) {
    auto ring = makeRing(4, 2, {30ms, 1000});
    RecordSpan s{};
    ASSERT_TRUE(ring->Append(1, 0, FirstFragment | LastFragment, "tiny", s));
    EXPECT_FALSE(ring->TryClaim(ChunkRing::Urgency::Batched));

    // Past the interval but below the byte floor: still held.
    std::this_thread::sleep_for(40ms);
    EXPECT_FALSE(ring->TryClaim(ChunkRing::Urgency::Batched));

    // Enough bytes and past the interval: released.
    std::string fill(2000, 'f');
    ASSERT_TRUE(ring->Append(1, 1, FirstFragment | LastFragment, fill, s));
    auto f = ring->TryClaim(ChunkRing::Urgency::Batched);
    ASSERT_TRUE(f);
    ring->Publish(std::move(*f), Status::OK());

    // The byte floor expires after 8 intervals.
    auto ring2 = makeRing(4, 2, {10ms, 1u << 30});
    ASSERT_TRUE(ring2->Append(1, 0, FirstFragment | LastFragment, "tiny", s));
    EXPECT_FALSE(ring2->TryClaim(ChunkRing::Urgency::Batched));
    std::this_thread::sleep_for(100ms);
    auto f2 = ring2->TryClaim(ChunkRing::Urgency::Batched);
    ASSERT_TRUE(f2);
    ring2->Publish(std::move(*f2), Status::OK());

    auto ring3 = makeRing(4, 2, {1h, 1u << 30});
    ASSERT_TRUE(ring3->Append(1, 0, FirstFragment | LastFragment, "tiny", s));
    EXPECT_FALSE(ring3->TryClaim(ChunkRing::Urgency::Batched));
    auto f3 = ring3->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f3);
    ring3->Publish(std::move(*f3), Status::OK());
    EXPECT_EQ(s.end, ring3->Durable());
}

TEST(ChunkRingTest, RotationWaitsForAnInFlightSlot) {
    auto ring = makeRing(2, 1);
    std::string quarter(ChunkSize / 4 - RecordHeaderSize, 'q');
    RecordSpan s{};
    for (int i = 0; i < 4; i++) {
        ASSERT_TRUE(
                ring->Append(1, i, FirstFragment | LastFragment, quarter, s));
    }
    auto inFlight = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(inFlight);
    EXPECT_FALSE(ring->TryClaim(ChunkRing::Urgency::Now)) << "maxInFlight";

    // Filling the second chunk makes its closer rotate into the slot that
    // is still in flight: it must block until that slot is published.
    std::atomic<bool> done{false};
    std::thread closer([&] {
        RecordSpan t{};
        for (int i = 0; i < 4; i++) {
            ASSERT_TRUE(ring->Append(
                    2, i, FirstFragment | LastFragment, quarter, t));
        }
        done.store(true);
    });
    std::this_thread::sleep_for(50ms);
    EXPECT_FALSE(done.load());

    ring->Publish(std::move(*inFlight), Status::OK());
    closer.join();
    EXPECT_TRUE(done.load());
    Stats st;
    ring->AddStats(st);
    EXPECT_GE(st.NBackpressureWaits, 1u);

    auto second = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(second);
    ring->Publish(std::move(*second), Status::OK());
    EXPECT_EQ(SegmentHeaderSize + 2 * ChunkSize, ring->Durable());
}

TEST(ChunkRingTest, FailedPublishLatchesAndFreezesDurable) {
    auto ring = makeRing();
    RecordSpan s{};
    ASSERT_TRUE(ring->Append(1, 0, FirstFragment | LastFragment, "a", s));
    auto f = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f);
    const LSN before = ring->Durable();

    std::thread waiter([&] { ring->WaitDurable(s.end); });
    ring->Publish(std::move(*f), Status(Status::IOError, "disk gone"));
    waiter.join();

    EXPECT_EQ(before, ring->Durable());
    EXPECT_EQ(Status::IOError, ring->Failure().ErrorCode());
    EXPECT_EQ("disk gone", ring->Failure().Message());
    EXPECT_EQ(Status::IOError,
              ring->Append(1, 1, FirstFragment | LastFragment, "b", s)
                      .ErrorCode());

    // Later successful publishes free their slots but never move Durable.
    ring->WaitDurable(s.end); // failed: returns at once
    EXPECT_EQ(before, ring->Durable());
}

TEST(ChunkRingTest, WaitDurableReturnsOncePublished) {
    auto ring = makeRing();
    RecordSpan s{};
    ASSERT_TRUE(ring->Append(1, 0, FirstFragment | LastFragment, "a", s));
    std::atomic<bool> woke{false};
    std::thread waiter([&] {
        ring->WaitDurable(s.end);
        woke.store(true);
    });
    std::this_thread::sleep_for(20ms);
    EXPECT_FALSE(woke.load());
    auto f = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f);
    ring->Publish(std::move(*f), Status::OK());
    waiter.join();
    EXPECT_EQ(s.end, ring->Durable());
    ring->WaitDurable(s.end); // already durable: returns at once
}

// A waiter sleeps on the chunk holding its LSN: an earlier chunk's publish
// does not release it, its own does.
TEST(ChunkRingTest, WaitDurableWakesForItsOwnChunk) {
    auto ring = makeRing(4, 3);
    RecordSpan first{}, second{};
    ASSERT_TRUE(ring->Append(1, 0, FirstFragment | LastFragment, "a", first));
    auto f1 = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f1);
    ASSERT_TRUE(ring->Append(1, 1, FirstFragment | LastFragment, "b", second));
    auto f2 = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f2);

    std::atomic<bool> woke{false};
    std::thread waiter([&] {
        ring->WaitDurable(second.end);
        woke.store(true);
    });
    std::this_thread::sleep_for(20ms);
    ring->Publish(std::move(*f1), Status::OK());
    std::this_thread::sleep_for(20ms);
    EXPECT_FALSE(woke.load());
    EXPECT_EQ(first.end, ring->Durable());
    ring->Publish(std::move(*f2), Status::OK());
    waiter.join();
    EXPECT_EQ(second.end, ring->Durable());
}

// An LSN past the last durable record but below the next chunk's base, such
// as one in a chunk's padding, has no chunk holding it. The waiter sleeps on
// the next chunk instead of spinning, and that chunk's publish releases it.
TEST(ChunkRingTest, WaitDurableSleepsPastTheLastRecord) {
    auto ring = makeRing();
    RecordSpan first{}, second{};
    ASSERT_TRUE(ring->Append(1, 0, FirstFragment | LastFragment, "a", first));
    auto f1 = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f1);
    ring->Publish(std::move(*f1), Status::OK());
    ASSERT_EQ(first.end, ring->Durable());
    const LSN gap = first.end + 8;

    std::atomic<bool> woke{false};
    std::atomic<int64_t> cpuNs{0};
    std::thread waiter([&] {
        timespec a{}, b{};
        clock_gettime(CLOCK_THREAD_CPUTIME_ID, &a);
        ring->WaitDurable(gap);
        clock_gettime(CLOCK_THREAD_CPUTIME_ID, &b);
        cpuNs.store((b.tv_sec - a.tv_sec) * 1'000'000'000LL +
                    (b.tv_nsec - a.tv_nsec));
        woke.store(true);
    });
    std::this_thread::sleep_for(200ms);
    EXPECT_FALSE(woke.load());
    ASSERT_TRUE(ring->Append(1, 1, FirstFragment | LastFragment, "b", second));
    EXPECT_GT(second.begin, first.end);
    auto f2 = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f2);
    ring->Publish(std::move(*f2), Status::OK());
    waiter.join();
    EXPECT_EQ(second.end, ring->Durable());
    // A spinning waiter burns the whole 200 ms.
    EXPECT_LT(cpuNs.load(), 50'000'000);
}

TEST(ChunkRingTest, ManyWritersAndOutOfOrderFlushersLoseNothing) {
    constexpr int Writers = 16;
    constexpr int Flushers = 4;
    constexpr int PerWriter = 2000;
    auto ring = makeRing(6, 3, {50us, 4096});

    std::atomic<bool> stopFlushers{false};
    std::mutex seenMutex;
    std::vector<Seen> seen;
    std::vector<std::pair<LSN, LSN>> chunks; // (base, end) in publish order
    std::map<LSN, LSN> written;              // base -> end, write returned
    std::atomic<uint64_t> flushCount{0};

    auto flusher = [&](int id) {
        std::mt19937 rng(100 + id);
        while (!stopFlushers.load() || !ring->Drained()) {
            auto urgency = (rng() % 4 == 0) ? ChunkRing::Urgency::Now
                                            : ChunkRing::Urgency::Batched;
            auto f = ring->TryClaim(urgency);
            if (!f) {
                std::this_thread::yield();
                continue;
            }
            auto recs = parseChunk(*f, 3);
            std::this_thread::sleep_for(std::chrono::microseconds(rng() % 300));
            const LSN base = f->Base();
            const LSN end = base + f->Bytes().Len();
            EXPECT_FALSE(recs.empty());
            {
                std::lock_guard<std::mutex> lk(seenMutex);
                written.emplace(base, end);
            }
            ring->Publish(std::move(*f), Status::OK());
            const LSN durable = ring->Durable();
            std::lock_guard<std::mutex> lk(seenMutex);
            // In-order publication: Durable() never passes a chunk whose
            // write has not returned, however the writes complete.
            LSN prefixEnd = written.begin()->second;
            for (auto it = std::next(written.begin());
                 it != written.end() &&
                 it->first == Geo.NextChunkBase(prefixEnd);
                 ++it) {
                prefixEnd = it->second;
            }
            EXPECT_LE(durable, prefixEnd);
            chunks.emplace_back(base, end);
            seen.insert(seen.end(), recs.begin(), recs.end());
            flushCount++;
        }
    };
    std::vector<std::thread> threads;
    for (int i = 0; i < Flushers; i++) {
        threads.emplace_back(flusher, i);
    }

    std::vector<std::thread> writers;
    std::atomic<LSN> maxEnd{0};
    for (int w = 0; w < Writers; w++) {
        writers.emplace_back([&, w] {
            std::mt19937 rng(w);
            for (int i = 0; i < PerWriter; i++) {
                std::string payload(rng() % 3000, char('a' + w));
                RecordSpan s{};
                ASSERT_TRUE(ring->Append(
                        w, i, FirstFragment | LastFragment, payload, s));
                LSN prev = maxEnd.load();
                while (prev < s.end &&
                       !maxEnd.compare_exchange_weak(prev, s.end)) {
                }
            }
        });
    }
    for (auto& t : writers) {
        t.join();
    }
    stopFlushers.store(true);
    for (auto& t : threads) {
        t.join();
    }

    // A forced seal at a block-aligned end appends a Pad record.
    const LSN padded = maxEnd.load() % BlockSize == 0
                               ? maxEnd.load() + RecordHeaderSize
                               : maxEnd.load();
    EXPECT_TRUE(ring->Durable() == maxEnd.load() || ring->Durable() == padded)
            << ring->Durable() << " vs " << maxEnd.load();
    ASSERT_EQ(size_t(Writers) * PerWriter, seen.size());
    std::set<std::pair<uint32_t, uint32_t>> ids;
    for (auto& r : seen) {
        ASSERT_TRUE(ids.insert({r.stream, r.seq}).second) << "duplicate";
        ASSERT_EQ(std::string(r.payload.size(), char('a' + r.stream)),
                  r.payload);
    }
    // Chunks tile LSN space densely in publish order.
    std::sort(chunks.begin(), chunks.end());
    for (size_t i = 1; i < chunks.size(); i++) {
        ASSERT_EQ(Geo.NextChunkBase(chunks[i - 1].second), chunks[i].first);
    }
    Stats st;
    ring->AddStats(st);
    EXPECT_EQ(flushCount.load(), chunks.size());
    EXPECT_GT(st.NAppends, 0u);
}

TEST(ChunkRingTest, AWriteThatFinishesFirstWaitsForNoOneAndPublishesLater) {
    auto ring = makeRing();
    const LSN start = ring->Durable();
    RecordSpan a{}, b{};
    ASSERT_TRUE(ring->Append(1, 0, FirstFragment | LastFragment, "aaaa", a));
    auto first = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(first);
    ASSERT_TRUE(ring->Append(1, 1, FirstFragment | LastFragment, "bbbb", b));
    auto second = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(second);
    EXPECT_EQ(2u, ring->InFlight());

    // Returns at once and leaves no hole. Its chunk stays in flight until
    // it publishes, so a finished flusher cannot claim ahead of the head.
    ring->Publish(std::move(*second), Status::OK());
    EXPECT_EQ(start, ring->Durable());
    EXPECT_EQ(2u, ring->InFlight());

    ring->Publish(std::move(*first), Status::OK());
    EXPECT_EQ(b.end, ring->Durable());
    EXPECT_EQ(0u, ring->InFlight());
    EXPECT_TRUE(ring->Drained());
}

TEST(ChunkRingTest, AFailedWriteBehindAnUnfinishedOneLatchesInOrder) {
    auto ring = makeRing();
    RecordSpan a{}, b{};
    ASSERT_TRUE(ring->Append(1, 0, FirstFragment | LastFragment, "aaaa", a));
    auto first = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(ring->Append(1, 1, FirstFragment | LastFragment, "bbbb", b));
    auto second = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(first && second);

    ring->Publish(std::move(*second), Status(Status::IOError, "boom"));
    EXPECT_FALSE(ring->Failed()) << "latched only at its turn";
    ring->Publish(std::move(*first), Status::OK());
    EXPECT_EQ(a.end, ring->Durable());
    EXPECT_EQ(Status::IOError, ring->Failure().ErrorCode());
}

TEST(ChunkRingTest, AChunkEndingOnABlockBoundaryGetsAPadRecord) {
    auto ring = makeRing();
    std::string body(BlockSize - RecordHeaderSize, 'p');
    RecordSpan s{};
    ASSERT_TRUE(ring->Append(1, 0, FirstFragment | LastFragment, body, s));
    ASSERT_EQ(SegmentHeaderSize + BlockSize, s.end);
    auto f = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f);
    EXPECT_EQ(2 * BlockSize, f->Bytes().Len()) << "record block plus pad";
    const auto* p =
            reinterpret_cast<const std::byte*>(f->Bytes().Data()) + BlockSize;
    ParsedRecord rec{};
    RecoveryStop stop{};
    ASSERT_EQ(RecordCheck::Valid,
              CheckRecord(p, BlockSize, f->Base() + BlockSize, 0, rec, stop));
    EXPECT_EQ(PadStreamId, rec.header.StreamId);
    EXPECT_EQ(Pad, rec.header.Flags);
    EXPECT_EQ(0u, rec.header.Len);
    EXPECT_EQ(3u, rec.header.Epoch);
    EXPECT_EQ(1u, parseChunk(*f, 3).size());
    ring->Publish(std::move(*f), Status::OK());
    EXPECT_EQ(s.end + RecordHeaderSize, ring->Durable());

    // An exact fit has no room for one and needs none.
    auto ring2 = makeRing();
    std::string quarter(ChunkSize / 4 - RecordHeaderSize, 'q');
    for (int i = 0; i < 4; i++) {
        ASSERT_TRUE(
                ring2->Append(1, i, FirstFragment | LastFragment, quarter, s));
    }
    auto f2 = ring2->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f2);
    EXPECT_EQ(ChunkSize, f2->Bytes().Len());
    EXPECT_EQ(4u, parseChunk(*f2, 3).size());
    ring2->Publish(std::move(*f2), Status::OK());
    EXPECT_EQ(s.end, ring2->Durable());
}

TEST(ChunkRingTest, ASleepingWaiterOpensTheBatchWindow) {
    auto ring = makeRing(4, 2, {1h, 1u << 30});
    RecordSpan s{};
    ASSERT_TRUE(ring->Append(1, 0, FirstFragment | LastFragment, "tiny", s));
    ASSERT_FALSE(ring->TryClaim(ChunkRing::Urgency::Batched));

    std::thread waiter([&] { ring->WaitDurable(s.end); });
    std::optional<ChunkRing::Flush> f;
    for (int i = 0; i < 5000 && !f; i++) {
        if (auto claimed = ring->TryClaim(ChunkRing::Urgency::Batched)) {
            f.emplace(std::move(*claimed));
        } else {
            std::this_thread::sleep_for(1ms);
        }
    }
    ASSERT_TRUE(f) << "a batching flusher seals for a sleeping waiter";
    ring->Publish(std::move(*f), Status::OK());
    waiter.join();
    EXPECT_EQ(s.end, ring->Durable());
}

namespace {

// Appends one record with a callback that records its status and Durable()
// at the time it runs.
struct Callback {
    std::optional<Status> got;
    LSN durableThen = 0;
    int runs = 0;
};

Status appendWithCallback(ChunkRing& ring, RecordSpan& s, Callback& cb) {
    DurableFn fn = [&ring, &cb](Status st) {
        cb.got = st;
        cb.durableThen = ring.Durable();
        cb.runs++;
    };
    const auto copy = [](LSN, char* dst) {
        dst[0] = 'a';
        return Status::OK();
    };
    return ring.AppendWith(
            1, 0, FirstFragment | LastFragment, 1, FillRef(copy), s, &fn);
}

} // namespace

TEST(ChunkRingTest, CallbackRunsOnceWhenItsChunkPublishes) {
    auto ring = makeRing();
    RecordSpan s{};
    Callback cb;
    ASSERT_TRUE(appendWithCallback(*ring, s, cb));
    EXPECT_EQ(0, cb.runs);
    auto f = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f);
    ring->Publish(std::move(*f), Status::OK());
    EXPECT_EQ(1, cb.runs);
    ASSERT_TRUE(cb.got.has_value());
    EXPECT_TRUE(*cb.got) << cb.got->String();
    EXPECT_GE(cb.durableThen, s.end);
}

TEST(ChunkRingTest, CallbackOpensTheBatchWindow) {
    auto ring = makeRing(4, 2, {std::chrono::hours(1), 0});
    RecordSpan s{};
    ASSERT_TRUE(ring->Append(1, 0, FirstFragment | LastFragment, "a", s));
    EXPECT_FALSE(ring->TryClaim(ChunkRing::Urgency::Batched));
    Callback cb;
    ASSERT_TRUE(appendWithCallback(*ring, s, cb));
    auto f = ring->TryClaim(ChunkRing::Urgency::Batched);
    ASSERT_TRUE(f);
    ring->Publish(std::move(*f), Status::OK());
    EXPECT_EQ(1, cb.runs);
}

TEST(ChunkRingTest, CallbackGetsTheWriteError) {
    auto ring = makeRing();
    RecordSpan s{};
    Callback cb;
    ASSERT_TRUE(appendWithCallback(*ring, s, cb));
    auto f = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f);
    ring->Publish(std::move(*f), Status(Status::IOError, "disk gone"));
    ASSERT_TRUE(cb.got.has_value());
    EXPECT_EQ(Status::IOError, cb.got->ErrorCode());
}

// A good write published behind a failed one is not durable.
TEST(ChunkRingTest, CallbackBehindAFailedWriteGetsTheFailure) {
    auto ring = makeRing();
    RecordSpan a{}, b{};
    ASSERT_TRUE(ring->Append(1, 0, FirstFragment | LastFragment, "a", a));
    auto fa = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(fa);
    Callback cb;
    ASSERT_TRUE(appendWithCallback(*ring, b, cb));
    auto fb = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(fb);
    ring->Publish(std::move(*fb), Status::OK()); // waits for a
    EXPECT_EQ(0, cb.runs);
    ring->Publish(std::move(*fa), Status(Status::IOError, "disk gone"));
    EXPECT_EQ(1, cb.runs);
    ASSERT_TRUE(cb.got.has_value());
    EXPECT_EQ(Status::IOError, cb.got->ErrorCode());
}

TEST(ChunkRingTest, CallbackOfAFailedFillNeverRuns) {
    auto ring = makeRing();
    RecordSpan s{};
    int runs = 0;
    DurableFn fn = [&runs](Status) { runs++; };
    const auto fail = [](LSN, char*) {
        return Status(Status::Invalid, "bad fill");
    };
    EXPECT_FALSE(ring->AppendWith(
            1, 0, FirstFragment | LastFragment, 1, FillRef(fail), s, &fn));
    auto f = ring->TryClaim(ChunkRing::Urgency::Now);
    ASSERT_TRUE(f);
    ring->Publish(std::move(*f), Status::OK());
    EXPECT_EQ(0, runs);
}

TEST(ChunkRingTest, DestroyingTheRingCancelsPendingCallbacks) {
    Callback cb;
    {
        auto ring = makeRing();
        RecordSpan s{};
        ASSERT_TRUE(appendWithCallback(*ring, s, cb));
    }
    EXPECT_EQ(1, cb.runs);
    ASSERT_TRUE(cb.got.has_value());
    EXPECT_EQ(Status::Cancelled, cb.got->ErrorCode());
}
