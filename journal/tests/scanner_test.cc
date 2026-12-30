// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "journal/log_directory.h"
#include "journal/tests/test_util.h"

using namespace journal;
using namespace journal;
using namespace journal::detail;
using namespace journal::detail::test;

// Recovery and the scanner, driven through chunk images written with
// LogDirectory::Write exactly as the ring would produce them.
class ScannerTest : public LogTest {
protected:
    struct Rec {
        LSN begin;
        LSN end;
        uint32_t stream;
        uint32_t seq;
        std::string payload;
    };

    std::unique_ptr<LogDirectory> open() {
        std::unique_ptr<LogDirectory> d;
        Status s = LogDirectory::Open(config, d, rec);
        EXPECT_TRUE(s) << s.String();
        return d;
    }

    // A chunk image at `base` holding one record per payload, padded to
    // the block, stamped with `epoch`. Returns the records and advances
    // `end` to the chunk's end.
    std::string chunk(LSN base,
                      const std::vector<std::string>& payloads,
                      uint32_t epoch,
                      std::vector<Rec>& recs,
                      LSN& end,
                      uint32_t stream = 1) {
        std::string image;
        LSN at = base;
        uint32_t seq = 0;
        for (const auto& p : payloads) {
            image += encodeRecord(at, stream, seq, p, epoch);
            recs.push_back({at, at + RecordSize(p.size()), stream, seq, p});
            at += RecordSize(p.size());
            seq++;
        }
        end = at;
        image.resize(AlignUp(image.size(), BlockSize), '\0');
        return image;
    }

    std::vector<Rec> scanAll(const LogDirectory& d,
                             LSN from,
                             LSN bound,
                             std::unique_ptr<Scanner>* keep = nullptr) {
        std::vector<Rec> out;
        auto s = d.Scan(from, bound);
        for (; s->Valid(); s->Next()) {
            if (s->Header().StreamId == PadStreamId) {
                continue;
            }
            out.push_back({s->Begin(),
                           s->End(),
                           s->Header().StreamId,
                           s->Header().TxnSeq,
                           s->Payload().ToString()});
        }
        EXPECT_TRUE(s->GetStatus()) << s->GetStatus().String();
        if (keep) {
            *keep = std::move(s);
        }
        return out;
    }

    void expectSame(const std::vector<Rec>& want, const std::vector<Rec>& got) {
        ASSERT_EQ(want.size(), got.size());
        for (size_t i = 0; i < want.size(); i++) {
            EXPECT_EQ(want[i].begin, got[i].begin) << i;
            EXPECT_EQ(want[i].end, got[i].end) << i;
            EXPECT_EQ(want[i].stream, got[i].stream) << i;
            EXPECT_EQ(want[i].seq, got[i].seq) << i;
            EXPECT_EQ(want[i].payload, got[i].payload) << i;
        }
    }

    LogDirectory::Recovery rec;
};

TEST_F(ScannerTest, WriteThreeChunksScanAndRecover) {
    auto d = open();
    const uint32_t epoch = rec.epoch;
    std::vector<Rec> want;
    LSN base = d->Start(), end = 0;
    ASSERT_TRUE(
            d->Write(base, chunk(base, {"a", "bb", "ccc"}, epoch, want, end)));
    base = geometry().NextChunkBase(end);
    ASSERT_TRUE(d->Write(
            base, chunk(base, {std::string(5000, 'd')}, epoch, want, end)));
    base = geometry().NextChunkBase(end);
    ASSERT_TRUE(d->Write(base, chunk(base, {"", "e"}, epoch, want, end)));

    std::unique_ptr<Scanner> s;
    expectSame(want, scanAll(*d, d->Start(), InvalidLSN, &s));
    EXPECT_EQ(end, s->Tail());
    EXPECT_FALSE(s->ReachedBound());
    EXPECT_EQ(RecoveryStop::Unwritten, s->Stop());
    EXPECT_EQ(epoch, s->MaxEpoch());
    d.reset();

    d = open();
    EXPECT_EQ(end, rec.tail);
    EXPECT_EQ(RecoveryStop::Unwritten, rec.stop);
    EXPECT_EQ(epoch + 1, rec.epoch);
}

TEST_F(ScannerTest, BoundAndMidLogStart) {
    auto d = open();
    std::vector<Rec> want;
    LSN base = d->Start(), end = 0;
    ASSERT_TRUE(d->Write(base, chunk(base, {"a", "bb", "ccc"}, 1, want, end)));
    base = geometry().NextChunkBase(end);
    ASSERT_TRUE(d->Write(base, chunk(base, {"dddd"}, 1, want, end)));

    std::unique_ptr<Scanner> s;
    auto got = scanAll(*d, want[1].begin, want[2].end, &s);
    expectSame({want[1], want[2]}, got);
    EXPECT_TRUE(s->ReachedBound());

    // A bound inside the padding before the second chunk still yields the
    // first chunk whole.
    got = scanAll(*d, d->Start(), want[3].begin - 8, &s);
    expectSame({want[0], want[1], want[2]}, got);
    EXPECT_TRUE(s->ReachedBound());

    // Starting at the bound yields nothing and is not an error.
    got = scanAll(*d, want[3].end, want[3].end, &s);
    EXPECT_TRUE(got.empty());
    EXPECT_TRUE(s->ReachedBound());
    EXPECT_EQ(want[3].end, s->Tail());
}

TEST_F(ScannerTest, ContinuesIntoTheNextSegmentAndStopsAtAMissingOne) {
    auto d = open();
    std::vector<Rec> want;
    // The last chunk slot of segment 0: anything after it rolls over.
    LSN base = geometry().SegmentStart(1) - config.ChunkSize, end = 0;
    ASSERT_TRUE(d->Write(base, chunk(base, {"tail of 0"}, 1, want, end)));
    LSN next = geometry().NextChunkBase(end);
    ASSERT_EQ(geometry().SegmentStart(1) + SegmentHeaderSize, next);
    ASSERT_TRUE(d->Write(next, chunk(next, {"head of 1"}, 1, want, end)));

    std::unique_ptr<Scanner> s;
    expectSame(want, scanAll(*d, base, InvalidLSN, &s));
    EXPECT_EQ(RecoveryStop::Unwritten, s->Stop());
    EXPECT_EQ(end, s->Tail());

    // From the unused tail of segment 0 the scan rolls straight over.
    expectSame({want[1]},
               scanAll(*d, AlignUp(want[0].end, BlockSize), InvalidLSN));

    // With segment 1 gone the log ends at the roll.
    std::filesystem::remove(segmentPath(1));
    expectSame({want[0]}, scanAll(*d, base, InvalidLSN, &s));
    EXPECT_EQ(RecoveryStop::SegmentGap, s->Stop());
    EXPECT_EQ(want[0].end, s->Tail());
}

TEST_F(ScannerTest, TornChunkWriteStopsAtTheTornRecord) {
    auto d = open();
    std::vector<Rec> want;
    LSN base = d->Start(), end = 0;
    // Four records straddle the midpoint of a two-block chunk.
    std::vector<std::string> payloads(4, std::string(1900, 'x'));
    std::string image = chunk(base, payloads, 1, want, end);
    ASSERT_EQ(2 * BlockSize, image.size());
    setWrite(ErrInjectionOps::CorruptWrite);
    ASSERT_TRUE(d->Write(base, image));
    setWrite(ErrInjectionOps::TestWrite);

    std::unique_ptr<Scanner> s;
    auto got = scanAll(*d, base, InvalidLSN, &s);
    EXPECT_EQ(RecoveryStop::TornRecord, s->Stop());
    ASSERT_EQ(2u, got.size());
    expectSame({want[0], want[1]}, got);
    EXPECT_EQ(want[1].end, s->Tail());
}

TEST_F(ScannerTest, UnwrittenChunkBeforeAWrittenOneIsTheEnd) {
    auto d = open();
    std::vector<Rec> g0, g1, g2;
    LSN base0 = d->Start(), end0 = 0;
    ASSERT_TRUE(d->Write(base0, chunk(base0, {"g0"}, 1, g0, end0)));
    LSN base1 = geometry().NextChunkBase(end0), end1 = 0;
    std::string skipped = chunk(base1, {"g1 never landed"}, 1, g1, end1);
    LSN base2 = geometry().NextChunkBase(end1), end2 = 0;
    ASSERT_TRUE(
            d->Write(base2, chunk(base2, {"g2 landed first"}, 1, g2, end2)));

    std::unique_ptr<Scanner> s;
    expectSame(g0, scanAll(*d, base0, InvalidLSN, &s));
    EXPECT_EQ(RecoveryStop::Unwritten, s->Stop());
    EXPECT_EQ(end0, s->Tail());
    d.reset();
    d = open();
    EXPECT_EQ(end0, rec.tail);
    EXPECT_EQ(RecoveryStop::Unwritten, rec.stop);
}

TEST_F(ScannerTest, StaleBytesFromARecycledSegmentAreTheEnd) {
    auto d = open();
    std::vector<Rec> g0, stale;
    LSN base0 = d->Start(), end0 = 0;
    ASSERT_TRUE(d->Write(base0, chunk(base0, {"live"}, 1, g0, end0)));
    LSN base1 = geometry().NextChunkBase(end0), unused = 0;
    // Records that claim to live one segment earlier.
    std::string image =
            chunk(base1 - config.SegmentSize, {"old life"}, 1, stale, unused);
    ASSERT_TRUE(d->Write(base1, image));

    std::unique_ptr<Scanner> s;
    expectSame(g0, scanAll(*d, base0, InvalidLSN, &s));
    EXPECT_EQ(RecoveryStop::StaleBytes, s->Stop());
}

TEST_F(ScannerTest, GhostChunkFromAnEarlierEpochIsTheEnd) {
    auto d = open();
    const uint32_t life1 = rec.epoch;
    std::vector<Rec> a, ghost;
    LSN baseA = d->Start(), endA = 0;
    ASSERT_TRUE(d->Write(baseA, chunk(baseA, {"a"}, life1, a, endA)));
    // Life 1 wrote chunk C two blocks past A while B (in between) was lost.
    LSN baseC = geometry().NextChunkBase(endA) + 2 * BlockSize, endC = 0;
    ASSERT_TRUE(d->Write(baseC, chunk(baseC, {"ghost"}, life1, ghost, endC)));
    d.reset();

    d = open();
    const uint32_t life2 = rec.epoch;
    EXPECT_EQ(life1 + 1, life2);
    EXPECT_EQ(endA, rec.tail);
    // Life 2 fills the hole with a chunk that ends right where C starts.
    std::vector<Rec> b;
    LSN baseB = geometry().NextChunkBase(endA), endB = 0;
    ASSERT_TRUE(d->Write(
            baseB,
            chunk(baseB, {std::string(BlockSize + 100, 'b')}, life2, b, endB)));
    ASSERT_EQ(baseC, geometry().NextChunkBase(endB));
    d.reset();

    d = open();
    EXPECT_EQ(endB, rec.tail);
    EXPECT_EQ(RecoveryStop::OlderEpoch, rec.stop);
    std::unique_ptr<Scanner> s;
    expectSame({a[0], b[0]}, scanAll(*d, baseA, InvalidLSN, &s));
    EXPECT_EQ(life2, s->MaxEpoch());
    EXPECT_EQ(life2 + 1, rec.epoch);
}

TEST_F(ScannerTest, GarbageAfterTheTailIsZeroedBeforeTheNextLifeWrites) {
    auto d = open();
    std::vector<Rec> a, torn;
    LSN base = d->Start(), endA = 0;
    std::string image = chunk(base, {"kept"}, 1, a, endA);
    // A torn second record right after it: header intact, payload bad.
    LSN unused = 0;
    std::string bad = chunk(endA, {"torn away"}, 1, torn, unused);
    bad[RecordHeaderSize + 1] ^= 1;
    image.replace(endA - base, bad.size() - 0, bad.substr(0, RecordSize(9)));
    ASSERT_TRUE(d->Write(base, image));
    d.reset();

    d = open();
    EXPECT_EQ(endA, rec.tail);
    EXPECT_EQ(RecoveryStop::TornRecord, rec.stop);
    std::string block = readFile(segmentPath(0),
                                 geometry().OffsetInSegment(endA),
                                 BlockSize - endA % BlockSize);
    EXPECT_EQ(std::string(block.size(), '\0'), block);

    std::vector<Rec> b;
    LSN baseB = geometry().NextChunkBase(endA), endB = 0;
    ASSERT_TRUE(
            d->Write(baseB, chunk(baseB, {"next life"}, rec.epoch, b, endB)));
    d.reset();
    d = open();
    EXPECT_EQ(endB, rec.tail);
    expectSame({a[0], b[0]}, scanAll(*d, base, InvalidLSN));
}

TEST_F(ScannerTest, AChunkHiddenByATornOneStaysGoneIfTheNextLifeWritesNothing) {
    auto d = open();
    std::vector<Rec> a, hidden;
    LSN base = d->Start(), endA = 0, unused = 0;
    std::string image = chunk(base, {"kept"}, 1, a, endA);
    image.back() = 'x'; // The padding never landed; the next chunk did.
    ASSERT_TRUE(d->Write(base, image));
    LSN next = geometry().NextChunkBase(endA);
    ASSERT_TRUE(d->Write(next, chunk(next, {"hidden"}, 1, hidden, unused)));

    for (int life = 0; life < 2; life++) {
        d.reset();
        d = open();
        EXPECT_EQ(endA, rec.tail) << "life " << life;
        expectSame(a, scanAll(*d, base, InvalidLSN));
    }
}

TEST_F(ScannerTest, MaxSizeRecordSpansWindowRefills) {
    auto d = open();
    std::vector<Rec> want;
    LSN base = d->Start(), end = 0;
    std::string big(geometry().MaxFragmentPayload(), 'm');
    ASSERT_TRUE(
            d->Write(base, chunk(base, {"first", big, "last"}, 1, want, end)));
    base = geometry().NextChunkBase(end);
    ASSERT_TRUE(d->Write(base, chunk(base, {big}, 1, want, end)));
    expectSame(want, scanAll(*d, d->Start(), InvalidLSN));
}

TEST_F(ScannerTest, ReadFailureIsReported) {
    auto d = open();
    std::vector<Rec> want;
    LSN base = d->Start(), end = 0;
    ASSERT_TRUE(d->Write(base, chunk(base, {"a"}, 1, want, end)));
    ops->Read = ErrInjectionOps::FailRead;
    auto s = d->Scan(base, InvalidLSN);
    EXPECT_FALSE(s->Valid());
    EXPECT_EQ(Status::IOError, s->GetStatus().ErrorCode());
    ops->Read = ErrInjectionOps::TestRead;
    d.reset();

    ops->Read = ErrInjectionOps::FailRead;
    std::unique_ptr<LogDirectory> failed;
    EXPECT_EQ(Status::IOError,
              LogDirectory::Open(config, failed, rec).ErrorCode());
}

TEST_F(ScannerTest, AChunkReachingIntoTheSegmentTailIsReadWhole) {
    auto d = open();
    std::vector<Rec> want;
    // Fifteen chunks of one record take the next base to where a whole
    // chunk still fits but its first record ends, on a block boundary,
    // past the point where no chunk could start.
    LSN base = d->Start(), end = 0;
    for (int i = 0; i < 15; i++) {
        std::vector<Rec> filler;
        ASSERT_TRUE(d->Write(
                base, chunk(base, {std::string(61000, 'f')}, 1, filler, end)));
        want.push_back(filler[0]);
        base = geometry().NextChunkBase(end);
    }
    ASSERT_LE(base + config.ChunkSize, geometry().SegmentStart(1));
    const size_t n = want.size();
    std::string first(geometry().MaxFragmentPayload(), 'a');
    ASSERT_TRUE(d->Write(base, chunk(base, {first, "b", "c"}, 1, want, end)));
    ASSERT_EQ(0u, want[n].end % BlockSize);
    ASSERT_GT(want[n].end, geometry().SegmentStart(1) - config.ChunkSize);

    std::unique_ptr<Scanner> s;
    expectSame(want, scanAll(*d, d->Start(), InvalidLSN, &s));
    EXPECT_EQ(end, s->Tail());
    // A reader starting at that boundary sees the rest of the chunk too.
    expectSame({want[n + 1], want[n + 2]},
               scanAll(*d, want[n].end, InvalidLSN));
    d.reset();
    d = open();
    EXPECT_EQ(end, rec.tail) << "recovery tracks the chunk through the tail";
}

TEST_F(ScannerTest, AChunkTornAtABlockBoundaryIsSealedWithAPad) {
    auto d = open();
    std::vector<Rec> want, ghost;
    LSN base = d->Start(), end = 0;
    // The chunk's first record ends on a block boundary; the next block
    // never landed, but a later block of the same chunk did.
    std::string first(BlockSize - RecordHeaderSize, 'a');
    ASSERT_TRUE(d->Write(base, chunk(base, {first}, 1, want, end)));
    ASSERT_EQ(base + BlockSize, end);
    LSN ghostAt = base + 2 * BlockSize, unused = 0;
    ASSERT_TRUE(d->Write(ghostAt, chunk(ghostAt, {"ghost"}, 1, ghost, unused)));

    std::unique_ptr<Scanner> s;
    expectSame(want, scanAll(*d, base, InvalidLSN, &s));
    EXPECT_EQ(end, s->Tail());
    d.reset();

    d = open();
    EXPECT_EQ(end + RecordHeaderSize, rec.tail) << "pad record at the tail";
    EXPECT_EQ(2u, rec.epoch);
    // The pad carries the new epoch, so the next life starts past it and
    // the block the torn chunk left beyond it is a ghost.
    expectSame(want, scanAll(*d, base, InvalidLSN, &s));
    EXPECT_EQ(end + RecordHeaderSize, s->Tail());
    EXPECT_EQ(RecoveryStop::OlderEpoch, s->Stop());
    EXPECT_EQ(2u, s->MaxEpoch());
}

// Segment 0 holds the records, then a SegmentEnd marker right after them in
// the same chunk; segment 1's first chunk holds more records.
class SegmentEndTest : public ScannerTest {
protected:
    std::string marker(LSN at, uint32_t epoch) {
        return encodeRecord(at, PadStreamId, 0, "", epoch, SegmentEnd);
    }
    // A chunk image whose last record is a marker stamped `markerEpoch`.
    std::string endingChunk(LSN base,
                            const std::vector<std::string>& payloads,
                            uint32_t epoch,
                            uint32_t markerEpoch,
                            std::vector<Rec>& recs,
                            LSN& end) {
        std::string image = chunk(base, payloads, epoch, recs, end);
        const std::string m = marker(end, markerEpoch);
        image.replace(end - base, m.size(), m);
        return image;
    }
};

TEST_F(SegmentEndTest, AValidMarkerContinuesAtTheNextSegment) {
    auto d = open();
    const uint32_t epoch = rec.epoch;
    std::vector<Rec> want;
    LSN base = d->Start(), end = 0;
    ASSERT_TRUE(d->Write(
            base, endingChunk(base, {"a", "bb"}, epoch, epoch, want, end)));
    const LSN next = geometry().NextSegmentBase(base);
    LSN nextEnd = 0;
    ASSERT_TRUE(d->Write(next, chunk(next, {"in 1"}, epoch, want, nextEnd)));

    std::unique_ptr<Scanner> s;
    expectSame(want, scanAll(*d, base, InvalidLSN, &s));
    EXPECT_EQ(RecoveryStop::Unwritten, s->Stop());
    EXPECT_EQ(nextEnd, s->Tail());
    EXPECT_EQ(geometry().NextChunkBase(nextEnd), s->NextBase());

    // A reader from the end of the last record before the marker.
    expectSame({want[2]}, scanAll(*d, want[1].end, InvalidLSN));
    // A bound below the next segment stops at the marker.
    expectSame({want[0], want[1]}, scanAll(*d, base, next, &s));
    EXPECT_TRUE(s->ReachedBound());
    d.reset();

    d = open();
    EXPECT_EQ(nextEnd, rec.tail);
    EXPECT_EQ(epoch + 1, rec.epoch);
}

TEST_F(SegmentEndTest, ALogEndingAtAMarkerStartsTheNextChunkInTheNextSegment) {
    auto d = open();
    const uint32_t epoch = rec.epoch;
    std::vector<Rec> want;
    LSN base = d->Start(), end = 0;
    ASSERT_TRUE(
            d->Write(base, endingChunk(base, {"a"}, epoch, epoch, want, end)));
    d.reset();

    // Without the marker the next chunk would follow in segment 0, and a
    // later reader would skip it.
    d = open();
    EXPECT_EQ(end + RecordHeaderSize, rec.tail);
    EXPECT_EQ(geometry().NextSegmentBase(base), rec.next);
    d.reset();
}

TEST_F(SegmentEndTest, AMarkerAloneInAChunkIsFound) {
    auto d = open();
    const uint32_t epoch = rec.epoch;
    std::vector<Rec> want;
    LSN base = d->Start(), end = 0;
    ASSERT_TRUE(d->Write(base, chunk(base, {"a"}, epoch, want, end)));
    const LSN markerBase = geometry().NextChunkBase(end);
    std::string image = marker(markerBase, epoch);
    image.resize(BlockSize, '\0');
    ASSERT_TRUE(d->Write(markerBase, image));
    const LSN next = geometry().NextSegmentBase(base);
    LSN nextEnd = 0;
    ASSERT_TRUE(d->Write(next, chunk(next, {"b"}, epoch, want, nextEnd)));

    expectSame(want, scanAll(*d, base, InvalidLSN));
    // From mid-log, with no chunk extents to go by.
    expectSame({want[1]}, scanAll(*d, want[0].end, InvalidLSN));
}

TEST_F(SegmentEndTest, ATornMarkerIsTheEndOfTheLog) {
    auto d = open();
    const uint32_t epoch = rec.epoch;
    std::vector<Rec> want;
    LSN base = d->Start(), end = 0;
    std::string image = endingChunk(base, {"a", "bb"}, epoch, epoch, want, end);
    image[end - base + 20] ^= 0x40; // inside the marker's header
    ASSERT_TRUE(d->Write(base, image));
    const LSN next = geometry().NextSegmentBase(base);
    LSN nextEnd = 0;
    std::vector<Rec> ignored;
    ASSERT_TRUE(d->Write(next, chunk(next, {"in 1"}, epoch, ignored, nextEnd)));

    std::unique_ptr<Scanner> s;
    expectSame(want, scanAll(*d, base, InvalidLSN, &s));
    EXPECT_EQ(RecoveryStop::TornRecord, s->Stop());
    EXPECT_EQ(end, s->Tail());
    d.reset();

    // The next life continues in segment 0, behind the torn marker.
    d = open();
    EXPECT_EQ(end, rec.tail);
    EXPECT_EQ(geometry().NextChunkBase(end), rec.next);
    EXPECT_EQ(RecoveryStop::TornRecord, rec.stop);
}

TEST_F(SegmentEndTest, AMarkerFromAnOlderEpochIsIgnored) {
    auto d = open();
    const uint32_t epoch = rec.epoch + 1;
    std::vector<Rec> want;
    LSN base = d->Start(), end = 0;
    ASSERT_TRUE(d->Write(
            base, endingChunk(base, {"a", "bb"}, epoch, epoch - 1, want, end)));
    const LSN next = geometry().NextSegmentBase(base);
    LSN nextEnd = 0;
    std::vector<Rec> ignored;
    ASSERT_TRUE(d->Write(next, chunk(next, {"in 1"}, epoch, ignored, nextEnd)));

    std::unique_ptr<Scanner> s;
    expectSame(want, scanAll(*d, base, InvalidLSN, &s));
    EXPECT_EQ(RecoveryStop::OlderEpoch, s->Stop());
    EXPECT_EQ(end, s->Tail());
    EXPECT_EQ(geometry().NextChunkBase(end), s->NextBase());
}

TEST_F(SegmentEndTest, ASegmentEndFlagOnADataRecordIsNotAMarker) {
    auto d = open();
    const uint32_t epoch = rec.epoch;
    LSN base = d->Start();
    std::string image = encodeRecord(base,
                                     4,
                                     0,
                                     "data",
                                     epoch,
                                     FirstFragment | LastFragment | SegmentEnd);
    image.resize(BlockSize, '\0');
    ASSERT_TRUE(d->Write(base, image));
    std::unique_ptr<Scanner> s;
    auto got = scanAll(*d, base, InvalidLSN, &s);
    ASSERT_EQ(1u, got.size());
    EXPECT_EQ(base + RecordSize(4), s->Tail());
    EXPECT_EQ(geometry().NextChunkBase(s->Tail()), s->NextBase());
}
