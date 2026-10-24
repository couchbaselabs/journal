#include "wal/shared/crc32c.h"
#include "wal/shared/format.h"

#include <gtest/gtest.h>

#include <cstring>
#include <random>
#include <vector>

using namespace magma;
using namespace magma::shared_log;

TEST(Crc32cTest, StandardCheckValue) {
    EXPECT_EQ(0xe3069283u, Crc32c(0, "123456789", 9));
    EXPECT_EQ(0xe3069283u, Crc32cPortable(0, "123456789", 9));
}

TEST(Crc32cTest, HardwareAndTableAgree) {
    std::mt19937 rng(42);
    std::vector<uint8_t> buf(10000);
    for (auto& b : buf) {
        b = static_cast<uint8_t>(rng());
    }
    for (size_t n : {0u, 1u, 7u, 8u, 9u, 31u, 32u, 33u, 1000u, 10000u}) {
        EXPECT_EQ(Crc32cPortable(0, buf.data(), n), Crc32c(0, buf.data(), n))
                << n;
        EXPECT_EQ(Crc32cPortable(0x1234, buf.data() + 3, n),
                  Crc32c(0x1234, buf.data() + 3, n))
                << n;
    }
}

// Bytes produced by shwal v1's encoder for the same inputs. The header's
// reserved word (epoch here) is 0 in both.
TEST(FormatTest, RecordMatchesShwalV1Fixture) {
    const uint8_t expected[40] = {
            0xd7, 0x6c, 0xd2, 0x1f, 0x05, 0x00, 0x00, 0x00, 0x00, 0x10,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, 0x00, 0x00, 0x00,
            0x03, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x68, 0x65, 0x6c, 0x6c, 0x6f, 0x00, 0x00, 0x00};
    ASSERT_EQ(sizeof(expected), RecordSize(5));
    std::byte got[40];
    memset(got, 0xff, sizeof(got));
    EncodeRecord(got, 0x1000, 7, 3, FirstFragment | LastFragment, 0, "hello");
    EXPECT_EQ(0, memcmp(expected, got, sizeof(expected)));

    const uint8_t expectedEmpty[32] = {
            0x98, 0x79, 0xf6, 0x78, 0x00, 0x00, 0x00, 0x00, 0x08, 0x20, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
    std::byte gotEmpty[32];
    EncodeRecord(gotEmpty, 0x2008, 1, 0, FirstFragment, 0, Slice());
    EXPECT_EQ(0, memcmp(expectedEmpty, gotEmpty, sizeof(expectedEmpty)));
}

TEST(FormatTest, SegmentHeaderMatchesShwalV1Fixture) {
    const uint8_t expected[44] = {
            0x01, 0x00, 0x53, 0x48, 0x57, 0x57, 0x41, 0x4c, 0x02, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x87,
            0xd6, 0x12, 0x00, 0x00, 0x00, 0x00, 0x00, 0x1c, 0x09, 0x8b, 0x6d};
    Geometry g{1u << 20, 65536};
    SegmentHeader h = MakeSegmentHeader(2, g, 1234567);
    EXPECT_EQ(0, memcmp(expected, &h, sizeof(expected)));
    EXPECT_TRUE(CheckSegmentHeader(h, 2, g));
}

TEST(FormatTest, SegmentHeaderRejections) {
    Geometry g{1u << 20, 65536};
    SegmentHeader h = MakeSegmentHeader(2, g, 1);
    EXPECT_EQ(Status::Corruption, CheckSegmentHeader(h, 3, g).ErrorCode());

    SegmentHeader badMagic = h;
    badMagic.Magic ^= 1;
    EXPECT_EQ(Status::Corruption,
              CheckSegmentHeader(badMagic, 2, g).ErrorCode());

    SegmentHeader badCrc = h;
    badCrc.CreateTimeUs++;
    EXPECT_EQ(Status::Corruption, CheckSegmentHeader(badCrc, 2, g).ErrorCode());

    EXPECT_EQ(Status::Invalid,
              CheckSegmentHeader(h, 2, Geometry{2u << 20, 65536}).ErrorCode());
    EXPECT_EQ(Status::Invalid,
              CheckSegmentHeader(h, 2, Geometry{1u << 20, 131072}).ErrorCode());
}

TEST(FormatTest, RecordSizeRoundsToEight) {
    EXPECT_EQ(32u, RecordSize(0));
    EXPECT_EQ(40u, RecordSize(1));
    EXPECT_EQ(40u, RecordSize(8));
    EXPECT_EQ(48u, RecordSize(9));
}

TEST(GeometryTest, NextChunkBaseNeverStraddlesAndPadsAtMostOneBlock) {
    Geometry g{1u << 20, 65536};
    EXPECT_EQ(SegmentHeaderSize, g.NextChunkBase(0));
    EXPECT_EQ(SegmentHeaderSize, g.NextChunkBase(100));
    EXPECT_EQ(61408u, g.MaxFragmentPayload());

    std::mt19937_64 rng(7);
    for (int i = 0; i < 100000; i++) {
        LSN end = rng() % (g.segmentSize * 5);
        LSN base = g.NextChunkBase(end);
        ASSERT_GE(base, end);
        ASSERT_EQ(0u, base % BlockSize);
        ASSERT_GE(g.OffsetInSegment(base), SegmentHeaderSize);
        ASSERT_LE(g.OffsetInSegment(base) + g.chunkSize, g.segmentSize);
        if (g.SegmentOf(base) == g.SegmentOf(end)) {
            ASSERT_LT(base - end, BlockSize + SegmentHeaderSize);
        } else {
            ASSERT_EQ(g.SegmentOf(end) + 1, g.SegmentOf(base));
            ASSERT_EQ(SegmentHeaderSize, g.OffsetInSegment(base));
            // Rolled only because a whole chunk would not fit after the
            // padding (or the padding itself reached the segment end).
            LSN padded = AlignUp(end, BlockSize);
            if (g.SegmentOf(padded) == g.SegmentOf(end)) {
                ASSERT_LT(g.segmentSize - g.OffsetInSegment(padded),
                          g.chunkSize);
            }
        }
    }
}

class CheckRecordTest : public ::testing::Test {
protected:
    // A block holding one record at `at`, zero elsewhere.
    std::vector<std::byte> block = std::vector<std::byte>(2 * BlockSize);
    LSN base = 3 * BlockSize;
    ParsedRecord rec{};
    RecoveryStop stop{RecoveryStop::EmptyLog};

    void put(size_t at, Slice payload, uint32_t epoch = 5, uint32_t sid = 9) {
        EncodeRecord(block.data() + at,
                     base + at,
                     sid,
                     1,
                     FirstFragment | LastFragment,
                     epoch,
                     payload);
    }
    RecordCheck check(size_t at, size_t avail, uint32_t minEpoch = 0) {
        return CheckRecord(
                block.data() + at, avail, base + at, minEpoch, rec, stop);
    }
};

TEST_F(CheckRecordTest, ValidRecordIsParsed) {
    put(0, "payload");
    ASSERT_EQ(RecordCheck::Valid, check(0, BlockSize));
    EXPECT_EQ(RecordSize(7), rec.size);
    EXPECT_EQ(9u, rec.header.StreamId);
    EXPECT_EQ(Slice("payload"), rec.payload);
    EXPECT_EQ(5u, rec.header.Epoch);
}

TEST_F(CheckRecordTest, PaddingToTheNextBlock) {
    put(0, "payload");
    const size_t next = RecordSize(7);
    ASSERT_EQ(RecordCheck::Padding, check(next, BlockSize - next));
    EXPECT_EQ(BlockSize - next, rec.size);
}

TEST_F(CheckRecordTest, NonZeroPaddingIsTorn) {
    put(0, "payload");
    const size_t next = RecordSize(7);
    block[next + 100] = std::byte{1};
    ASSERT_EQ(RecordCheck::Stop, check(next, BlockSize - next));
    EXPECT_EQ(RecoveryStop::TornRecord, stop);
}

TEST_F(CheckRecordTest, StaleLsnAtBlockStart) {
    put(0, "payload");
    // Move the record so its header claims a different position.
    std::vector<std::byte> moved(block.begin(), block.begin() + 64);
    memcpy(block.data() + BlockSize, moved.data(), 64);
    ASSERT_EQ(RecordCheck::Stop, check(BlockSize, BlockSize));
    EXPECT_EQ(RecoveryStop::StaleBytes, stop);
}

TEST_F(CheckRecordTest, ZeroBlockIsUnwritten) {
    ASSERT_EQ(RecordCheck::Stop, check(BlockSize, BlockSize));
    EXPECT_EQ(RecoveryStop::Unwritten, stop);
}

TEST_F(CheckRecordTest, BadCrcIsTorn) {
    put(0, "payload");
    block[RecordHeaderSize + 2] ^= std::byte{0x40};
    ASSERT_EQ(RecordCheck::Stop, check(0, BlockSize));
    EXPECT_EQ(RecoveryStop::TornRecord, stop);
}

TEST_F(CheckRecordTest, OlderEpochStops) {
    put(0, "payload", 4);
    ASSERT_EQ(RecordCheck::Stop, check(0, BlockSize, 5));
    EXPECT_EQ(RecoveryStop::OlderEpoch, stop);
    ASSERT_EQ(RecordCheck::Valid, check(0, BlockSize, 4));
    ASSERT_EQ(RecordCheck::Valid, check(0, BlockSize, 0));
}

TEST_F(CheckRecordTest, NeedMoreWhenTheRecordExtendsPastAvail) {
    put(0, "payload");
    EXPECT_EQ(RecordCheck::NeedMore, check(0, RecordHeaderSize + 3));
    EXPECT_EQ(RecordCheck::NeedMore, check(BlockSize, BlockSize - 1));
}

TEST(ManifestTest, RoundTrip) {
    Manifest m;
    m.epoch = 12;
    m.nextStreamId = 4;
    m.streams = {{0, "kvstore-0", 4096}, {3, "name with spaces", 1 << 30}};
    std::string bytes = EncodeManifest(m);
    Manifest back;
    ASSERT_TRUE(DecodeManifest(bytes, back));
    EXPECT_EQ(12u, back.epoch);
    EXPECT_EQ(4u, back.nextStreamId);
    ASSERT_EQ(2u, back.streams.size());
    EXPECT_EQ(0u, back.streams[0].id);
    EXPECT_EQ("kvstore-0", back.streams[0].name);
    EXPECT_EQ(4096u, back.streams[0].keepFrom);
    EXPECT_EQ(3u, back.streams[1].id);
    EXPECT_EQ("name with spaces", back.streams[1].name);
    EXPECT_EQ(1u << 30, back.streams[1].keepFrom);

    Manifest empty;
    ASSERT_TRUE(DecodeManifest(EncodeManifest(empty), back));
    EXPECT_TRUE(back.streams.empty());
}

TEST(ManifestTest, CorruptionIsRejected) {
    Manifest m;
    m.epoch = 1;
    m.streams = {{0, "a", 0}};
    std::string bytes = EncodeManifest(m);
    Manifest back;

    std::string flipped = bytes;
    flipped[bytes.find("epoch 1") + 6] = '2';
    EXPECT_EQ(Status::Corruption, DecodeManifest(flipped, back).ErrorCode());

    std::string truncated = bytes.substr(0, bytes.size() / 2);
    EXPECT_EQ(Status::Corruption, DecodeManifest(truncated, back).ErrorCode());

    EXPECT_EQ(Status::Corruption, DecodeManifest(Slice(), back).ErrorCode());
    EXPECT_EQ(Status::Corruption,
              DecodeManifest("garbage\ncrc 0\n", back).ErrorCode());
    EXPECT_EQ(Status::Corruption,
              DecodeManifest("garbage\ncrc zz\n", back).ErrorCode());
}
