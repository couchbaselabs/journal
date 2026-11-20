// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "journal/log_directory.h"
#include "journal/tests/test_util.h"

#include <atomic>

using namespace magma;
using namespace magma::journal;
using namespace magma::journal::detail;
using namespace magma::journal::detail::test;

class LogDirectoryTest : public LogTest {
protected:
    std::unique_ptr<LogDirectory> open(LogDirectory::Recovery& rec) {
        std::unique_ptr<LogDirectory> d;
        Status s = LogDirectory::Open(config, d, rec);
        EXPECT_TRUE(s) << s.String();
        return d;
    }
    std::unique_ptr<LogDirectory> open() {
        LogDirectory::Recovery rec;
        return open(rec);
    }
    std::string block(char fill, size_t n = BlockSize) const {
        return std::string(n, fill);
    }
    SegmentHeader headerOf(uint64_t id) const {
        SegmentHeader h;
        std::string bytes = readFile(segmentPath(id), 0, sizeof(h));
        EXPECT_EQ(sizeof(h), bytes.size());
        memcpy(&h, bytes.data(), sizeof(h));
        return h;
    }
};

TEST_F(LogDirectoryTest, OpenCreatesTheDirectoryAndBumpsTheEpoch) {
    LogDirectory::Recovery rec;
    auto d = open(rec);
    EXPECT_EQ(1u, rec.epoch);
    EXPECT_EQ(0u, rec.tail);
    EXPECT_EQ(RecoveryStop::EmptyLog, rec.stop);
    EXPECT_EQ(SegmentHeaderSize, d->Start());
    ASSERT_TRUE(d->Write(SegmentHeaderSize, block('a')));
    EXPECT_EQ(1u, headerOf(0).Epoch);
    d.reset();

    LogDirectory::Recovery again;
    d = open(again);
    EXPECT_EQ(2u, again.epoch);
    EXPECT_EQ(2u, headerOf(0).Epoch) << "stamped before any write";
}

TEST_F(LogDirectoryTest, WriteCreatesTheSegmentWithAValidHeader) {
    auto d = open();
    ASSERT_TRUE(d->Write(SegmentHeaderSize, block('a')));
    ASSERT_TRUE(exists(segmentPath(0)));
    EXPECT_TRUE(CheckSegmentHeader(headerOf(0), 0, geometry()));
    EXPECT_EQ(1u, headerOf(0).Epoch);
    EXPECT_EQ(block('a'),
              readFile(segmentPath(0), SegmentHeaderSize, BlockSize));

    LSN second = geometry().SegmentStart(1) + SegmentHeaderSize + BlockSize;
    ASSERT_TRUE(d->Write(second, block('b', 2 * BlockSize)));
    EXPECT_TRUE(CheckSegmentHeader(headerOf(1), 1, geometry()));
    EXPECT_EQ(block('b', 2 * BlockSize),
              readFile(segmentPath(1),
                       SegmentHeaderSize + BlockSize,
                       2 * BlockSize));

    Stats s;
    d->AddStats(s);
    EXPECT_EQ(2u, s.NSegmentsCreated);
    EXPECT_EQ(2u, s.NChunkWrites);
    EXPECT_EQ(3 * BlockSize, s.NWriteBytes);
    EXPECT_EQ(2u, s.NSyncs);
    EXPECT_EQ(SegmentHeaderSize, s.Start);
}

TEST_F(LogDirectoryTest, DurabilityModeSelectsDSyncOpenOrExplicitSync) {
    std::atomic<int> syncs{0};
    std::atomic<int> dsyncOpens{0};
    ops->Sync = [&](BasicFile* f) {
        syncs++;
        return ErrInjectionOps::TestSync(f);
    };
    ops->Open = [&](BasicFile* f, int flags) {
        if (flags & File::DSyncIO) {
            dsyncOpens++;
        }
        return ErrInjectionOps::TestOpen(f, flags);
    };

    config.Durability = Durability::FDataSync;
    auto d = open();
    syncs = 0;
    ASSERT_TRUE(d->Write(SegmentHeaderSize, block('a')));
    ASSERT_TRUE(d->Write(SegmentHeaderSize + BlockSize, block('b')));
    // One sync per chunk write beyond those spent creating the segment.
    EXPECT_GE(syncs.load(), 2);
    EXPECT_EQ(0, dsyncOpens.load());
    d.reset();

    config.Durability = Durability::DSync;
    config.Path = dir + "-dsync";
    d = open();
    syncs = 0;
    ASSERT_TRUE(d->Write(SegmentHeaderSize, block('a')));
    EXPECT_EQ(1, dsyncOpens.load());
    const int afterCreate = syncs.load();
    ASSERT_TRUE(d->Write(SegmentHeaderSize + BlockSize, block('b')));
    EXPECT_EQ(afterCreate, syncs.load()) << "no explicit sync under O_DSYNC";
    d.reset();
    std::filesystem::remove_all(config.Path);
}

TEST_F(LogDirectoryTest, WriteFailureIsReturned) {
    auto d = open();
    ASSERT_TRUE(d->Write(SegmentHeaderSize, block('a')));
    setWrite(ErrInjectionOps::FailWrite);
    Status s = d->Write(SegmentHeaderSize + BlockSize, block('b'));
    EXPECT_EQ(Status::IOError, s.ErrorCode());
    setWrite(ErrInjectionOps::TestWrite);
    EXPECT_TRUE(d->Write(SegmentHeaderSize + BlockSize, block('b')));
}

TEST_F(LogDirectoryTest, EpochExceedsAChunkWrittenAheadOfAHole) {
    // Life 1 lands a chunk one slot past an unwritten one, then dies.
    const LSN base = SegmentHeaderSize;
    const LSN ahead = base + config.ChunkSize;
    {
        auto d = open();
        std::string chunk = encodeRecord(ahead, 1, 0, "ahead", 1);
        chunk.resize(BlockSize, '\0');
        ASSERT_TRUE(d->Write(ahead, chunk));
    }

    // No record carries epoch 1 below the hole; only the header does.
    LogDirectory::Recovery rec;
    auto d = open(rec);
    EXPECT_EQ(RecoveryStop::Unwritten, rec.stop);
    EXPECT_EQ(2u, rec.epoch);

    // Life 2 fills the hole with an exactly full chunk. Epoch 1 behind it
    // is a ghost now, and the scan must not run on into it.
    std::string full = encodeRecord(
            base, 1, 0, std::string(config.ChunkSize - 32, 'x'), rec.epoch);
    ASSERT_EQ(config.ChunkSize, full.size());
    ASSERT_TRUE(d->Write(base, full));
    d.reset();

    d = open(rec);
    EXPECT_EQ(RecoveryStop::OlderEpoch, rec.stop);
    EXPECT_EQ(ahead, rec.tail);
    EXPECT_EQ(3u, rec.epoch);
}

TEST_F(LogDirectoryTest, OlderSegmentFormatIsRejected) {
    auto d = open();
    ASSERT_TRUE(d->Write(SegmentHeaderSize, block('a')));
    d.reset();

    ASSERT_EQ(SegmentFormatVersion, 2u);
    writeFile(segmentPath(0), 0, std::string("\x01\x00", 2));
    std::unique_ptr<LogDirectory> reopened;
    LogDirectory::Recovery rec;
    EXPECT_EQ(Status::Invalid,
              LogDirectory::Open(config, reopened, rec).ErrorCode());
}

TEST_F(LogDirectoryTest, SegmentGeometryIsFixedForTheDirectory) {
    auto d = open();
    ASSERT_TRUE(d->Write(SegmentHeaderSize, block('a')));
    d.reset();

    config.SegmentSize *= 2;
    std::unique_ptr<LogDirectory> reopened;
    LogDirectory::Recovery rec;
    EXPECT_EQ(Status::Invalid,
              LogDirectory::Open(config, reopened, rec).ErrorCode());
    config.SegmentSize /= 2;
    config.ChunkSize *= 2;
    EXPECT_EQ(Status::Invalid,
              LogDirectory::Open(config, reopened, rec).ErrorCode());
    config.ChunkSize /= 2;

    writeFile(segmentPath(0), 8, "\xff");
    EXPECT_EQ(Status::Corruption,
              LogDirectory::Open(config, reopened, rec).ErrorCode());
}

TEST_F(LogDirectoryTest, LeftoversFromACrashedCreationAreRemoved) {
    std::filesystem::create_directories(dir);
    writeFile(dir + "/prepare-7.wal", 0, "junk");
    auto d = open();
    EXPECT_FALSE(exists(dir + "/prepare-7.wal"));
}
