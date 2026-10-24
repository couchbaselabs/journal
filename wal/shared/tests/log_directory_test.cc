#include "wal/shared/log_directory.h"
#include "wal/shared/tests/test_util.h"

#include <atomic>

using namespace magma;
using namespace magma::shared_log;
using namespace magma::shared_log::test;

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
    EXPECT_TRUE(exists(manifestPath()));
    EXPECT_EQ(1u, rec.manifest.epoch);
    EXPECT_EQ(0u, rec.tail);
    EXPECT_EQ(RecoveryStop::EmptyLog, rec.stop);
    EXPECT_EQ(SegmentHeaderSize, d->Start());
    d.reset();

    LogDirectory::Recovery again;
    d = open(again);
    EXPECT_EQ(2u, again.manifest.epoch);
}

TEST_F(LogDirectoryTest, WriteCreatesTheSegmentWithAValidHeader) {
    auto d = open();
    ASSERT_TRUE(d->Write(SegmentHeaderSize, block('a')));
    ASSERT_TRUE(exists(segmentPath(0)));
    EXPECT_TRUE(CheckSegmentHeader(headerOf(0), 0, geometry()));
    EXPECT_EQ(block('a'),
              readFile(segmentPath(0), SegmentHeaderSize, BlockSize));

    LSN second = geometry().SegmentStart(1) + SegmentHeaderSize + BlockSize;
    ASSERT_TRUE(d->Write(second, block('b', 2 * BlockSize)));
    EXPECT_TRUE(CheckSegmentHeader(headerOf(1), 1, geometry()));
    EXPECT_EQ(block('b', 2 * BlockSize),
              readFile(segmentPath(1),
                       SegmentHeaderSize + BlockSize,
                       2 * BlockSize));

    SharedLogStats s;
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

    config.Durability = WALDurability::FDataSync;
    auto d = open();
    syncs = 0;
    ASSERT_TRUE(d->Write(SegmentHeaderSize, block('a')));
    ASSERT_TRUE(d->Write(SegmentHeaderSize + BlockSize, block('b')));
    // One sync per chunk write beyond those spent creating the segment.
    EXPECT_GE(syncs.load(), 2);
    EXPECT_EQ(0, dsyncOpens.load());
    d.reset();

    config.Durability = WALDurability::DSync;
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
    ops->Write = ErrInjectionOps::FailWrite;
    Status s = d->Write(SegmentHeaderSize + BlockSize, block('b'));
    EXPECT_EQ(Status::IOError, s.ErrorCode());
    ops->Write = ErrInjectionOps::TestWrite;
    EXPECT_TRUE(d->Write(SegmentHeaderSize + BlockSize, block('b')));
}

TEST_F(LogDirectoryTest, ManifestReplaceIsAtomic) {
    auto d = open();
    Manifest m;
    m.nextStreamId = 3;
    m.streams = {{0, "a", 4096}, {2, "b", 8192}};
    ASSERT_TRUE(d->SaveManifest(m));

    ops->Write = ErrInjectionOps::FailWrite;
    Manifest newer = m;
    newer.streams[0].keepFrom = 1 << 20;
    EXPECT_FALSE(d->SaveManifest(newer));
    ops->Write = ErrInjectionOps::TestWrite;

    // The crash left the old manifest in place and only a tmp behind.
    std::string bytes = readFile(manifestPath(), 0, 4096);
    Manifest onDisk;
    ASSERT_TRUE(DecodeManifest(bytes, onDisk));
    EXPECT_EQ(4096u, onDisk.streams[0].keepFrom);
    EXPECT_EQ(1u, onDisk.epoch) << "the directory's epoch, not the caller's";
    d.reset();

    LogDirectory::Recovery rec;
    d = open(rec);
    ASSERT_EQ(2u, rec.manifest.streams.size());
    EXPECT_EQ("b", rec.manifest.streams[1].name);
    EXPECT_EQ(3u, rec.manifest.nextStreamId);
    EXPECT_EQ(2u, rec.manifest.epoch);
    EXPECT_FALSE(exists(dir + "/MANIFEST.tmp"));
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
    writeFile(dir + "/MANIFEST.tmp", 0, "junk");
    auto d = open();
    EXPECT_FALSE(exists(dir + "/prepare-7.wal"));
    EXPECT_FALSE(exists(dir + "/MANIFEST.tmp"));
    EXPECT_EQ((std::vector<std::string>{"MANIFEST"}), listDir());
}

TEST_F(LogDirectoryTest, StartIsTheOldestLiveSegment) {
    auto d = open();
    LSN inThird = geometry().SegmentStart(3) + SegmentHeaderSize;
    ASSERT_TRUE(d->Write(inThird, block('c')));
    d.reset();
    LogDirectory::Recovery rec;
    d = open(rec);
    EXPECT_EQ(inThird, d->Start());
}
