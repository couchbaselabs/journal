#include "wal/shared/log_directory.h"
#include "wal/shared/tests/test_util.h"

#include <atomic>
#include <chrono>
#include <thread>

using namespace magma;
using namespace magma::shared_log;
using namespace magma::shared_log::test;
using namespace std::chrono_literals;

// The maintenance thread: prepare-ahead, the recycle pool and reclaim.
class MaintenanceTest : public LogTest {
protected:
    std::unique_ptr<LogDirectory> open() {
        std::unique_ptr<LogDirectory> d;
        Status s = LogDirectory::Open(config, d, rec);
        EXPECT_TRUE(s) << s.String();
        return d;
    }
    template <class Pred>
    bool waitFor(Pred pred, std::chrono::milliseconds limit = 5s) {
        auto deadline = std::chrono::steady_clock::now() + limit;
        while (!pred()) {
            if (std::chrono::steady_clock::now() > deadline) {
                return false;
            }
            std::this_thread::sleep_for(1ms);
        }
        return true;
    }
    SharedLogStats stats(const LogDirectory& d) {
        SharedLogStats s;
        d.AddStats(s);
        return s;
    }
    // One block written at the first chunk of segment `id`.
    void writeInto(LogDirectory& d, uint64_t id, char fill = 'x') {
        ASSERT_TRUE(d.Write(geometry().SegmentStart(id) + SegmentHeaderSize,
                            std::string(BlockSize, fill)));
    }
    Manifest manifestWith(LSN keepFrom) {
        Manifest m;
        m.nextStreamId = 1;
        m.streams = {{0, "s", keepFrom}};
        return m;
    }
    std::vector<std::string> recycleFiles() {
        std::vector<std::string> out;
        for (auto& n : listDir()) {
            if (n.rfind("recycle-", 0) == 0) {
                out.push_back(n);
            }
        }
        return out;
    }

    LogDirectory::Recovery rec;
};

TEST_F(MaintenanceTest, FirstSegmentAndTheNextArePreparedOffThread) {
    config.PrewriteSegments = true;
    auto d = open();
    ASSERT_TRUE(waitFor([&] { return exists(segmentPath(0)); }));
    EXPECT_EQ(config.SegmentSize, std::filesystem::file_size(segmentPath(0)))
            << "prewritten to full size";
    EXPECT_FALSE(exists(segmentPath(1)));

    // Past a quarter of segment 0 the next one gets built in the
    // background, before any writer reaches it.
    LSN late = geometry().SegmentStart(0) + config.SegmentSize / 2;
    ASSERT_TRUE(d->Write(late, std::string(BlockSize, 'x')));
    ASSERT_TRUE(waitFor([&] { return exists(segmentPath(1)); }));
    EXPECT_EQ(config.SegmentSize, std::filesystem::file_size(segmentPath(1)));
    EXPECT_TRUE(waitFor([&] { return stats(*d).NSegmentsCreated == 2; }));
    EXPECT_FALSE(exists(segmentPath(2)));
}

TEST_F(MaintenanceTest, ReclaimParksSegmentsAndNewOnesReuseThem) {
    auto d = open();
    for (uint64_t id = 0; id < 3; id++) {
        writeInto(*d, id);
    }
    EXPECT_EQ(SegmentHeaderSize, d->Start());

    const LSN keepFrom = geometry().SegmentStart(2) + SegmentHeaderSize + 64;
    d->Reclaim(keepFrom, manifestWith(keepFrom));
    ASSERT_TRUE(waitFor([&] {
        return d->Start() == geometry().SegmentStart(2) + SegmentHeaderSize;
    }));
    EXPECT_FALSE(exists(segmentPath(0)));
    EXPECT_FALSE(exists(segmentPath(1)));
    EXPECT_TRUE(exists(segmentPath(2)));
    EXPECT_EQ((std::vector<std::string>{"recycle-0.wal", "recycle-1.wal"}),
              recycleFiles());
    EXPECT_EQ(2u, stats(*d).NSegmentsReclaimed);

    // The snapshot that justified the reclaim is on disk.
    Manifest m;
    ASSERT_TRUE(DecodeManifest(readFile(manifestPath(), 0, 4096), m));
    ASSERT_EQ(1u, m.streams.size());
    EXPECT_EQ(keepFrom, m.streams[0].keepFrom);

    // The next segment comes out of the pool, oldest first.
    writeInto(*d, 3);
    EXPECT_EQ((std::vector<std::string>{"recycle-1.wal"}), recycleFiles());
    EXPECT_EQ(1u, stats(*d).NSegmentsRecycled);
    EXPECT_TRUE(exists(segmentPath(3)));
    std::string bytes = readFile(segmentPath(3), 0, sizeof(SegmentHeader));
    SegmentHeader h;
    memcpy(&h, bytes.data(), sizeof(h));
    EXPECT_TRUE(CheckSegmentHeader(h, 3, geometry()));
}

TEST_F(MaintenanceTest, RestartAdoptsTheRecyclePool) {
    auto d = open();
    for (uint64_t id = 0; id < 3; id++) {
        writeInto(*d, id);
    }
    const LSN keepFrom = geometry().SegmentStart(2) + SegmentHeaderSize;
    d->Reclaim(keepFrom, manifestWith(keepFrom));
    ASSERT_TRUE(waitFor([&] { return recycleFiles().size() == 2; }));
    d.reset();

    d = open();
    EXPECT_EQ(keepFrom, d->Start());
    EXPECT_EQ(keepFrom, rec.tail);
    writeInto(*d, 3);
    EXPECT_EQ(1u, stats(*d).NSegmentsRecycled);
    EXPECT_EQ(1u, recycleFiles().size());
}

TEST_F(MaintenanceTest, ReclaimStopsBelowKeepFromAndSpillsPastThePoolCap) {
    config.MaxRecycledSegments = 1;
    auto d = open();
    for (uint64_t id = 0; id < 4; id++) {
        writeInto(*d, id);
    }
    const LSN keepFrom = geometry().SegmentStart(3) - 8;
    d->Reclaim(keepFrom, manifestWith(keepFrom));
    ASSERT_TRUE(waitFor([&] {
        return d->Start() == geometry().SegmentStart(2) + SegmentHeaderSize;
    }));
    EXPECT_TRUE(exists(segmentPath(2))) << "holds keepFrom";
    EXPECT_EQ((std::vector<std::string>{"recycle-0.wal"}), recycleFiles());
    EXPECT_EQ(2u, stats(*d).NSegmentsReclaimed);
}

TEST_F(MaintenanceTest, ReclaimFailureIsCountedAndTheNextCallRetries) {
    auto d = open();
    for (uint64_t id = 0; id < 2; id++) {
        writeInto(*d, id);
    }
    const LSN keepFrom = geometry().SegmentStart(1) + SegmentHeaderSize;
    ops->Write = ErrInjectionOps::FailWrite;
    d->Reclaim(keepFrom, manifestWith(keepFrom));
    ASSERT_TRUE(waitFor([&] { return stats(*d).NReclaimErrors == 1; }));
    EXPECT_TRUE(exists(segmentPath(0)))
            << "nothing removed before the manifest";
    EXPECT_EQ(SegmentHeaderSize, d->Start());
    ops->Write = ErrInjectionOps::TestWrite;

    d->Reclaim(keepFrom, manifestWith(keepFrom));
    ASSERT_TRUE(waitFor([&] { return d->Start() == keepFrom; }));
    EXPECT_FALSE(exists(segmentPath(0)));
    EXPECT_EQ(1u, stats(*d).NReclaimErrors);
}
