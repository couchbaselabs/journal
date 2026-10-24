#include "wal/shared/shared_log.h"
#include "wal/shared/tests/test_util.h"

#include <atomic>
#include <chrono>
#include <thread>

using namespace magma;
using namespace magma::shared_log;
using namespace magma::shared_log::test;
using namespace std::chrono_literals;

class SharedLogTest : public LogTest {
protected:
    std::shared_ptr<SharedLog> open() {
        std::shared_ptr<SharedLog> log;
        Status s = SharedLog::Open(config, log);
        EXPECT_TRUE(s) << s.String();
        return log;
    }
    std::unique_ptr<Stream> stream(SharedLog& log, const char* name) {
        std::unique_ptr<Stream> s;
        Status st = log.OpenStream(name, s);
        EXPECT_TRUE(st) << st.String();
        return s;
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
};

TEST_F(SharedLogTest, OpenValidatesTheConfig) {
    std::shared_ptr<SharedLog> log;
    SharedLogConfig bad = config;
    bad.ChunkSize = 64 * 1024 + 8;
    EXPECT_EQ(Status::Invalid, SharedLog::Open(bad, log).ErrorCode());
    bad = config;
    bad.ChunkSize = 4096;
    EXPECT_EQ(Status::Invalid, SharedLog::Open(bad, log).ErrorCode());
    bad = config;
    bad.SegmentSize = 3 * config.ChunkSize;
    EXPECT_EQ(Status::Invalid, SharedLog::Open(bad, log).ErrorCode());
    bad = config;
    bad.NumChunks = 1;
    EXPECT_EQ(Status::Invalid, SharedLog::Open(bad, log).ErrorCode());
    bad = config;
    bad.Path.clear();
    EXPECT_EQ(Status::Invalid, SharedLog::Open(bad, log).ErrorCode());
    EXPECT_FALSE(log);
}

TEST_F(SharedLogTest, LoneWriterIsItsOwnLeader) {
    auto log = open();
    auto s = stream(*log, "kv-1");
    EXPECT_EQ(0u, s->Tail());
    EXPECT_EQ(SegmentHeaderSize, log->Durable());
    EXPECT_EQ(SegmentHeaderSize, log->Start());

    LSN end = 0;
    ASSERT_TRUE(s->Append("hello", end));
    EXPECT_EQ(SegmentHeaderSize + RecordSize(5), end);
    EXPECT_EQ(end, s->Tail());
    ASSERT_TRUE(s->WaitDurable(end));
    EXPECT_GE(log->Durable(), end);

    auto st = log->GetStats();
    EXPECT_EQ(1u, st.NAppends);
    EXPECT_EQ(1u, st.NChunkWrites);
    EXPECT_EQ(1u, st.NSyncs);
    EXPECT_EQ(1u, st.NLeaderFlushes);
    EXPECT_EQ(0u, st.NFollowerWaits);
    EXPECT_EQ(BlockSize, st.NWriteBytes);
    EXPECT_EQ(RecoveryStop::EmptyLog, st.RecoveryStopReason);

    // Already durable: no second write.
    ASSERT_TRUE(s->WaitDurable(end));
    EXPECT_EQ(1u, log->GetStats().NChunkWrites);
}

TEST_F(SharedLogTest, BackgroundFlushersWriteWithoutAWaiter) {
    auto log = open();
    auto s = stream(*log, "kv-1");
    LSN end = 0;
    ASSERT_TRUE(s->Append(std::string(100, 'x'), end));
    ASSERT_TRUE(waitFor([&] { return log->Durable() >= end; }));
    EXPECT_EQ(0u, log->GetStats().NLeaderFlushes);
    EXPECT_EQ(1u, log->GetStats().NChunkWrites);
}

TEST_F(SharedLogTest, GroupCommitAcrossThreadsAndStreams) {
    constexpr int Streams = 8;
    constexpr int ThreadsPerStream = 8;
    constexpr int Appends = 25;
    config.NumFlushers = 4;
    config.NumChunks = 8;
    auto log = open();
    std::vector<std::unique_ptr<Stream>> streams;
    for (int i = 0; i < Streams; i++) {
        streams.push_back(stream(*log, ("kv-" + std::to_string(i)).c_str()));
    }

    std::vector<std::thread> threads;
    std::atomic<LSN> maxEnd{0};
    std::atomic<int> failures{0};
    for (int t = 0; t < Streams * ThreadsPerStream; t++) {
        threads.emplace_back([&, t] {
            Stream& s = *streams[t % Streams];
            LSN prev = 0;
            for (int i = 0; i < Appends; i++) {
                LSN end = 0;
                std::string payload(200 + (t * 37 + i) % 1500,
                                    char('a' + t % 26));
                if (!s.Append(payload, end) || !s.WaitDurable(end)) {
                    failures++;
                    return;
                }
                if (end <= prev || log->Durable() < end) {
                    failures++;
                }
                prev = end;
                LSN seen = maxEnd.load();
                while (seen < end && !maxEnd.compare_exchange_weak(seen, end)) {
                }
            }
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    EXPECT_EQ(0, failures.load());
    EXPECT_GE(log->Durable(), maxEnd.load());

    auto st = log->GetStats();
    EXPECT_EQ(uint64_t(Streams * ThreadsPerStream * Appends), st.NAppends);
    EXPECT_LT(st.NChunkWrites, st.NAppends / 4) << "group commit";
    EXPECT_GT(st.NLeaderFlushes + st.NFollowerWaits, 0u);
    LSN maxTail = 0;
    for (auto& s : streams) {
        maxTail = std::max(maxTail, s->Tail());
    }
    EXPECT_EQ(maxEnd.load(), maxTail);
}

TEST_F(SharedLogTest, WriteFailureFailsTheLogForGood) {
    auto log = open();
    auto s = stream(*log, "kv-1");
    LSN end = 0;
    ASSERT_TRUE(s->Append("ok", end));
    ASSERT_TRUE(s->WaitDurable(end));
    const LSN frozen = log->Durable();

    setWrite(ErrInjectionOps::FailWrite);
    ASSERT_TRUE(s->Append("lost", end)) << "append only reserves";
    Status w = s->WaitDurable(end);
    EXPECT_EQ(Status::IOError, w.ErrorCode());
    EXPECT_EQ(frozen, log->Durable());

    setWrite(ErrInjectionOps::TestWrite);
    EXPECT_EQ(Status::IOError, s->Append("after", end).ErrorCode());
    EXPECT_EQ(Status::IOError, s->WaitDurable(end).ErrorCode());
    EXPECT_EQ(frozen, log->Durable());
}

TEST_F(SharedLogTest, AStreamHasOneOwnerAtATime) {
    auto log = open();
    auto s = stream(*log, "kv-1");
    std::unique_ptr<Stream> again;
    EXPECT_EQ(Status::Invalid, log->OpenStream("kv-1", again).ErrorCode());
    EXPECT_FALSE(again);
    EXPECT_EQ(Status::Invalid, log->DropStream("kv-1").ErrorCode());
    EXPECT_EQ(Status::Invalid, log->OpenStream("a\nb", again).ErrorCode());

    s.reset();
    ASSERT_TRUE(log->OpenStream("kv-1", again));
    again.reset();
    EXPECT_TRUE(log->DropStream("kv-1"));
    EXPECT_TRUE(log->DropStream("kv-1")) << "dropping twice is harmless";
    EXPECT_TRUE(log->DropStream("never"));
}

TEST_F(SharedLogTest, DestructorDrainsEverythingAppended) {
    LSN last = 0;
    {
        auto log = open();
        auto a = stream(*log, "a");
        auto b = stream(*log, "b");
        for (int i = 0; i < 50; i++) {
            LSN end = 0;
            ASSERT_TRUE(a->Append(std::string(3000, 'a'), end));
            ASSERT_TRUE(b->Append(std::string(50, 'b'), end));
            last = std::max(last, end);
        }
        // Streams may outlive the caller's handle; the log drains when the
        // last of them goes.
        log.reset();
    }
    auto log = open();
    auto st = log->GetStats();
    EXPECT_GE(st.RecoveredTail, last);
    EXPECT_LE(st.RecoveredTail, AlignUp(last, BlockSize));
    EXPECT_EQ(RecoveryStop::Unwritten, st.RecoveryStopReason);
    // Nothing new yet: durable sits at the first chunk base past the tail.
    EXPECT_EQ(geometry().NextChunkBase(st.RecoveredTail), st.Durable);
    EXPECT_EQ(st.Durable, log->Durable());
}

TEST_F(SharedLogTest, LargePayloadsAreFragmented) {
    auto log = open();
    auto s = stream(*log, "big");
    const size_t maxPayload = geometry().MaxFragmentPayload();
    LSN end = 0;
    ASSERT_TRUE(s->Append(std::string(maxPayload * 2 + 10, 'f'), end));
    EXPECT_EQ(3u, log->GetStats().NAppends);
    ASSERT_TRUE(s->WaitDurable(end));
    EXPECT_GE(log->Durable(), end);
    EXPECT_GT(end, SegmentHeaderSize + 2 * maxPayload);
}

TEST_F(SharedLogTest, ManyStreamsAndIdsNeverReused) {
    auto log = open();
    std::vector<std::unique_ptr<Stream>> streams;
    for (int i = 0; i < 300; i++) {
        streams.push_back(stream(*log, ("s" + std::to_string(i)).c_str()));
    }
    LSN end = 0;
    for (auto& s : streams) {
        ASSERT_TRUE(s->Append("x", end));
    }
    ASSERT_TRUE(streams.back()->WaitDurable(end));
    streams.clear();
    log.reset();

    log = open();
    Manifest m;
    ASSERT_TRUE(DecodeManifest(readFile(manifestPath(), 0, 1 << 20), m));
    EXPECT_EQ(300u, m.streams.size());
    EXPECT_EQ(300u, m.nextStreamId);
}

TEST_F(SharedLogTest, QueuedReclaimDoesNotUndoANewerRegistration) {
    std::shared_ptr<SharedLog> log;
    ASSERT_TRUE(SharedLog::Open(config, log));
    std::unique_ptr<Stream> a;
    ASSERT_TRUE(log->OpenStream("A", a));
    const std::string rec(1000, 'x');
    const uint64_t segment = config.SegmentSize;
    LSN end = 0;
    auto appendUntil = [&](LSN target) {
        while (log->Durable() < target) {
            ASSERT_TRUE(a->Append(Slice(rec), end));
            ASSERT_TRUE(a->WaitDurable(end));
        }
    };
    appendUntil(segment + 64 * 1024);
    // Hold the maintenance thread inside the next segment's header write,
    // so the reclaim Trim queues runs after OpenStream has saved.
    setWrite([](BasicFile* f, int64_t off, const char* src, size_t len) {
        if (off == 0 && len == BlockSize) {
            std::this_thread::sleep_for(1500ms);
        }
        return ErrInjectionOps::TestWrite(f, off, src, len);
    });
    appendUntil(segment + segment / 4 + 128 * 1024);
    std::this_thread::sleep_for(200ms);
    a->Trim(a->Tail());
    std::unique_ptr<Stream> b;
    ASSERT_TRUE(log->OpenStream("B", b));
    ASSERT_TRUE(waitFor([&] { return log->Start() > segment; }));

    Manifest m;
    ASSERT_TRUE(DecodeManifest(readFile(manifestPath(), 0, 4096), m));
    EXPECT_EQ(2u, m.nextStreamId);
    ASSERT_EQ(2u, m.streams.size()) << "B survived the reclaim";
    EXPECT_EQ("B", m.streams[1].name);
}

TEST_F(SharedLogTest, ReclaimKeepsTheSegmentHoldingTheLastDurableByte) {
    // Only WaitDurable seals, so chunk sizes are exactly what the test
    // appends between waits.
    config.MinFlushInterval = std::chrono::seconds(30);
    const LSN segmentEnd = config.SegmentSize;
    // `step` seals as exactly one block: a record ending on the block
    // boundary would also carry a Pad record.
    const std::string step(BlockSize - 2 * RecordHeaderSize, 'x');
    const std::string block(BlockSize - RecordHeaderSize, 'x');
    {
        std::shared_ptr<SharedLog> log;
        ASSERT_TRUE(SharedLog::Open(config, log));
        std::unique_ptr<Stream> a;
        ASSERT_TRUE(log->OpenStream("A", a));
        LSN end = 0;
        ASSERT_TRUE(a->Append(Slice(step), end));
        ASSERT_TRUE(a->WaitDurable(end));
        // The next segment can never be built.
        setWrite([](BasicFile* f, int64_t off, const char* src, size_t len) {
            if (off == 0 && len == BlockSize) {
                return Status(Status::IOError, "segment header");
            }
            return ErrInjectionOps::TestWrite(f, off, src, len);
        });
        // Durable() is the last record's end; its chunk ends a block later.
        while (log->Durable() < segmentEnd - config.ChunkSize - BlockSize) {
            ASSERT_TRUE(a->Append(Slice(step), end));
            ASSERT_TRUE(a->WaitDurable(end));
        }
        // One exactly full chunk ends the log on the segment boundary.
        for (uint32_t i = 0; i < config.ChunkSize / BlockSize; i++) {
            ASSERT_TRUE(a->Append(Slice(block), end));
        }
        ASSERT_TRUE(a->WaitDurable(end));
        ASSERT_EQ(segmentEnd, log->Durable());

        a->Trim(a->Tail());
        EXPECT_FALSE(waitFor([&] { return !exists(segmentPath(0)); },
                             std::chrono::milliseconds(500)));
        setWrite(ErrInjectionOps::TestWrite);
    }
    std::shared_ptr<SharedLog> log;
    ASSERT_TRUE(SharedLog::Open(config, log));
    EXPECT_GE(log->Durable(), segmentEnd) << "LSNs never go backwards";
}
