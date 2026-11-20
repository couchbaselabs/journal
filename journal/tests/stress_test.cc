// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// 64 writer threads over 8 streams, every acknowledged record replayed and
// verified, live and again after a restart.
#include "journal/journal.h"
#include "journal/tests/test_util.h"

#include <atomic>
#include <map>
#include <random>
#include <set>
#include <thread>

using namespace magma;
using namespace magma::journal;
using namespace magma::journal::detail;
using namespace magma::journal::detail::test;
using namespace std::chrono_literals;

namespace {

constexpr int Streams = 8;
constexpr int ThreadsPerStream = 8;
constexpr int Appends = 60;

struct Acked {
    int thread;
    int seq;
    LSN end;
    size_t size;
};

std::string payloadFor(int thread, int seq, size_t size) {
    std::string p = std::to_string(thread) + ":" + std::to_string(seq) + ":";
    p.resize(std::max(p.size(), size), char('a' + (thread + seq) % 26));
    return p;
}

} // namespace

class StressTest : public LogTest {
protected:
    void SetUp() override {
        LogTest::SetUp();
        config.FS = DefaultFileSystem();
        config.NumChunks = 8;
        config.NumFlushers = 4;
        config.MinFlushInterval = 100us;
        config.MinFlushBytes = 16 * 1024;
    }

    std::shared_ptr<Journal> open() {
        std::shared_ptr<Journal> log;
        Status s = Journal::Open(config, log);
        EXPECT_TRUE(s) << s.String();
        return log;
    }

    // Every record of `s` from Start() must be exactly the acked set, in
    // LSN order, with the payload and End that Append reported.
    void verify(Journal& log, uint32_t id, const std::vector<Acked>& acked) {
        std::map<LSN, Acked> byEnd;
        for (auto& a : acked) {
            byEnd[a.end] = a;
        }
        std::unique_ptr<Reader> r;
        ASSERT_TRUE(log.NewReader(log.Start(), r));
        size_t n = 0;
        LSN prev = 0;
        for (; r->Valid(); r->Next()) {
            if (r->StreamId() != id) {
                continue;
            }
            n++;
            auto it = byEnd.find(r->End());
            ASSERT_NE(byEnd.end(), it)
                    << "unexpected record ending at " << r->End();
            ASSERT_EQ(payloadFor(it->second.thread,
                                 it->second.seq,
                                 it->second.size),
                      r->Payload().ToString());
            ASSERT_GT(r->End(), prev) << "yielded in completion order";
            ASSERT_LT(r->Begin(), r->End());
            prev = r->End();
        }
        ASSERT_TRUE(r->GetStatus()) << r->GetStatus().String();
        EXPECT_EQ(byEnd.size(), n);
    }
};

TEST_F(StressTest, SixtyFourWritersEightStreamsReplayAndVerify) {
    auto log = open();
    std::vector<std::unique_ptr<Stream>> streams;
    for (int i = 0; i < Streams; i++) {
        std::unique_ptr<Stream> s;
        ASSERT_TRUE(log->OpenStream(i, s));
        streams.push_back(std::move(s));
    }

    std::vector<std::vector<Acked>> acked(Streams * ThreadsPerStream);
    std::atomic<int> failures{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < Streams * ThreadsPerStream; t++) {
        threads.emplace_back([&, t] {
            std::mt19937 rng(t);
            Stream& s = *streams[t % Streams];
            for (int i = 0; i < Appends; i++) {
                size_t size = rng() % 20 == 0 ? 60000 + rng() % 80000
                                              : 10 + rng() % 4000;
                LSN end = 0;
                if (!s.Append(payloadFor(t, i, size), end)) {
                    failures++;
                    return;
                }
                if (rng() % 2 == 0 && !s.WaitDurable(end)) {
                    failures++;
                    return;
                }
                acked[t].push_back({t, i, end, size});
            }
            if (!s.WaitDurable(s.Tail())) {
                failures++;
            }
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    ASSERT_EQ(0, failures.load());

    std::vector<std::vector<Acked>> perStream(Streams);
    for (int t = 0; t < Streams * ThreadsPerStream; t++) {
        auto& dst = perStream[t % Streams];
        dst.insert(dst.end(), acked[t].begin(), acked[t].end());
    }
    for (int i = 0; i < Streams; i++) {
        verify(*log, i, perStream[i]);
    }
    auto st = log->GetStats();
    EXPECT_GE(st.NAppends, uint64_t(Streams * ThreadsPerStream * Appends))
            << "fragments add physical records";
    EXPECT_LT(st.NChunkWrites, st.NAppends / 2) << "group commit";

    streams.clear();
    log.reset();
    log = open();
    EXPECT_EQ(st.Durable, log->GetStats().RecoveredTail);
    for (int i = 0; i < Streams; i++) {
        verify(*log, i, perStream[i]);
    }
    ASSERT_TRUE(log->Trim(log->Durable()));
    for (int i = 0; i < 5000 && log->Start() == SegmentHeaderSize; i++) {
        std::this_thread::sleep_for(1ms);
    }
    EXPECT_GT(log->Start(), SegmentHeaderSize) << "reclaimed after trim";
}
