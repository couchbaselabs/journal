// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// NotifyDurable: each callback fires exactly once, in LSN order within one
// drain, from whichever thread publishes or registers, without opening the
// batch window.
#include "journal/journal.h"
#include "journal/tests/test_util.h"

#include <atomic>
#include <chrono>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

using namespace journal;
using namespace journal;
using namespace journal::detail;
using namespace journal::detail::test;
using namespace std::chrono_literals;

class NotifyTest : public LogTest {
protected:
    std::shared_ptr<Journal> open() {
        std::shared_ptr<Journal> log;
        Status s = Journal::Open(config, log);
        EXPECT_TRUE(s) << s.String();
        return log;
    }
    std::unique_ptr<Stream> stream(Journal& log, uint32_t id) {
        std::unique_ptr<Stream> s;
        Status st = log.OpenStream(id, s);
        EXPECT_TRUE(st) << st.String();
        return s;
    }
    LSN append(Stream& s, const std::string& payload) {
        LSN end = 0;
        EXPECT_TRUE(s.Append(payload, end));
        return end;
    }

    // Registers a callback whose capture (the log, or a Stream of it) is
    // the only reference left by the time the record is durable, so the
    // flusher that runs the callback destroys the log.
    void dropLastReferenceOnAFlusher(bool viaStream) {
        // TearDown swaps TestFile's callback, which is not safe against
        // the teardown thread still closing files.
        config.FS = DefaultFileSystem();
        config.MinFlushInterval = 50ms;
        const std::thread::id me = std::this_thread::get_id();
        std::atomic<int> fired{0};
        std::atomic<bool> durableOnAnotherThread{false};
        std::atomic<bool> cancelled{false};
        {
            auto log = open();
            std::shared_ptr<Stream> s = stream(*log, 0);
            LSN end = append(*s, std::string(100, 'x'));
            std::shared_ptr<void> keep = viaStream ? std::shared_ptr<void>(s)
                                                   : std::shared_ptr<void>(log);
            log->NotifyDurable(
                    end,
                    [keep, me, &fired, &durableOnAnotherThread](Status st) {
                        durableOnAnotherThread =
                                st && std::this_thread::get_id() != me;
                        fired++;
                    });
            log->NotifyDurable(end + config.SegmentSize, [&](Status st) {
                cancelled = st.ErrorCode() == Status::Cancelled;
            });
        }
        ASSERT_TRUE(waitFor([&] { return cancelled.load(); }));
        EXPECT_EQ(1, fired);
        EXPECT_TRUE(durableOnAnotherThread);
    }
};

TEST_F(NotifyTest, FiresInlineWhenAlreadyDurable) {
    auto log = open();
    auto s = stream(*log, 0);
    LSN end = append(*s, "x");
    ASSERT_TRUE(s->WaitDurable(end));
    std::optional<Status> got;
    std::thread::id ran;
    log->NotifyDurable(end, [&](Status st) {
        got = st;
        ran = std::this_thread::get_id();
    });
    ASSERT_TRUE(got.has_value());
    EXPECT_TRUE(*got) << got->String();
    EXPECT_EQ(std::this_thread::get_id(), ran);
}

TEST_F(NotifyTest, FiresFromABackgroundFlusherWithoutAWaiter) {
    config.MinFlushInterval = 20ms;
    auto log = open();
    auto s = stream(*log, 0);
    const std::thread::id me = std::this_thread::get_id();
    std::atomic<bool> fired{false};
    std::atomic<bool> durableOnAnotherThread{false};
    LSN end = append(*s, std::string(100, 'x'));
    log->NotifyDurable(end, [&](Status st) {
        durableOnAnotherThread =
                st && log->Durable() >= end && std::this_thread::get_id() != me;
        fired = true;
    });
    ASSERT_TRUE(waitFor([&] { return fired.load(); }));
    EXPECT_TRUE(durableOnAnotherThread);
    EXPECT_EQ(0u, log->GetStats().NLeaderFlushes);
}

// Long enough idle for the flushers to sleep until a record arrives.
TEST_F(NotifyTest, FiresFromAFlusherAfterTheJournalIdles) {
    config.MinFlushInterval = 200us;
    auto log = open();
    auto s = stream(*log, 0);
    for (int i = 0; i < 3; i++) {
        std::this_thread::sleep_for(300ms);
        std::atomic<bool> fired{false};
        log->NotifyDurable(append(*s, std::string(100, 'x')),
                           [&](Status st) { fired = bool(st); });
        ASSERT_TRUE(waitFor([&] { return fired.load(); })) << i;
    }
    EXPECT_EQ(0u, log->GetStats().NLeaderFlushes);
}

TEST_F(NotifyTest, IsNotAWaiterAndLeavesTheBatchWindowClosed) {
    config.MinFlushInterval = 30s;
    auto log = open();
    auto s = stream(*log, 0);
    LSN end = append(*s, "x");
    std::atomic<bool> fired{false};
    log->NotifyDurable(end, [&](Status) { fired = true; });
    std::this_thread::sleep_for(50ms);
    EXPECT_FALSE(fired);
    EXPECT_EQ(0u, log->GetStats().NChunkWrites);

    ASSERT_TRUE(s->WaitDurable(end));
    ASSERT_TRUE(waitFor([&] { return fired.load(); }));
    EXPECT_EQ(1u, log->GetStats().NChunkWrites);
}

TEST_F(NotifyTest, FiresInLsnOrderAcrossOnePublish) {
    config.MinFlushInterval = 30s;
    auto log = open();
    auto s = stream(*log, 0);
    std::vector<LSN> ends;
    for (int i = 0; i < 5; i++) {
        ends.push_back(append(*s, "r" + std::to_string(i)));
    }
    std::mutex m;
    std::vector<LSN> fired;
    for (LSN e : {ends[3], ends[0], ends[4], ends[2], ends[1]}) {
        log->NotifyDurable(e, [&, e](Status st) {
            std::lock_guard<std::mutex> lk(m);
            if (st) {
                fired.push_back(e);
            }
        });
    }
    {
        std::lock_guard<std::mutex> lk(m);
        EXPECT_TRUE(fired.empty());
    }
    ASSERT_TRUE(s->WaitDurable(ends[4]));
    ASSERT_TRUE(waitFor([&] {
        std::lock_guard<std::mutex> lk(m);
        return fired.size() == ends.size();
    }));
    EXPECT_EQ(ends, fired);
    EXPECT_EQ(1u, log->GetStats().NChunkWrites);
}

TEST_F(NotifyTest, FailureFiresTheErrorAndLaterRegistrationsFireInline) {
    auto log = open();
    auto s = stream(*log, 0);
    LSN ok = append(*s, "ok");
    ASSERT_TRUE(s->WaitDurable(ok));

    setWrite(ErrInjectionOps::FailWrite);
    LSN lost = append(*s, "lost");
    std::mutex m;
    std::optional<Status> got;
    log->NotifyDurable(lost, [&](Status st) {
        std::lock_guard<std::mutex> lk(m);
        got = st;
    });
    EXPECT_EQ(Status::IOError, s->WaitDurable(lost).ErrorCode());
    ASSERT_TRUE(waitFor([&] {
        std::lock_guard<std::mutex> lk(m);
        return got.has_value();
    }));
    EXPECT_EQ(Status::IOError, got->ErrorCode());

    std::optional<Status> later;
    log->NotifyDurable(lost, [&](Status st) { later = st; });
    ASSERT_TRUE(later.has_value());
    EXPECT_EQ(Status::IOError, later->ErrorCode());

    // What was durable before the failure still is, as for WaitDurable.
    std::optional<Status> before;
    log->NotifyDurable(ok, [&](Status st) { before = st; });
    ASSERT_TRUE(before.has_value());
    EXPECT_TRUE(*before) << before->String();
}

TEST_F(NotifyTest, DestructorFiresCancelledForAnLsnNeverAppended) {
    auto log = open();
    auto s = stream(*log, 0);
    std::optional<Status> got;
    log->NotifyDurable(log->Durable() + config.SegmentSize,
                       [&](Status st) { got = st; });
    EXPECT_FALSE(got.has_value());
    s.reset();
    log.reset();
    ASSERT_TRUE(got.has_value());
    EXPECT_EQ(Status::Cancelled, got->ErrorCode());
}

TEST_F(NotifyTest, DestructorFiresCancelledForACallbackRegisteredByAnother) {
    auto log = open();
    auto s = stream(*log, 0);
    const LSN never = log->Durable() + config.SegmentSize;
    std::optional<Status> outer, inner;
    // The log is under destruction when outer runs; a raw pointer is the
    // only way left to reach it.
    Journal* raw = log.get();
    log->NotifyDurable(never, [&](Status st) {
        outer = st;
        raw->NotifyDurable(never, [&](Status later) { inner = later; });
    });
    s.reset();
    log.reset();
    ASSERT_TRUE(outer.has_value());
    EXPECT_EQ(Status::Cancelled, outer->ErrorCode());
    ASSERT_TRUE(inner.has_value());
    EXPECT_EQ(Status::Cancelled, inner->ErrorCode());
}

TEST_F(NotifyTest, CallbackMayOwnTheLastReferenceToTheLog) {
    dropLastReferenceOnAFlusher(false);
}

TEST_F(NotifyTest, CallbackMayOwnTheLastReferenceThroughAStream) {
    dropLastReferenceOnAFlusher(true);
}

TEST_F(NotifyTest, EveryRegistrationFiresExactlyOnceUnderLoad) {
    constexpr int Threads = 8;
    constexpr int Appends = 10000;
    config.FS = DefaultFileSystem();
    auto log = open();
    std::vector<std::unique_ptr<Stream>> streams;
    for (int t = 0; t < Threads; t++) {
        streams.push_back(stream(*log, t));
    }
    std::vector<std::atomic<int>> fired(Threads * Appends);
    std::atomic<int> total{0};
    std::atomic<int> bad{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < Threads; t++) {
        threads.emplace_back([&, t] {
            Stream& s = *streams[t];
            for (int i = 0; i < Appends; i++) {
                LSN end = 0;
                if (!s.Append("p", end)) {
                    bad++;
                    return;
                }
                const int k = t * Appends + i;
                log->NotifyDurable(end, [&, k, end](Status st) {
                    if (!st || log->Durable() < end) {
                        bad++;
                    }
                    fired[k]++;
                    total++;
                });
                if (i % 1000 == 999 && !s.WaitDurable(end)) {
                    bad++;
                }
            }
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    ASSERT_TRUE(waitFor([&] { return total.load() == Threads * Appends; }));
    EXPECT_EQ(0, bad.load());
    int notOnce = 0;
    for (auto& f : fired) {
        notOnce += f.load() != 1;
    }
    EXPECT_EQ(0, notOnce);
    EXPECT_GT(log->GetStats().NChunkWrites, 1u);
}

// Append's callback: once per record, after Durable() covers it, with no
// waiter and without waiting out the batch window.
TEST_F(NotifyTest, AppendCallbacksFireOnceEachAfterTheRecordIsDurable) {
    config.MinFlushInterval = std::chrono::seconds(10);
    auto log = open();
    constexpr int Threads = 8;
    constexpr int PerThread = 2000;
    // A callback may run before Append returns, so it records Durable() and
    // the check against the record's end comes after.
    std::vector<std::vector<LSN>> ends(Threads, std::vector<LSN>(PerThread));
    std::vector<std::vector<LSN>> seen(Threads, std::vector<LSN>(PerThread));
    std::vector<std::vector<std::atomic<int>>> runs(Threads);
    for (auto& r : runs) {
        r = std::vector<std::atomic<int>>(PerThread);
    }
    std::atomic<int> fired{0};
    std::atomic<int> failed{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < Threads; t++) {
        threads.emplace_back([&, t] {
            auto s = stream(*log, uint32_t(t));
            for (int i = 0; i < PerThread; i++) {
                Journal* j = log.get();
                ASSERT_TRUE(s->Append(std::string(64, 'x'),
                                      ends[t][i],
                                      [&, j, t, i](Status st) {
                                          seen[t][i] = j->Durable();
                                          if (!st) {
                                              failed++;
                                          }
                                          runs[t][i]++;
                                          fired++;
                                      }));
            }
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    ASSERT_TRUE(waitFor([&] { return fired.load() == Threads * PerThread; }));
    EXPECT_EQ(0, failed.load());
    for (int t = 0; t < Threads; t++) {
        for (int i = 0; i < PerThread; i++) {
            ASSERT_EQ(1, runs[t][i].load()) << t << " " << i;
            ASSERT_GE(seen[t][i], ends[t][i]) << t << " " << i;
        }
    }
}
