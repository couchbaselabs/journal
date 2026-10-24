#include "wal/shared/log_directory.h"
#include "wal/shared/shared_log.h"
#include "wal/shared/tests/test_util.h"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <map>
#include <thread>

using namespace magma;
using namespace magma::shared_log;
using namespace magma::shared_log::test;
using namespace std::chrono_literals;

// Reading back, trimming, and what survives a restart.
class ReplayTest : public LogTest {
protected:
    struct Rec {
        LSN begin;
        LSN end;
        std::string payload;
        std::string stream;
    };

    std::shared_ptr<SharedLog> open() {
        std::shared_ptr<SharedLog> log;
        Status s = SharedLog::Open(config, log);
        EXPECT_TRUE(s) << s.String();
        return log;
    }
    std::unique_ptr<Stream> stream(SharedLog& log, const std::string& name) {
        std::unique_ptr<Stream> s;
        Status st = log.OpenStream(name, s);
        EXPECT_TRUE(st) << st.String();
        return s;
    }
    LSN append(Stream& s, const std::string& payload, bool wait = true) {
        LSN end = 0;
        EXPECT_TRUE(s.Append(payload, end));
        if (wait) {
            EXPECT_TRUE(s.WaitDurable(end));
        }
        return end;
    }
    std::vector<Rec> collect(Status st,
                             std::unique_ptr<LogReader>& r,
                             Status* status) {
        std::vector<Rec> out;
        if (st) {
            for (; r->Valid(); r->Next()) {
                out.push_back({r->Begin(),
                               r->End(),
                               r->Payload().ToString(),
                               std::string(r->StreamName())});
            }
            st = r->GetStatus();
        }
        if (status) {
            *status = st;
        } else {
            EXPECT_TRUE(st) << st.String();
        }
        return out;
    }
    std::vector<Rec> readAll(const Stream& s,
                             LSN from,
                             Status* status = nullptr) {
        std::unique_ptr<LogReader> r;
        return collect(s.NewReader(from, r), r, status);
    }
    std::vector<Rec> readLog(const SharedLog& log,
                             LSN from,
                             Status* status = nullptr) {
        std::unique_ptr<LogReader> r;
        return collect(log.NewReader(from, r), r, status);
    }
    std::vector<std::string> payloads(const std::vector<Rec>& recs) {
        std::vector<std::string> out;
        for (auto& r : recs) {
            out.push_back(r.payload);
        }
        return out;
    }
    // Everything but the payload bytes, so a mismatch stays readable.
    std::vector<std::string> summary(const std::vector<Rec>& recs) {
        std::vector<std::string> out;
        for (auto& r : recs) {
            out.push_back(r.stream + " " + std::to_string(r.begin) + ".." +
                          std::to_string(r.end) + " " +
                          std::to_string(r.payload.size()));
        }
        return out;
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
    // Appends until the stream's tail is past segment `id`'s start.
    std::vector<LSN> fillPastSegment(Stream& s, uint64_t id) {
        const std::string big(50000, 'f');
        std::vector<LSN> ends;
        while (s.Tail() < geometry().SegmentStart(id) + SegmentHeaderSize) {
            ends.push_back(append(s, big, false));
        }
        EXPECT_TRUE(s.WaitDurable(s.Tail()));
        return ends;
    }
};

TEST_F(ReplayTest, ReaderYieldsOnlyItsStreamInOrder) {
    auto log = open();
    auto a = stream(*log, "a");
    auto b = stream(*log, "b");
    std::vector<Rec> wantA, wantB;
    for (int i = 0; i < 20; i++) {
        LSN end = append(*a, "a" + std::to_string(i), false);
        wantA.push_back({end - RecordSize(wantA.empty() ? 2 : 0),
                         end,
                         "a" + std::to_string(i)});
        end = append(*b, std::string(i * 100, 'b'), false);
        wantB.push_back({0, end, std::string(i * 100, 'b')});
    }
    ASSERT_TRUE(a->WaitDurable(a->Tail()));
    ASSERT_TRUE(b->WaitDurable(b->Tail()));

    auto gotA = readAll(*a, log->Start());
    auto gotB = readAll(*b, log->Start());
    EXPECT_EQ(payloads(wantA), payloads(gotA));
    EXPECT_EQ(payloads(wantB), payloads(gotB));
    ASSERT_EQ(wantA.size(), gotA.size());
    for (size_t i = 0; i < gotA.size(); i++) {
        EXPECT_EQ("a", gotA[i].stream);
        EXPECT_EQ(wantA[i].end, gotA[i].end);
        EXPECT_EQ(gotA[i].end - RecordSize(gotA[i].payload.size()),
                  gotA[i].begin);
        if (i > 0) {
            EXPECT_GT(gotA[i].begin, gotA[i - 1].end);
        }
    }
    for (size_t i = 0; i < gotB.size(); i++) {
        EXPECT_EQ(wantB[i].end, gotB[i].end);
    }

    // From the end of a record: everything after it.
    auto later = readAll(*a, gotA[4].end);
    const auto allA = payloads(wantA);
    EXPECT_EQ(std::vector<std::string>(allA.begin() + 5, allA.end()),
              payloads(later));
    EXPECT_TRUE(readAll(*a, a->Tail()).empty());
}

TEST_F(ReplayTest, ReaderReassemblesFragments) {
    auto log = open();
    auto s = stream(*log, "big");
    const std::string big(geometry().MaxFragmentPayload() * 2 + 123, 'x');
    LSN first = append(*s, "first");
    LSN end = append(*s, big);
    LSN last = append(*s, "last");
    EXPECT_EQ(3u + 2u, log->GetStats().NAppends);

    auto got = readAll(*s, log->Start());
    ASSERT_EQ(3u, got.size());
    EXPECT_EQ(big, got[1].payload);
    // Begin is the first fragment's LSN: the chunk base after "first",
    // whose WaitDurable sealed the chunk it was in.
    EXPECT_EQ(geometry().NextChunkBase(first), got[1].begin);
    EXPECT_EQ(end, got[1].end);
    EXPECT_EQ(last, got[2].end);

    // Two threads fragmenting on one stream interleave; both come back
    // whole.
    const std::string other(geometry().MaxFragmentPayload() * 3, 'y');
    std::thread t1([&] {
        for (int i = 0; i < 5; i++) {
            append(*s, big, false);
        }
    });
    std::thread t2([&] {
        for (int i = 0; i < 5; i++) {
            append(*s, other, false);
        }
    });
    t1.join();
    t2.join();
    ASSERT_TRUE(s->WaitDurable(s->Tail()));
    got = readAll(*s, last);
    ASSERT_EQ(10u, got.size());
    int bigs = 0, others = 0;
    for (auto& r : got) {
        bigs += r.payload == big;
        others += r.payload == other;
    }
    EXPECT_EQ(5, bigs);
    EXPECT_EQ(5, others);
}

TEST_F(ReplayTest, ReaderIsBoundedByDurableAtCreationAndIsReadOnly) {
    auto log = open();
    auto s = stream(*log, "s");
    append(*s, "one");
    LSN two = append(*s, "two");
    auto before = log->GetStats();

    std::unique_ptr<LogReader> r;
    ASSERT_TRUE(s->NewReader(log->Start(), r));
    append(*s, "three");
    std::vector<std::string> seen;
    for (; r->Valid(); r->Next()) {
        seen.push_back(r->Payload().ToString());
    }
    EXPECT_TRUE(r->GetStatus());
    EXPECT_EQ((std::vector<std::string>{"one", "two"}), seen);
    EXPECT_EQ((std::vector<std::string>{"three"}), payloads(readAll(*s, two)));

    auto after = log->GetStats();
    EXPECT_EQ(before.NChunkWrites + 1, after.NChunkWrites) << "only 'three'";
    EXPECT_EQ(before.Start, after.Start);
    EXPECT_EQ(before.RecoveredTail, after.RecoveredTail);
    EXPECT_EQ(before.NSegmentsCreated, after.NSegmentsCreated);
}

TEST_F(ReplayTest, ReaderRejectsBadStartPoints) {
    auto log = open();
    auto s = stream(*log, "s");
    LSN end = append(*s, "one");
    Status st;
    readAll(*s, log->Start() - 8, &st);
    EXPECT_EQ(Status::NotFound, st.ErrorCode());
    readAll(*s, end + 8, &st);
    EXPECT_EQ(Status::Invalid, st.ErrorCode()) << "not a record boundary";
    readAll(*s, log->Durable() + BlockSize, &st);
    EXPECT_EQ(Status::Invalid, st.ErrorCode()) << "past durable";

    readLog(*log, log->Start() - 8, &st);
    EXPECT_EQ(Status::NotFound, st.ErrorCode());
    readLog(*log, end + 8, &st);
    EXPECT_EQ(Status::Invalid, st.ErrorCode()) << "not a record boundary";
    readLog(*log, log->Durable() + BlockSize, &st);
    EXPECT_EQ(Status::Invalid, st.ErrorCode()) << "past durable";
}

TEST_F(ReplayTest, LogReaderYieldsEveryStreamInLsnOrder) {
    auto log = open();
    auto a = stream(*log, "a");
    auto b = stream(*log, "b");
    auto c = stream(*log, "c");
    // Every payload starts with its stream's letter, so a record's name can
    // be checked against its bytes.
    const std::string bigA(geometry().MaxFragmentPayload() * 2 + 7, 'A');
    const std::string bigB(geometry().MaxFragmentPayload() * 3, 'B');
    std::thread ta([&] {
        for (int i = 0; i < 10; i++) {
            append(*a, i % 2 ? bigA : "a" + std::to_string(i), false);
        }
    });
    std::thread tb([&] {
        for (int i = 0; i < 10; i++) {
            append(*b, i % 2 ? bigB : "b" + std::to_string(i), false);
        }
    });
    for (int i = 0; i < 30; i++) {
        append(*c, "c" + std::to_string(i), false);
    }
    ta.join();
    tb.join();
    for (Stream* s : {a.get(), b.get(), c.get()}) {
        ASSERT_TRUE(s->WaitDurable(s->Tail()));
    }

    std::vector<Rec> want;
    for (Stream* s : {a.get(), b.get(), c.get()}) {
        auto recs = readAll(*s, log->Start());
        want.insert(want.end(), recs.begin(), recs.end());
    }
    std::sort(want.begin(), want.end(), [](const Rec& x, const Rec& y) {
        return x.end < y.end;
    });
    ASSERT_EQ(50u, want.size());

    auto all = readLog(*log, log->Start());
    EXPECT_EQ(summary(want), summary(all));
    ASSERT_EQ(want.size(), all.size());
    for (size_t i = 0; i < all.size(); i++) {
        EXPECT_TRUE(want[i].payload == all[i].payload) << "record " << i;
        EXPECT_EQ(std::string(1, char(tolower(all[i].payload[0]))),
                  all[i].stream)
                << "record " << i;
        if (i > 0) {
            EXPECT_GT(all[i].end, all[i - 1].end);
        }
    }

    // From the end of a record: every record that begins at or after it. A
    // fragmented record straddling that point is left out, as for a stream.
    const LSN from = all[20].end;
    std::vector<Rec> after;
    for (auto& r : all) {
        if (r.begin >= from) {
            after.push_back(r);
        }
    }
    EXPECT_EQ(summary(after), summary(readLog(*log, from)));
}

TEST_F(ReplayTest, LogReaderReassemblesFragmentsInterleavedAcrossStreams) {
    {
        auto log = open();
        auto a = stream(*log, "a");
        auto b = stream(*log, "b");
    }
    // Plant a chunk where the two streams' fragments alternate and both
    // records carry TxnSeq 0: a b b a.
    LogDirectory::Recovery rec;
    std::unique_ptr<LogDirectory> d;
    ASSERT_TRUE(LogDirectory::Open(config, d, rec));
    const LSN base = d->Start();
    std::string image;
    std::vector<LSN> at;
    auto plant = [&](uint32_t id, const std::string& payload, uint16_t flags) {
        at.push_back(base + image.size());
        image += encodeRecord(
                at.back(), id, 0, payload, rec.manifest.epoch, flags);
    };
    plant(0, "a-first ", FirstFragment);
    plant(1, "b-first ", FirstFragment);
    plant(1, "b-last", LastFragment);
    plant(0, "a-last", LastFragment);
    const LSN end = base + image.size();
    image.resize(BlockSize, '\0');
    ASSERT_TRUE(d->Write(base, image));
    d.reset();

    auto log = open();
    auto all = readLog(*log, log->Start());
    ASSERT_EQ(2u, all.size());
    EXPECT_EQ("b", all[0].stream);
    EXPECT_EQ("b-first b-last", all[0].payload);
    EXPECT_EQ(at[1], all[0].begin);
    EXPECT_EQ(at[3], all[0].end);
    EXPECT_EQ("a", all[1].stream);
    EXPECT_EQ("a-first a-last", all[1].payload);
    EXPECT_EQ(at[0], all[1].begin);
    EXPECT_EQ(end, all[1].end);

    auto a = stream(*log, "a");
    auto b = stream(*log, "b");
    EXPECT_EQ((std::vector<std::string>{"a-first a-last"}),
              payloads(readAll(*a, log->Start())));
    EXPECT_EQ((std::vector<std::string>{"b-first b-last"}),
              payloads(readAll(*b, log->Start())));
}

TEST_F(ReplayTest, LogReaderSkipsDroppedStreamsAcrossARestart) {
    {
        auto log = open();
        auto a = stream(*log, "a");
        auto b = stream(*log, "b");
        append(*a, "a0", false);
        append(*b, "b0", false);
        append(*a, "a1", false);
        append(*b, "b1");
    }
    auto log = open();
    EXPECT_EQ((std::vector<std::string>{"a0", "b0", "a1", "b1"}),
              payloads(readLog(*log, log->Start())));

    ASSERT_TRUE(log->DropStream("b"));
    auto all = readLog(*log, log->Start());
    EXPECT_EQ((std::vector<std::string>{"a0", "a1"}), payloads(all));
    for (auto& r : all) {
        EXPECT_EQ("a", r.stream);
    }

    // The name's next owner has a fresh id: the old records stay hidden.
    auto b = stream(*log, "b");
    append(*b, "b again");
    all = readLog(*log, log->Start());
    EXPECT_EQ((std::vector<std::string>{"a0", "a1", "b again"}), payloads(all));
    EXPECT_EQ("b", all[2].stream);
    EXPECT_EQ((std::vector<std::string>{"b again"}),
              payloads(readLog(*log, all[1].end)));
}

TEST_F(ReplayTest, LogReaderIsBoundedByDurableAtCreationAndIsReadOnly) {
    auto log = open();
    auto a = stream(*log, "a");
    auto b = stream(*log, "b");
    append(*a, "one");
    LSN two = append(*b, "two");
    auto before = log->GetStats();

    std::unique_ptr<LogReader> r;
    ASSERT_TRUE(log->NewReader(log->Start(), r));
    append(*a, "three");
    append(*b, "four");
    std::vector<std::string> seen;
    for (; r->Valid(); r->Next()) {
        seen.push_back(r->Payload().ToString());
    }
    EXPECT_TRUE(r->GetStatus());
    EXPECT_EQ((std::vector<std::string>{"one", "two"}), seen);
    EXPECT_EQ((std::vector<std::string>{"three", "four"}),
              payloads(readLog(*log, two)));

    auto after = log->GetStats();
    EXPECT_EQ(before.NChunkWrites + 2, after.NChunkWrites) << "only appends";
    EXPECT_EQ(before.Start, after.Start);
    EXPECT_EQ(before.NSegmentsCreated, after.NSegmentsCreated);
}

TEST_F(ReplayTest, IdsAreStableWhenStreamsReopenInAnotherOrder) {
    {
        auto log = open();
        auto a = stream(*log, "a");
        auto b = stream(*log, "b");
        append(*a, "from a");
        append(*b, "from b");
    }
    auto log = open();
    auto b = stream(*log, "b");
    auto a = stream(*log, "a");
    EXPECT_EQ((std::vector<std::string>{"from b"}),
              payloads(readAll(*b, log->Start())));
    EXPECT_EQ((std::vector<std::string>{"from a"}),
              payloads(readAll(*a, log->Start())));
    append(*a, "a again");
    EXPECT_EQ((std::vector<std::string>{"from a", "a again"}),
              payloads(readAll(*a, log->Start())));
}

TEST_F(ReplayTest, TrimReclaimsBelowEveryStreamsKeepFrom) {
    auto log = open();
    auto a = stream(*log, "a");
    auto b = stream(*log, "b");
    append(*b, "b pins segment 0");
    const auto ends = fillPastSegment(*a, 3);
    const LSN durable = log->Durable();
    EXPECT_EQ(durable - SegmentHeaderSize, a->RetainedBytes());

    LSN mid = 0;
    for (LSN e : ends) {
        if (geometry().SegmentOf(e) == 1) {
            mid = e;
            break;
        }
    }
    ASSERT_NE(0u, mid);
    a->Trim(mid);
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(SegmentHeaderSize, log->Start()) << "b still pins";
    EXPECT_EQ(durable - mid, a->RetainedBytes());

    // Lowering keepFrom is ignored.
    a->Trim(mid - 8);
    EXPECT_EQ(durable - mid, a->RetainedBytes());

    b->Trim(durable);
    ASSERT_TRUE(waitFor([&] { return log->Start() > SegmentHeaderSize; }));
    EXPECT_EQ(geometry().SegmentStart(1) + SegmentHeaderSize, log->Start());
    EXPECT_EQ(durable - mid, a->RetainedBytes());
    EXPECT_EQ(0u, b->RetainedBytes());
    EXPECT_EQ(1u, log->GetStats().NSegmentsReclaimed);

    Status st;
    readAll(*b, SegmentHeaderSize, &st);
    EXPECT_EQ(Status::NotFound, st.ErrorCode()) << "reclaimed";

    a->Trim(a->Tail());
    ASSERT_TRUE(waitFor([&] {
        return geometry().SegmentOf(log->Start()) ==
               geometry().SegmentOf(durable);
    }));
    EXPECT_EQ(0u, a->RetainedBytes());
    EXPECT_EQ(3u, log->GetStats().NSegmentsReclaimed);
}

TEST_F(ReplayTest, ClosedStreamStaysPinnedUntilDropped) {
    {
        auto log = open();
        auto a = stream(*log, "a");
        auto b = stream(*log, "b");
        append(*b, "b checkpointed nothing");
        fillPastSegment(*a, 2);
        a->Trim(a->Tail());
    }
    auto log = open();
    EXPECT_EQ(SegmentHeaderSize, log->Start());
    auto a = stream(*log, "a");
    fillPastSegment(*a, 3);
    a->Trim(a->Tail());
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(SegmentHeaderSize, log->Start()) << "closed b pins";

    ASSERT_TRUE(log->DropStream("b"));
    // Reclaim runs segment by segment; a reader opened midway sees NotFound.
    ASSERT_TRUE(waitFor([&] {
        return geometry().SegmentOf(log->Start()) ==
               geometry().SegmentOf(log->Durable() - 1);
    }));

    // The name is free; its new owner has a fresh id and sees nothing old.
    auto b = stream(*log, "b");
    EXPECT_TRUE(readAll(*b, log->Start()).empty());
    EXPECT_EQ(0u, b->Tail());
}

TEST_F(ReplayTest, NewStreamDoesNotPinOldSegments) {
    auto log = open();
    auto a = stream(*log, "a");
    fillPastSegment(*a, 2);
    auto late = stream(*log, "late");
    EXPECT_EQ(0u, late->RetainedBytes()) << "pins from the current durable";
    a->Trim(a->Tail());
    ASSERT_TRUE(waitFor([&] {
        return geometry().SegmentOf(log->Start()) ==
               geometry().SegmentOf(log->Durable());
    }));
    append(*late, "late record");
    EXPECT_EQ((std::vector<std::string>{"late record"}),
              payloads(readAll(*late, log->Start())));
}

TEST_F(ReplayTest, EverythingAcknowledgedSurvivesARestart) {
    std::map<std::string, std::vector<std::string>> want;
    {
        auto log = open();
        std::vector<std::unique_ptr<Stream>> streams;
        for (int i = 0; i < 5; i++) {
            streams.push_back(stream(*log, "s" + std::to_string(i)));
        }
        for (int i = 0; i < 100; i++) {
            auto& s = *streams[i % 5];
            std::string p =
                    "s" + std::to_string(i % 5) + "-" + std::to_string(i);
            append(s, p, i % 7 == 0);
            want["s" + std::to_string(i % 5)].push_back(p);
        }
    }
    auto log = open();
    for (auto& [name, recs] : want) {
        auto s = stream(*log, name);
        EXPECT_EQ(recs, payloads(readAll(*s, log->Start()))) << name;
    }
}

TEST_F(ReplayTest, AFragmentSetWithoutItsLastPieceIsDropped) {
    {
        auto log = open();
        auto s = stream(*log, "s");
    }
    // Plant a lone first fragment for stream 0 where the next chunk goes.
    LogDirectory::Recovery rec;
    std::unique_ptr<LogDirectory> d;
    ASSERT_TRUE(LogDirectory::Open(config, d, rec));
    std::string image = encodeRecord(d->Start(),
                                     0,
                                     0,
                                     "never finished",
                                     rec.manifest.epoch,
                                     FirstFragment);
    image.resize(BlockSize, '\0');
    ASSERT_TRUE(d->Write(d->Start(), image));
    d.reset();

    auto log = open();
    auto s = stream(*log, "s");
    EXPECT_GT(log->GetStats().RecoveredTail, SegmentHeaderSize);
    EXPECT_TRUE(readAll(*s, log->Start()).empty());
    append(*s, "complete");
    EXPECT_EQ((std::vector<std::string>{"complete"}),
              payloads(readAll(*s, log->Start())));
}

TEST_F(ReplayTest, ResumeFromRestartsAReaderWithoutLosingARecord) {
    {
        auto log = open();
        auto a = stream(*log, "a");
        auto b = stream(*log, "b");
    }
    // Plant a chunk where every record but the last completes while
    // another one is open: a1 b1 b2 a2 a1 b2 a2, yielded as b1 a1 b2 a2.
    LogDirectory::Recovery rec;
    std::unique_ptr<LogDirectory> d;
    ASSERT_TRUE(LogDirectory::Open(config, d, rec));
    const LSN base = d->Start();
    std::string image;
    std::vector<LSN> at;
    auto plant = [&](uint32_t id,
                     uint32_t seq,
                     const std::string& payload,
                     uint16_t flags) {
        at.push_back(base + image.size());
        image += encodeRecord(
                at.back(), id, seq, payload, rec.manifest.epoch, flags);
    };
    plant(0, 0, "a1-first ", FirstFragment);
    plant(1, 0, "b1", FirstFragment | LastFragment);
    plant(1, 1, "b2-first ", FirstFragment);
    plant(0, 1, "a2-first ", FirstFragment);
    plant(0, 0, "a1-last", LastFragment);
    plant(1, 1, "b2-last", LastFragment);
    plant(0, 1, "a2-last", LastFragment);
    image.resize(BlockSize, '\0');
    ASSERT_TRUE(d->Write(base, image));
    d.reset();

    // Nothing seals the active chunk, so a three-fragment record stays
    // half durable: its first two chunks published, the last not.
    config.MinFlushInterval = 30s;
    auto log = open();
    auto a = stream(*log, "a");
    auto b = stream(*log, "b");
    const std::string big(geometry().MaxFragmentPayload() * 2, 'A');
    const LSN bigBegin = log->Durable();
    const LSN bigEnd = append(*a, big, false);
    ASSERT_TRUE(waitFor([&] {
        return log->Durable() > bigBegin && log->Durable() < bigEnd;
    }));
    std::unique_ptr<LogReader> straddling, straddlingA;
    ASSERT_TRUE(log->NewReader(log->Start(), straddling));
    ASSERT_TRUE(a->NewReader(log->Start(), straddlingA));
    append(*b, "b3");

    // Every stop a tailing consumer could make: after each record, and at
    // the end of the read.
    struct Checkpoint {
        LSN resume;
        LSN lastEnd;
        std::vector<Rec> consumed;
    };
    auto checkpoints = [&](LogReader& r) {
        std::vector<Checkpoint> out;
        std::vector<Rec> consumed;
        LSN lastEnd = 0;
        for (; r.Valid(); r.Next()) {
            consumed.push_back({r.Begin(),
                                r.End(),
                                r.Payload().ToString(),
                                std::string(r.StreamName())});
            lastEnd = r.End();
            out.push_back({r.ResumeFrom(), lastEnd, consumed});
        }
        EXPECT_TRUE(r.GetStatus()) << r.GetStatus().String();
        out.push_back({r.ResumeFrom(), lastEnd, consumed});
        return out;
    };
    const auto cpLog = checkpoints(*straddling);
    const auto cpA = checkpoints(*straddlingA);
    ASSERT_EQ(5u, cpLog.size());
    EXPECT_EQ(at[0], cpLog[0].resume) << "a1 open at b1";
    EXPECT_EQ(at[2], cpLog[1].resume) << "b2 and a2 open at a1";
    EXPECT_EQ(at[3], cpLog[2].resume) << "a2 open at b2";
    EXPECT_EQ(cpLog[3].lastEnd, cpLog[3].resume) << "nothing open at a2";
    EXPECT_EQ(bigBegin, cpLog[4].resume) << "the straddler, at the end";
    ASSERT_EQ(3u, cpA.size());
    EXPECT_EQ(at[3], cpA[0].resume);
    EXPECT_EQ(cpA[1].lastEnd, cpA[1].resume);
    EXPECT_EQ(bigBegin, cpA[2].resume);

    const auto all = readLog(*log, log->Start());
    const auto allA = readAll(*a, log->Start());
    ASSERT_EQ(6u, all.size());
    EXPECT_EQ(bigEnd, all[4].end);
    EXPECT_EQ(all.size() - 2, readLog(*log, cpLog[0].lastEnd).size())
            << "restarting at b1's End loses a1";

    // Resuming from any checkpoint with the skip rule yields the rest of
    // the log exactly once.
    auto resume = [&](const std::vector<Checkpoint>& cps,
                      const std::vector<Rec>& want,
                      auto read) {
        for (const auto& cp : cps) {
            std::vector<Rec> got = cp.consumed;
            for (const Rec& r : read(cp.resume)) {
                if (r.end > cp.lastEnd) {
                    got.push_back(r);
                }
            }
            EXPECT_EQ(summary(want), summary(got))
                    << "resumed from " << cp.resume << " after " << cp.lastEnd;
        }
    };
    resume(cpLog, all, [&](LSN from) { return readLog(*log, from); });
    resume(cpA, allA, [&](LSN from) { return readAll(*a, from); });
}
