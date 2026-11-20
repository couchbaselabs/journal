// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "journal/journal.h"
#include "journal/tests/test_util.h"

#include <filesystem>
#include <map>

using namespace magma;
using namespace magma::journal;
using namespace magma::journal::detail::test;

class ReadOnlyTest : public LogTest {
protected:
    std::shared_ptr<Journal> open(bool readOnly) {
        Config c = config;
        c.ReadOnly = readOnly;
        std::shared_ptr<Journal> log;
        Status s = Journal::Open(c, log);
        EXPECT_TRUE(s) << s.String();
        return log;
    }

    // Every file's name, size and bytes.
    std::map<std::string, std::string> snapshot() const {
        std::map<std::string, std::string> out;
        for (const auto& e : std::filesystem::directory_iterator(dir)) {
            const auto size = std::filesystem::file_size(e.path());
            out[e.path().filename().string()] =
                    readFile(e.path().string(), 0, size);
        }
        return out;
    }

    // Writes records into a fresh journal and closes it. Returns each End.
    std::vector<LSN> populate(int n, size_t size = 100) {
        auto log = open(false);
        std::unique_ptr<Stream> s;
        EXPECT_TRUE(log->OpenStream(7, s));
        std::vector<LSN> ends;
        for (int i = 0; i < n; i++) {
            LSN end = 0;
            EXPECT_TRUE(s->Append(std::string(size, 'a' + i % 26), end));
            ends.push_back(end);
        }
        EXPECT_TRUE(s->WaitDurable(ends.back()));
        return ends;
    }

    std::vector<std::pair<LSN, std::string>> readAll(const Journal& log,
                                                     LSN from) {
        std::unique_ptr<Reader> r;
        EXPECT_TRUE(log.NewReader(from, r));
        std::vector<std::pair<LSN, std::string>> out;
        for (; r->Valid(); r->Next()) {
            out.emplace_back(r->End(), r->Payload().ToString());
        }
        EXPECT_TRUE(r->GetStatus()) << r->GetStatus().String();
        return out;
    }
};

TEST_F(ReadOnlyTest, reads_what_the_writer_left_and_writes_nothing) {
    auto ends = populate(20);
    const auto before = snapshot();
    {
        auto log = open(true);
        EXPECT_GE(log->Durable(), ends.back());
        EXPECT_EQ(ends.back(), log->GetStats().RecoveredTail);
        auto recs = readAll(*log, log->Start());
        ASSERT_EQ(20u, recs.size());
        for (size_t i = 0; i < recs.size(); i++) {
            EXPECT_EQ(ends[i], recs[i].first);
            EXPECT_EQ(std::string(100, 'a' + i % 26), recs[i].second);
        }
        EXPECT_EQ(0u, readAll(*log, log->Durable()).size());
        EXPECT_EQ(0u, readAll(*log, ends.back()).size());
    }
    EXPECT_EQ(before, snapshot());
}

TEST_F(ReadOnlyTest, torn_tail_is_found_and_left_alone) {
    auto ends = populate(5);
    const LSN tail = ends.back();
    writeFile(segmentPath(geometry().SegmentOf(tail)),
              geometry().OffsetInSegment(tail),
              std::string(64, '\x5a'));
    const auto before = snapshot();
    {
        auto log = open(true);
        EXPECT_EQ(tail, log->GetStats().RecoveredTail);
        EXPECT_GE(log->Durable(), tail);
        EXPECT_EQ(0u, readAll(*log, log->Durable()).size());
        EXPECT_EQ(5u, readAll(*log, log->Start()).size());
    }
    EXPECT_EQ(before, snapshot());
}

TEST_F(ReadOnlyTest, large_record_is_reassembled) {
    LSN end = 0;
    const std::string big(3 * config.ChunkSize, 'z');
    {
        auto log = open(false);
        std::unique_ptr<Stream> s;
        ASSERT_TRUE(log->OpenStream(1, s));
        ASSERT_TRUE(s->Append(big, end));
        ASSERT_TRUE(s->WaitDurable(end));
    }
    auto log = open(true);
    auto recs = readAll(*log, log->Start());
    ASSERT_EQ(1u, recs.size());
    EXPECT_EQ(big, recs[0].second);
}

TEST_F(ReadOnlyTest, mutations_return_read_only) {
    auto ends = populate(3);
    const auto before = snapshot();
    {
        auto log = open(true);
        std::unique_ptr<Stream> s;
        ASSERT_TRUE(log->OpenStream(7, s));
        LSN end = 0;
        EXPECT_EQ(Status::ReadOnly, s->Append(Slice("x"), end).ErrorCode());
        EXPECT_EQ(Status::ReadOnly,
                  s->AppendWith(
                           1,
                           [](LSN, size_t, char*, size_t) {
                               return Status::OK();
                           },
                           end)
                          .ErrorCode());
        LSN seg = 0;
        EXPECT_EQ(Status::ReadOnly, log->Rotate(seg).ErrorCode());
        EXPECT_EQ(Status::ReadOnly, log->Trim(ends.back()).ErrorCode());
        EXPECT_TRUE(s->WaitDurable(ends.back()));
        EXPECT_EQ(Status::ReadOnly,
                  s->WaitDurable(log->Durable() + 1).ErrorCode());
        Status notified;
        log->NotifyDurable(ends.back(), [&](Status st) { notified = st; });
        EXPECT_TRUE(notified);
    }
    EXPECT_EQ(before, snapshot());
}

TEST_F(ReadOnlyTest, missing_directory_is_not_created) {
    Config c = config;
    c.ReadOnly = true;
    std::shared_ptr<Journal> log;
    EXPECT_FALSE(Journal::Open(c, log));
    EXPECT_FALSE(exists(dir));
}

TEST_F(ReadOnlyTest, empty_directory_is_an_empty_log) {
    std::filesystem::create_directories(dir);
    auto log = open(true);
    EXPECT_EQ(log->Start(), log->Durable());
    EXPECT_EQ(0u, readAll(*log, log->Start()).size());
    EXPECT_TRUE(listDir().empty());
}

TEST_F(ReadOnlyTest, leftover_and_recycled_files_are_untouched) {
    populate(3);
    writeFile(dir + "/prepare-9.wal", 0, "partial");
    writeFile(dir + "/recycle-3.wal", 0, "spare");
    const auto before = snapshot();
    {
        auto log = open(true);
        EXPECT_EQ(3u, readAll(*log, log->Start()).size());
    }
    EXPECT_EQ(before, snapshot());
}

TEST_F(ReadOnlyTest, read_write_open_after_read_only_continues_the_log) {
    auto ends = populate(4);
    {
        auto log = open(true);
        EXPECT_EQ(4u, readAll(*log, log->Start()).size());
    }
    auto log = open(false);
    std::unique_ptr<Stream> s;
    ASSERT_TRUE(log->OpenStream(7, s));
    LSN end = 0;
    ASSERT_TRUE(s->Append(Slice("more"), end));
    ASSERT_TRUE(s->WaitDurable(end));
    EXPECT_GT(end, ends.back());
    EXPECT_EQ(5u, readAll(*log, log->Start()).size());
}
