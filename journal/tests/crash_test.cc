// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// Crash matrix: a forked child appends on several streams with four
// flushers and _exits at a random moment. The parent reopens the same
// directory and checks that each stream's records come back gap-free and
// intact, including everything the child saw acknowledged. Lives
// accumulate in one directory, so epochs, recycled segments and torn tails
// from earlier iterations are all in play. A background thread also rotates
// the log at random, and sometimes kills the child right after Rotate
// returns (the marker is most likely not durable) or once the marker's chunk
// is durable.
#include "journal/journal.h"
#include "journal/log_directory.h"
#include "journal/tests/test_util.h"

#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <random>
#include <thread>

using namespace magma;
using namespace magma::journal;
using namespace magma::journal::detail;
using namespace magma::journal::detail::test;
using namespace std::chrono_literals;

namespace {

constexpr int Streams = 4;
constexpr uint64_t NoSeq = ~0ull;

// What the child acknowledged before dying, shared through mmap.
struct Shared {
    std::atomic<uint64_t> acked[Streams];
    // Seq whose End the stream declared it no longer needs. The log trims
    // to the lowest such End over all streams.
    std::atomic<uint64_t> trimmedTo[Streams];
    std::atomic<uint64_t> appended[Streams];
    std::atomic<int> childError;
    // Across all lives: Rotate calls, and the crashes the rotator caused.
    std::atomic<int> rotations;
    std::atomic<int> crashesBeforeMarker;
    std::atomic<int> crashesAfterMarker;
};

// Payload: "<stream>:<seq>:" then a fill derived from both, so a record
// of one stream can never pass as another's, and torn bytes never verify.
std::string payloadFor(int stream, uint64_t seq, size_t size) {
    std::string p = std::to_string(stream) + ":" + std::to_string(seq) + ":";
    char fill = char('a' + (stream * 7 + seq) % 26);
    p.resize(std::max(p.size(), size), fill);
    return p;
}

bool parsePayload(Slice payload, int& stream, uint64_t& seq) {
    std::string_view v(payload.Data(), payload.Len());
    size_t c1 = v.find(':');
    if (c1 == std::string_view::npos) {
        return false;
    }
    size_t c2 = v.find(':', c1 + 1);
    if (c2 == std::string_view::npos) {
        return false;
    }
    stream = std::atoi(std::string(v.substr(0, c1)).c_str());
    seq = std::strtoull(
            std::string(v.substr(c1 + 1, c2 - c1 - 1)).c_str(), nullptr, 10);
    return payloadFor(stream, seq, v.size()) == v;
}

struct Seen {
    uint64_t seq;
    LSN begin;
    LSN end;
    size_t size;
};

// For a failure report: the logical records around the gap and every
// physical record the scanner finds in that LSN range. Opens the directory
// itself, so the log must be closed.
std::string describeGap(const Config& config,
                        const std::vector<Seen>& seen,
                        size_t k) {
    std::string out;
    for (size_t j = (k > 3 ? k - 3 : 0); j < std::min(seen.size(), k + 3);
         j++) {
        out += "  logical seq=" + std::to_string(seen[j].seq) +
               " begin=" + std::to_string(seen[j].begin) +
               " end=" + std::to_string(seen[j].end) +
               " size=" + std::to_string(seen[j].size) + "\n";
    }
    std::unique_ptr<LogDirectory> d;
    LogDirectory::Recovery rec;
    Status s = LogDirectory::Open(config, d, rec);
    if (!s) {
        return out + "  (directory open failed: " + s.String() + ")\n";
    }
    out += "  recovered tail=" + std::to_string(rec.tail) +
           " stop=" + std::to_string(int(rec.stop)) +
           " epoch=" + std::to_string(rec.epoch) +
           " start=" + std::to_string(d->Start()) + "\n";
    const LSN from = seen[k - 1].begin;
    auto scan = d->Scan(from, InvalidLSN);
    for (int n = 0; scan->Valid() && scan->Begin() <= seen[k].end && n < 40;
         scan->Next(), n++) {
        const RecordHeader& h = scan->Header();
        int stream = -1;
        uint64_t seq = 0;
        bool ok = parsePayload(scan->Payload(), stream, seq);
        out += "  physical lsn=" + std::to_string(scan->Begin()) + ".." +
               std::to_string(scan->End()) +
               " stream=" + std::to_string(h.StreamId) +
               " txn=" + std::to_string(h.TxnSeq) +
               " flags=" + std::to_string(h.Flags) +
               " epoch=" + std::to_string(h.Epoch) +
               " len=" + std::to_string(h.Len) +
               (ok ? " seq=" + std::to_string(seq) : " (fragment)") + "\n";
    }
    out += "  scan status=" + scan->GetStatus().String() +
           " stop=" + std::to_string(int(scan->Stop())) +
           " tail=" + std::to_string(scan->Tail()) + "\n";
    return out;
}

// Highest seq per stream already in the log, NoSeq where a stream has
// none. Runs before any writer, so no trim can reclaim under the reader.
bool lastSeqs(Journal& log, uint64_t (&last)[Streams]) {
    for (auto& l : last) {
        l = NoSeq;
    }
    std::unique_ptr<Reader> r;
    if (!log.NewReader(log.Start(), r)) {
        return false;
    }
    for (; r->Valid(); r->Next()) {
        int stream = 0;
        uint64_t seq = 0;
        if (parsePayload(r->Payload(), stream, seq) && stream >= 0 &&
            stream < Streams) {
            last[stream] = seq;
        }
    }
    return bool(r->GetStatus());
}

void childMain(const Config& config, Shared& shared, unsigned seed) {
    std::shared_ptr<Journal> log;
    if (!Journal::Open(config, log)) {
        shared.childError = 1;
        _exit(0);
    }
    uint64_t last[Streams];
    if (!lastSeqs(*log, last)) {
        shared.childError = 5;
        _exit(0);
    }
    // End of the last record each stream declared it no longer needs; 0
    // until it does, which holds the log back for everyone.
    std::atomic<LSN> keepFrom[Streams] = {};
    std::vector<std::thread> writers;
    for (int i = 0; i < Streams; i++) {
        writers.emplace_back([&, i] {
            std::mt19937 rng(seed * 31 + i);
            std::unique_ptr<Stream> s;
            if (!log->OpenStream(i, s)) {
                shared.childError = 2;
                return;
            }
            // A stream whose records were all trimmed away continues past
            // its trim point, so seqs stay unique across lives.
            const uint64_t trimmed = shared.trimmedTo[i].load();
            uint64_t seq = last[i] != NoSeq   ? last[i] + 1
                           : trimmed != NoSeq ? trimmed + 1
                                              : 0;
            for (;;) {
                size_t size = rng() % 100 == 0 ? 70000 + rng() % 60000
                                               : 16 + rng() % 3000;
                LSN end = 0;
                // Recorded first: the crash can land between the call and
                // the store, and a record may be on disk by then.
                shared.appended[i] = seq;
                if (!s->Append(payloadFor(i, seq, size), end)) {
                    shared.childError = 3;
                    return;
                }
                if (rng() % 4 != 0) {
                    if (!s->WaitDurable(end)) {
                        shared.childError = 4;
                        return;
                    }
                    shared.acked[i] = seq;
                    if (rng() % 50 == 0) {
                        shared.trimmedTo[i] = seq;
                        keepFrom[i] = end;
                        LSN low = keepFrom[0];
                        for (auto& k : keepFrom) {
                            low = std::min(low, k.load());
                        }
                        (void)log->Trim(low);
                    }
                }
                seq++;
            }
        });
    }
    std::thread rotator([&] {
        std::mt19937 rng(seed * 17 + 5);
        for (;;) {
            std::this_thread::sleep_for(
                    std::chrono::microseconds(500 + rng() % 4000));
            LSN start = 0;
            if (!log->Rotate(start)) {
                shared.childError = 6;
                _exit(0);
            }
            shared.rotations++;
            switch (rng() % 12) {
            case 0:
                shared.crashesBeforeMarker++;
                _exit(0);
            case 1:
                // The marker's chunk has published once Durable() has
                // moved into the new segment.
                for (int i = 0; i < 1000 && log->Durable() < start; i++) {
                    std::this_thread::sleep_for(50us);
                }
                shared.crashesAfterMarker++;
                _exit(0);
            }
        }
    });
    std::mt19937 rng(seed);
    std::this_thread::sleep_for(std::chrono::milliseconds(5 + rng() % 60));
    _exit(0);
}

} // namespace

class CrashTest : public LogTest {
protected:
    void SetUp() override {
        LogTest::SetUp();
        config.FS = DefaultFileSystem();
        config.NumChunks = 8;
        config.NumFlushers = 4;
        config.MinFlushInterval = 100us;
        config.MinFlushBytes = 16 * 1024;
    }
};

TEST_F(CrashTest, EveryAcknowledgedRecordSurvivesARandomCrash) {
    int iterations = 20;
    if (const char* env = getenv("JOURNAL_CRASH_ITERATIONS")) {
        iterations = std::atoi(env);
    }
    auto* shared = static_cast<Shared*>(mmap(nullptr,
                                             sizeof(Shared),
                                             PROT_READ | PROT_WRITE,
                                             MAP_SHARED | MAP_ANONYMOUS,
                                             -1,
                                             0));
    ASSERT_NE(MAP_FAILED, shared);
    new (shared) Shared();
    for (int i = 0; i < Streams; i++) {
        shared->trimmedTo[i] = NoSeq;
    }

    std::map<int, uint64_t> ackedBefore;
    for (int iter = 0; iter < iterations; iter++) {
        for (int i = 0; i < Streams; i++) {
            shared->acked[i] = NoSeq;
            shared->appended[i] = NoSeq;
        }
        shared->childError = 0;
        pid_t pid = fork();
        ASSERT_GE(pid, 0);
        if (pid == 0) {
            childMain(config, *shared, iter + 1);
        }
        int status = 0;
        ASSERT_EQ(pid, waitpid(pid, &status, 0));
        ASSERT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 0) << status;
        ASSERT_EQ(0, shared->childError.load()) << "iteration " << iter;

        std::shared_ptr<Journal> log;
        Status s = Journal::Open(config, log);
        ASSERT_TRUE(s) << s.String() << " iteration " << iter;
        std::vector<Seen> perStream[Streams];
        std::unique_ptr<Reader> r;
        ASSERT_TRUE(log->NewReader(log->Start(), r));
        for (; r->Valid(); r->Next()) {
            int stream = -1;
            uint64_t seq = 0;
            ASSERT_TRUE(parsePayload(r->Payload(), stream, seq))
                    << "iteration " << iter << " at " << r->Begin();
            ASSERT_EQ(uint32_t(stream), r->StreamId());
            ASSERT_LT(r->StreamId(), uint32_t(Streams));
            ASSERT_LT(r->Begin(), r->End());
            perStream[stream].push_back(
                    {seq, r->Begin(), r->End(), r->Payload().Len()});
        }
        ASSERT_TRUE(r->GetStatus()) << r->GetStatus().String();
        for (int i = 0; i < Streams; i++) {
            const std::vector<Seen>& seen = perStream[i];
            for (size_t k = 1; k < seen.size(); k++) {
                ASSERT_GE(seen[k].begin, seen[k - 1].end);
                if (seen[k].seq != seen[k - 1].seq + 1) {
                    r.reset();
                    log.reset();
                    FAIL() << "gap after " << seen[k - 1].seq << " got "
                           << seen[k].seq << " iteration " << iter << " stream "
                           << i << "\n"
                           << describeGap(config, seen, k);
                }
            }
            const uint64_t first = seen.empty() ? NoSeq : seen.front().seq;
            const uint64_t last = seen.empty() ? NoSeq : seen.back().seq;
            const uint64_t trimmed = shared->trimmedTo[i].load();
            if (shared->acked[i].load() != NoSeq) {
                ackedBefore[i] = shared->acked[i].load();
            }
            if (ackedBefore.count(i)) {
                const uint64_t acked = ackedBefore[i];
                if (last == NoSeq) {
                    ASSERT_TRUE(trimmed != NoSeq && acked <= trimmed)
                            << "acknowledged records gone without a trim, "
                            << "iteration " << iter << " stream " << i;
                } else {
                    ASSERT_GE(last, acked)
                            << "iteration " << iter << " stream " << i;
                }
            }
            if (trimmed != NoSeq && last != NoSeq) {
                ASSERT_LE(first, trimmed + 1) << "lost records past a trim";
            }
            // Unacknowledged records may or may not be there, but never
            // more than were appended.
            const uint64_t appended = shared->appended[i].load();
            if (appended != NoSeq && last != NoSeq) {
                ASSERT_LE(last, appended);
            }
        }
    }
    EXPECT_GT(shared->rotations.load(), 0);
    if (iterations >= 20) {
        EXPECT_GT(shared->crashesBeforeMarker.load(), 0);
        EXPECT_GT(shared->crashesAfterMarker.load(), 0);
    }
    munmap(shared, sizeof(Shared));
}
