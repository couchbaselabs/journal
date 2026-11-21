// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// journal_bench: N writer threads over M streams, each appending a
// payload and waiting for durability, as a WAL does per commit.
// Reports throughput, syncs per second and commit latency
// percentiles, plus the flush-path breakdown from GetStats.
#include "journal/journal.h"
#include "journal/thread_name.h"

#include <sys/resource.h>

#include <algorithm>
#include <atomic>
#include <mutex>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

using namespace journal;
using namespace journal;
using Clock = std::chrono::steady_clock;

namespace {

struct Args {
    std::string path = "/tmp/journal_bench";
    int threads = 32;
    int streams = 32;
    int size = 16 * 1024;
    int seconds = 10;
    int warmupSeconds = 15;
    bool syncOnCommit = true;
    int batch = 1; // appends per commit
    // Commits each writer keeps in flight, acknowledged by NotifyDurable
    // callbacks instead of WaitDurable. 0 waits for each commit.
    int asyncCommit = 0;
    // With --async-commit: register with Journal::NotifyDurable after the
    // commit instead of passing the callback to its last Append.
    bool notify = false;
    // The journal's own defaults, so a run without flags measures them.
    uint64_t segmentMB = Config{}.SegmentSize >> 20;
    uint32_t chunkKB = Config{}.ChunkSize >> 10;
    uint32_t numChunks = Config{}.NumChunks;
    uint32_t flushers = Config{}.NumFlushers;
    uint64_t flushUs = uint64_t(Config{}.MinFlushInterval.count());
    uint32_t minFlushKB = Config{}.MinFlushBytes >> 10;
#if defined(__linux__)
    bool directIO = true;
#else
    bool directIO = false;
#endif
    bool fdatasync = false;
    bool prewrite = true;
    bool keep = false;
    // The log trims to its tail minus this window every 50 ms, so reclaimed
    // segments are recycled. 0 disables trimming.
    uint64_t trimLagMB = 0;
};

struct Percentiles {
    double p50, p90, p99, p999, max, mean;
};

Percentiles pct(std::vector<uint32_t>& v) {
    Percentiles p{};
    if (v.empty()) {
        return p;
    }
    std::sort(v.begin(), v.end());
    auto at = [&](double f) { return double(v[size_t(f * (v.size() - 1))]); };
    p.p50 = at(0.50);
    p.p90 = at(0.90);
    p.p99 = at(0.99);
    p.p999 = at(0.999);
    p.max = double(v.back());
    double s = 0;
    for (auto x : v) {
        s += x;
    }
    p.mean = s / double(v.size());
    return p;
}

// User plus system CPU time of the whole process in microseconds, so the
// flushers, the maintenance thread and the trimmer count too.
uint64_t cpuUs() {
    rusage ru{};
    getrusage(RUSAGE_SELF, &ru);
    auto us = [](const timeval& tv) {
        return uint64_t(tv.tv_sec) * 1000000 + uint64_t(tv.tv_usec);
    };
    return us(ru.ru_utime) + us(ru.ru_stime);
}

void usage() {
    fprintf(stderr,
            "journal_bench [--path P] [--threads N] [--streams M] "
            "[--size BYTES] [--batch N] [--async-commit N] [--notify] [--seconds S] [--warmup-s S] [--no-sync-on-commit] "
            "[--segment-mb N] [--chunk-kb N] [--nchunks N] [--flushers N] "
            "[--flush-us N] [--min-flush-kb N] [--no-dio] [--fdatasync] "
            "[--no-prewrite] [--keep] [--trim-lag-mb N]\n");
}

} // namespace

int main(int argc, char** argv) {
    Args a;
    for (int i = 1; i < argc; i++) {
        std::string k = argv[i];
        auto next = [&]() -> std::string {
            return (i + 1 < argc) ? argv[++i] : "";
        };
        if (k == "--path") {
            a.path = next();
        } else if (k == "--threads") {
            a.threads = atoi(next().c_str());
        } else if (k == "--streams") {
            a.streams = atoi(next().c_str());
        } else if (k == "--size") {
            a.size = atoi(next().c_str());
        } else if (k == "--seconds") {
            a.seconds = atoi(next().c_str());
        } else if (k == "--warmup-s") {
            a.warmupSeconds = atoi(next().c_str());
        } else if (k == "--no-sync-on-commit") {
            a.syncOnCommit = false;
        } else if (k == "--notify") {
            a.notify = true;
        } else if (k == "--async-commit") {
            a.asyncCommit = std::max(0, atoi(next().c_str()));
        } else if (k == "--batch") {
            a.batch = std::max(1, atoi(next().c_str()));
        } else if (k == "--segment-mb") {
            a.segmentMB = strtoull(next().c_str(), nullptr, 10);
        } else if (k == "--chunk-kb") {
            a.chunkKB = uint32_t(atoi(next().c_str()));
        } else if (k == "--nchunks") {
            a.numChunks = uint32_t(atoi(next().c_str()));
        } else if (k == "--flushers") {
            a.flushers = uint32_t(atoi(next().c_str()));
        } else if (k == "--flush-us") {
            a.flushUs = strtoull(next().c_str(), nullptr, 10);
        } else if (k == "--min-flush-kb") {
            a.minFlushKB = uint32_t(atoi(next().c_str()));
        } else if (k == "--no-dio") {
            a.directIO = false;
        } else if (k == "--fdatasync") {
            a.fdatasync = true;
        } else if (k == "--no-prewrite") {
            a.prewrite = false;
        } else if (k == "--keep") {
            a.keep = true;
        } else if (k == "--trim-lag-mb") {
            a.trimLagMB = strtoull(next().c_str(), nullptr, 10);
        } else {
            usage();
            return 2;
        }
    }

    std::error_code ec;
    if (!a.keep) {
        std::filesystem::remove_all(a.path, ec);
    }

    Config cfg;
    cfg.Path = a.path;
    cfg.SegmentSize = a.segmentMB << 20;
    cfg.ChunkSize = a.chunkKB << 10;
    cfg.NumChunks = a.numChunks;
    cfg.NumFlushers = a.flushers;
    cfg.UseDirectIO = a.directIO;
    cfg.Durability = a.fdatasync ? Durability::FDataSync : Durability::DSync;
    cfg.MinFlushInterval = std::chrono::microseconds(a.flushUs);
    cfg.MinFlushBytes = a.minFlushKB << 10;
    cfg.PrewriteSegments = a.prewrite;

    std::shared_ptr<Journal> log;
    Status s = Journal::Open(cfg, log);
    if (!s) {
        fprintf(stderr, "open: %s\n", s.String().c_str());
        return 2;
    }
    std::vector<std::unique_ptr<Stream>> streams;
    for (int i = 0; i < a.streams; i++) {
        std::unique_ptr<Stream> st;
        s = log->OpenStream(i, st);
        if (!s) {
            fprintf(stderr, "open stream: %s\n", s.String().c_str());
            return 2;
        }
        streams.push_back(std::move(st));
    }

    std::atomic<bool> go{false}, stop{false}, recording{false};
    // One cache line pair per writer: packed counters would bounce between
    // writers on every append and throttle the journal being measured.
    struct alignas(128) WriterStats {
        std::vector<uint32_t> lat;
        uint64_t ops = 0;
        // --async-commit: callbacks record from flusher threads under mu.
        std::mutex mu;
        std::atomic<int> inflight{0};
        // The writer sleeps once it has asyncCommit in flight, until half
        // have landed; only then do callbacks wake it, not on every commit.
        std::atomic<bool> waiting{false};
    };
    std::vector<WriterStats> stats(a.threads);
    std::atomic<int> errors{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < a.threads; t++) {
        threads.emplace_back([&, t] {
            detail::SetThreadName("jb:writer:" + std::to_string(t));
            Stream& st = *streams[t % a.streams];
            std::string payload(a.size, char('a' + t % 26));
            stats[t].lat.reserve(1 << 20);
            while (!go.load(std::memory_order_acquire)) {
            }
            WriterStats& ws = stats[t];
            while (a.asyncCommit && !stop.load(std::memory_order_relaxed)) {
                if (ws.inflight.load() >= a.asyncCommit) {
                    ws.waiting.store(true);
                    for (int n = ws.inflight.load(); n > a.asyncCommit / 2;
                         n = ws.inflight.load()) {
                        ws.inflight.wait(n);
                    }
                    ws.waiting.store(false, std::memory_order_relaxed);
                }
                auto t0 = Clock::now();
                auto onDurable = [&ws, &a, &recording, &errors, t0](Status st) {
                    if (!st) {
                        errors++;
                    } else if (recording.load(std::memory_order_relaxed)) {
                        auto us = std::chrono::duration_cast<
                                          std::chrono::microseconds>(
                                          Clock::now() - t0)
                                          .count();
                        std::lock_guard<std::mutex> lk(ws.mu);
                        ws.lat.push_back(uint32_t(us));
                        ws.ops += a.batch;
                    }
                    if (ws.inflight.fetch_sub(1) - 1 <= a.asyncCommit / 2 &&
                        ws.waiting.load()) {
                        ws.inflight.notify_one();
                    }
                };
                ws.inflight.fetch_add(1);
                LSN end = 0;
                Status r;
                for (int i = 0; i < a.batch && r; i++) {
                    if (i + 1 < a.batch || a.notify) {
                        r = st.Append(payload, end);
                    } else {
                        r = st.Append(payload, end, onDurable);
                    }
                }
                if (!r) {
                    errors++;
                    fprintf(stderr, "append: %s\n", r.String().c_str());
                    return;
                }
                if (a.notify) {
                    log->NotifyDurable(end, onDurable);
                }
            }
            while (!stop.load(std::memory_order_relaxed)) {
                auto t0 = Clock::now();
                LSN end = 0;
                Status r;
                for (int i = 0; i < a.batch && r; i++) {
                    r = st.Append(payload, end);
                }
                if (r && a.syncOnCommit) {
                    r = st.WaitDurable(end);
                }
                auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                                  Clock::now() - t0)
                                  .count();
                if (!r) {
                    errors++;
                    fprintf(stderr, "append: %s\n", r.String().c_str());
                    return;
                }
                if (recording.load(std::memory_order_relaxed)) {
                    stats[t].lat.push_back(uint32_t(us));
                    stats[t].ops += a.batch;
                }
            }
            if (!a.syncOnCommit || a.asyncCommit) {
                (void)st.WaitDurable(st.Tail());
            }
            ws.waiting.store(true);
            for (int n = ws.inflight.load(); n > 0; n = ws.inflight.load()) {
                ws.inflight.wait(n);
            }
        });
    }

    std::thread trimmer;
    if (a.trimLagMB) {
        trimmer = std::thread([&] {
            detail::SetThreadName("jb:trimmer");
            const LSN lag = a.trimLagMB << 20;
            while (!stop.load(std::memory_order_relaxed)) {
                LSN tail = 0;
                for (auto& st : streams) {
                    tail = std::max(tail, st->Tail());
                }
                if (tail > lag) {
                    (void)log->Trim(tail - lag);
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
            }
        });
    }

    go.store(true);
    std::this_thread::sleep_for(std::chrono::seconds(a.warmupSeconds));
    auto before = log->GetStats();
    const uint64_t cpuBefore = cpuUs();
    auto start = Clock::now();
    recording.store(true);
    std::this_thread::sleep_for(std::chrono::seconds(a.seconds));
    recording.store(false);
    double secs = std::chrono::duration<double>(Clock::now() - start).count();
    const uint64_t cpu = cpuUs() - cpuBefore;
    auto after = log->GetStats();
    stop.store(true);
    for (auto& t : threads) {
        t.join();
    }
    if (trimmer.joinable()) {
        trimmer.join();
    }

    uint64_t totOps = 0;
    std::vector<uint32_t> all;
    for (int t = 0; t < a.threads; t++) {
        totOps += stats[t].ops;
        all.insert(all.end(), stats[t].lat.begin(), stats[t].lat.end());
    }
    auto p = pct(all);
    const uint64_t syncs = after.NSyncs - before.NSyncs;
    const uint64_t chunks = after.NChunkWrites - before.NChunkWrites;
    const uint64_t bytes = after.NWriteBytes - before.NWriteBytes;

    printf("threads=%d streams=%d size=%d batch=%d async_commit=%d%s sync_on_commit=%d chunk=%uK "
           "nchunks=%u flushers=%u flush=%lluus min_flush=%uK dio=%d mode=%s "
           "errors=%d\n",
           a.threads,
           a.streams,
           a.size,
           a.batch,
           a.asyncCommit,
           a.notify ? " notify" : "",
           int(a.syncOnCommit),
           a.chunkKB,
           a.numChunks,
           a.flushers,
           (unsigned long long)a.flushUs,
           a.minFlushKB,
           int(a.directIO),
           a.fdatasync ? "fdatasync" : "dsync",
           errors.load());
    printf("  appends/s     %10.0f\n", double(totOps) / secs);
    printf("  commits/s     %10.0f\n", double(totOps) / a.batch / secs);
    printf("  payload MB/s  %10.1f\n", double(totOps) * a.size / secs / 1e6);
    printf("  WAL MB/s      %10.1f\n", double(bytes) / secs / 1e6);
    printf("  syncs/s       %10.0f   (%.1f appends per sync)\n",
           double(syncs) / secs,
           syncs ? double(totOps) / double(syncs) : 0.0);
    printf("  latency us    mean=%.0f p50=%.0f p90=%.0f p99=%.0f p99.9=%.0f "
           "max=%.0f\n",
           p.mean,
           p.p50,
           p.p90,
           p.p99,
           p.p999,
           p.max);
    printf("  cpu           %10.1f us/append  (%.2f cores)\n",
           totOps ? double(cpu) / double(totOps) : 0.0,
           double(cpu) / 1e6 / secs);
    if (chunks) {
        printf("  flush path    chunks=%llu write avg=%.0fus max=%lluus | "
               "sync avg=%.0fus max=%lluus | sealwait avg=%.0fus max=%lluus "
               "| publishwait avg=%.0fus max=%lluus\n",
               (unsigned long long)chunks,
               double(after.WriteUsTotal - before.WriteUsTotal) / chunks,
               (unsigned long long)after.WriteUsMax,
               double(after.SyncUsTotal - before.SyncUsTotal) / chunks,
               (unsigned long long)after.SyncUsMax,
               double(after.SealWaitUsTotal - before.SealWaitUsTotal) / chunks,
               (unsigned long long)after.SealWaitUsMax,
               double(after.PublishWaitUsTotal - before.PublishWaitUsTotal) /
                       chunks,
               (unsigned long long)after.PublishWaitUsMax);
    }
    printf("  leader flushes=%llu follower waits=%llu forced seals=%llu "
           "backpressure=%llu segments created=%llu recycled=%llu\n",
           (unsigned long long)(after.NLeaderFlushes - before.NLeaderFlushes),
           (unsigned long long)(after.NFollowerWaits - before.NFollowerWaits),
           (unsigned long long)(after.NForcedSeals - before.NForcedSeals),
           (unsigned long long)(after.NBackpressureWaits -
                                before.NBackpressureWaits),
           (unsigned long long)after.NSegmentsCreated,
           (unsigned long long)after.NSegmentsRecycled);

    streams.clear();
    log.reset();
    if (!a.keep) {
        std::filesystem::remove_all(a.path, ec);
    }
    return errors.load() ? 1 : 0;
}
