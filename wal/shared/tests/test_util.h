// Shared fixtures for the wal/shared tests: a private temp directory, a
// small-geometry config over the fault-injecting file system, and raw
// access to the files the log writes.
#pragma once

#include "util/file/test_file.h"
#include "wal/shared/format.h"
#include "wal/shared/shared_log.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <cstring>
#include <filesystem>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace magma::shared_log::test {

class LogTest : public ::testing::Test {
protected:
    void SetUp() override {
        dir = (std::filesystem::path(testing::TempDir()) /
               ("shared_log_test_" + std::to_string(::getpid())))
                      .string();
        std::filesystem::remove_all(dir);
        ops = std::make_shared<TestFileCallback>();
        TestFile::SetCallback(ops);
        config.Path = dir;
        config.FS = TestFileSystem();
        config.SegmentSize = 1u << 20;
        config.ChunkSize = 64 * 1024;
        config.NumChunks = 4;
        config.NumFlushers = 2;
        config.UseDirectIO = false;
        config.Durability = WALDurability::FDataSync;
        config.PrewriteSegments = false;
        config.MaxRecycledSegments = 4;
        config.MinFlushInterval = std::chrono::microseconds(200);
        config.MinFlushBytes = 4096;
    }
    void TearDown() override {
        TestFile::SetCallback(std::make_shared<TestFileCallback>());
        std::filesystem::remove_all(dir);
    }

    Geometry geometry() const {
        return Geometry{config.SegmentSize, config.ChunkSize};
    }
    std::string segmentPath(uint64_t id) const {
        char buf[32];
        snprintf(buf, sizeof(buf), "%016llx.wal", (unsigned long long)id);
        return dir + "/" + buf;
    }
    // The maintenance and flusher threads call through ops concurrently.
    void setWrite(decltype(TestFileCallback::Write) fn) {
        std::lock_guard<std::mutex> lk(ops->callbackMutex);
        ops->Write = std::move(fn);
    }
    template <class Pred>
    bool waitFor(Pred pred,
                 std::chrono::milliseconds limit = std::chrono::seconds(5)) {
        auto deadline = std::chrono::steady_clock::now() + limit;
        while (!pred()) {
            if (std::chrono::steady_clock::now() > deadline) {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return true;
    }
    std::string manifestPath() const {
        return dir + "/MANIFEST";
    }
    bool exists(const std::string& path) const {
        return std::filesystem::exists(path);
    }
    std::vector<std::string> listDir() const {
        std::vector<std::string> names;
        for (const auto& e : std::filesystem::directory_iterator(dir)) {
            names.push_back(e.path().filename().string());
        }
        std::sort(names.begin(), names.end());
        return names;
    }
    std::string readFile(const std::string& path,
                         uint64_t off,
                         size_t n) const {
        std::string out(n, '\0');
        FILE* f = fopen(path.c_str(), "rb");
        EXPECT_NE(nullptr, f) << path;
        if (f) {
            fseeko(f, off, SEEK_SET);
            size_t got = fread(out.data(), 1, n, f);
            out.resize(got);
            fclose(f);
        }
        return out;
    }
    void writeFile(const std::string& path,
                   uint64_t off,
                   const std::string& bytes) const {
        FILE* f = fopen(path.c_str(), "r+b");
        if (!f) {
            f = fopen(path.c_str(), "wb");
        }
        ASSERT_NE(nullptr, f) << path;
        fseeko(f, off, SEEK_SET);
        ASSERT_EQ(bytes.size(), fwrite(bytes.data(), 1, bytes.size(), f));
        fclose(f);
    }
    // One record encoded into a zeroed, block-aligned buffer.
    std::string encodeRecord(LSN lsn,
                             uint32_t stream,
                             uint32_t seq,
                             const std::string& payload,
                             uint32_t epoch,
                             uint16_t flags = FirstFragment |
                                              LastFragment) const {
        std::string out(RecordSize(payload.size()), '\0');
        EncodeRecord(reinterpret_cast<std::byte*>(out.data()),
                     lsn,
                     stream,
                     seq,
                     flags,
                     epoch,
                     payload);
        return out;
    }

    std::string dir;
    SharedLogConfig config;
    std::shared_ptr<TestFileCallback> ops;
};

} // namespace magma::shared_log::test
