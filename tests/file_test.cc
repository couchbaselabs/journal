// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "journal/util/file.h"
#include "journal/util/status.h"
#include "journal/util/file/file_impl.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <cerrno>
#include <filesystem>
#include <string>

using namespace journal;

class FileTest : public ::testing::Test {
protected:
    void SetUp() override {
        dir = std::filesystem::path(testing::TempDir()) /
              ("file_test_" + std::to_string(::getpid()));
        std::filesystem::remove_all(dir);
        std::filesystem::create_directories(dir);
    }
    void TearDown() override {
        std::filesystem::remove_all(dir);
    }
    std::string path(const char* name) const {
        return (dir / name).string();
    }

    std::filesystem::path dir;
    DefaultFileSystem fs;
};

TEST_F(FileTest, WriteThenReadRoundTrips) {
    auto f = fs.MakeFile(path("a"));
    ASSERT_TRUE(f->Open(File::ReadWrite | File::Create));
    const std::string payload = "hello, segment";
    ASSERT_TRUE(f->Write(4096, payload.data(), payload.size()));

    std::string got(payload.size(), '\0');
    ASSERT_TRUE(f->Read(4096, got.size(), got.data()));
    EXPECT_EQ(payload, got);

    size_t size = 0;
    ASSERT_TRUE(f->Size(&size));
    EXPECT_EQ(4096 + payload.size(), size);
    EXPECT_TRUE(f->Sync());
    EXPECT_TRUE(f->Close());
}

TEST_F(FileTest, ShortReadAtEofReportsBytesRead) {
    auto f = fs.MakeFile(path("short"));
    ASSERT_TRUE(f->Open(File::ReadWrite | File::Create));
    ASSERT_TRUE(f->Write(0, "abc", 3));

    char buf[16];
    size_t n = 99;
    ASSERT_TRUE(f->Read(1, sizeof(buf), buf, &n));
    EXPECT_EQ(2u, n);
    EXPECT_EQ("bc", std::string(buf, n));

    n = 99;
    ASSERT_TRUE(f->Read(100, sizeof(buf), buf, &n));
    EXPECT_EQ(0u, n);
}

TEST_F(FileTest, DSyncOpenIsAccepted) {
    auto f = fs.MakeFile(path("dsync"));
    ASSERT_TRUE(f->Open(File::ReadWrite | File::Create | File::DSyncIO));
    EXPECT_TRUE(f->Write(0, "x", 1));
    EXPECT_TRUE(f->Close());
}

TEST_F(FileTest, PreallocateIsOkOrInvalid) {
    auto f = fs.MakeFile(path("prealloc"));
    ASSERT_TRUE(f->Open(File::ReadWrite | File::Create));
    Status s = f->Preallocate(1 << 20);
#if defined(__linux__)
    EXPECT_TRUE(s) << s.String();
#else
    EXPECT_EQ(Status::Invalid, s.ErrorCode()) << s.String();
#endif
    // Either way, writes past the current end still extend the file.
    ASSERT_TRUE(f->Write((1 << 20) - 1, "z", 1));
    size_t size = 0;
    ASSERT_TRUE(f->Size(&size));
    EXPECT_EQ(1u << 20, size);
}

TEST_F(FileTest, TruncateShrinks) {
    auto f = fs.MakeFile(path("trunc"));
    ASSERT_TRUE(f->Open(File::ReadWrite | File::Create));
    ASSERT_TRUE(f->Write(0, "0123456789", 10));
    ASSERT_TRUE(f->Truncate(4));
    size_t size = 0;
    ASSERT_TRUE(f->Size(&size));
    EXPECT_EQ(4u, size);
}

TEST_F(FileTest, OpeningAMissingFileIsNotFound) {
    auto f = fs.MakeFile(path("missing"));
    Status s = f->Open(File::ReadOnly);
    EXPECT_EQ(Status::NotFound, s.ErrorCode()) << s.String();
}

TEST(FileErrorStatusTest, MapsErrnoToStatusCode) {
    struct {
        int err;
        Status::Code code;
    } cases[] = {{ENOENT, Status::NotFound},
                 {ENOSPC, Status::DiskFull},
                 {EACCES, Status::NoAccess},
                 {EPERM, Status::NoAccess},
                 {EMFILE, Status::TransientIO},
                 {EINVAL, Status::Invalid},
                 {EIO, Status::IOError}};
    for (auto& c : cases) {
        errno = c.err;
        Status s = FileErrorStatus("/p", "m");
        EXPECT_EQ(c.code, s.ErrorCode()) << s.String();
    }
}

TEST_F(FileTest, RenameAndRemoveAll) {
    auto f = fs.MakeFile(path("old"));
    ASSERT_TRUE(f->Open(File::ReadWrite | File::Create));
    ASSERT_TRUE(f->Close());
    ASSERT_TRUE(fs.Rename(path("old"), path("new")));
    EXPECT_TRUE(Exists(path("new")));
    EXPECT_EQ(Status::NotFound, Exists(path("old")).ErrorCode());
    ASSERT_TRUE(fs.RemoveAll(path("new"), true));
    EXPECT_EQ(Status::NotFound, Exists(path("new")).ErrorCode());
    EXPECT_EQ(Status::NotFound, fs.RemoveAll(path("new"), true).ErrorCode());
}

TEST_F(FileTest, DirectoryOpenCreatesAndSyncs) {
    auto d = fs.MakeDirectory(path("sub/dir"));
    ASSERT_TRUE(d->Open(Directory::ReadWrite));
    EXPECT_TRUE(std::filesystem::is_directory(path("sub/dir")));
    EXPECT_TRUE(d->Sync());

    auto missing = fs.MakeDirectory(path("nope"));
    EXPECT_FALSE(missing->Open(Directory::ReadOnly));
}
