// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "journal/util/file/test_file.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <filesystem>
#include <string>

using namespace journal;

class TestFileTest : public ::testing::Test {
protected:
    void SetUp() override {
        dir = std::filesystem::path(testing::TempDir()) /
              ("test_file_test_" + std::to_string(::getpid()));
        std::filesystem::remove_all(dir);
        std::filesystem::create_directories(dir);
        ops = std::make_shared<TestFileCallback>();
        TestFile::SetCallback(ops);
    }
    void TearDown() override {
        std::filesystem::remove_all(dir);
    }
    std::unique_ptr<File> openFile(const char* name) {
        auto f = fs.MakeFile((dir / name).string());
        EXPECT_TRUE(f->Open(File::ReadWrite | File::Create));
        return f;
    }

    std::filesystem::path dir;
    TestFileSystem fs;
    std::shared_ptr<TestFileCallback> ops;
};

TEST_F(TestFileTest, DefaultsPassThrough) {
    auto f = openFile("plain");
    ASSERT_TRUE(f->Write(0, "abcd", 4));
    ASSERT_TRUE(f->Sync());
    char buf[4];
    ASSERT_TRUE(f->Read(0, 4, buf));
    EXPECT_EQ("abcd", std::string(buf, 4));
    size_t size = 0;
    ASSERT_TRUE(f->Size(&size));
    EXPECT_EQ(4u, size);
    ASSERT_TRUE(f->Truncate(2));
    ASSERT_TRUE(f->Size(&size));
    EXPECT_EQ(2u, size);
}

TEST_F(TestFileTest, FailOpenThenReset) {
    ops->Open = ErrInjectionOps::FailOpen;
    auto f = fs.MakeFile((dir / "o").string());
    EXPECT_EQ(Status::IOError,
              f->Open(File::ReadWrite | File::Create).ErrorCode());

    ops->Open = ErrInjectionOps::TestOpen;
    EXPECT_TRUE(f->Open(File::ReadWrite | File::Create));
}

TEST_F(TestFileTest, FailWriteLeavesTheFileUntouched) {
    auto f = openFile("w");
    ops->Write = ErrInjectionOps::FailWrite;
    EXPECT_EQ(Status::IOError, f->Write(0, "abcd", 4).ErrorCode());
    size_t size = 99;
    ASSERT_TRUE(f->Size(&size));
    EXPECT_EQ(0u, size);

    ops->Write = ErrInjectionOps::TestWrite;
    EXPECT_TRUE(f->Write(0, "abcd", 4));
}

TEST_F(TestFileTest, CorruptWriteLandsHalfTheBytes) {
    auto f = openFile("c");
    ops->Write = ErrInjectionOps::CorruptWrite;
    ASSERT_TRUE(f->Write(0, "abcdefgh", 8));
    ops->Write = ErrInjectionOps::TestWrite;

    char buf[8];
    ASSERT_TRUE(f->Read(0, 8, buf));
    EXPECT_EQ(std::string("abcd\0\0\0\0", 8), std::string(buf, 8));
}

TEST_F(TestFileTest, FailSyncAndFailRead) {
    auto f = openFile("s");
    ASSERT_TRUE(f->Write(0, "x", 1));
    ops->Sync = ErrInjectionOps::FailSync;
    EXPECT_EQ(Status::IOError, f->Sync().ErrorCode());
    ops->Sync = ErrInjectionOps::TestSync;
    EXPECT_TRUE(f->Sync());

    char buf[1];
    ops->Read = ErrInjectionOps::FailRead;
    EXPECT_EQ(Status::IOError, f->Read(0, 1, buf).ErrorCode());
    ops->Read = ErrInjectionOps::TestRead;
    EXPECT_TRUE(f->Read(0, 1, buf));
    EXPECT_EQ('x', buf[0]);
}

TEST_F(TestFileTest, CallbackCanInspectThePath) {
    std::string seen;
    ops->Write = [&](BasicFile* bf, int64_t off, const char* src, size_t len) {
        seen = bf->GetPath();
        return ErrInjectionOps::TestWrite(bf, off, src, len);
    };
    auto f = openFile("p");
    ASSERT_TRUE(f->Write(0, "x", 1));
    EXPECT_EQ((dir / "p").string(), seen);
    EXPECT_EQ(seen, f->GetPath());
}
