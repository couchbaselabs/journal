// Copyright 2018 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// VENDORED from magma util/file/test_file.h. Callbacks and injection ops
// exist only for the File methods that file.h keeps. Removed: Destroy, Copy,
// Mmap, Munmap, LastModificationTime, CachedSize, GetBlockSize, Lock,
// TryLock, Unlock, FailMmap, FailTruncate and TestFileSystem::Link.

#pragma once

#include "file_impl.h"
#include "include/libmagma/file.h"
#include "include/libmagma/status.h"
#include <functional>
#include <memory>
#include <mutex>

namespace magma {

class TestFileSystem : public FileSystem {
public:
    TestFileSystem();
};

namespace ErrInjectionOps {
Status TestOpen(BasicFile* basicFile, const int openFlags);
Status TestRead(
        BasicFile* basicFile, int64_t offset, size_t len, char* dst, size_t* n);
Status TestWrite(BasicFile* basicFile,
                 int64_t offset,
                 const char* src,
                 size_t len);
Status TestSync(BasicFile* basicFile);
Status TestClose(BasicFile* basicFile);
Status TestSize(BasicFile* basicFile, size_t* size);
Status TestTruncate(BasicFile* basicFile, size_t offset);
Status FailOpen(BasicFile* basicFile, const int openFlags);
Status FailSync(BasicFile* basicFile);
Status FailWrite(BasicFile* basicFile,
                 int64_t offset,
                 const char* src,
                 size_t len);
Status CorruptWrite(BasicFile* basicFile,
                    int64_t offset,
                    const char* src,
                    size_t len);
Status FailRead(
        BasicFile* basicFile, int64_t offset, size_t len, char* dst, size_t* n);
} // namespace ErrInjectionOps

struct TestFileCallback {
    std::function<Status(BasicFile* basicFile, const int openFlags)> Open{
            ErrInjectionOps::TestOpen};
    std::function<Status(BasicFile* basicFile, size_t*)> Size{
            ErrInjectionOps::TestSize};
    std::function<Status(BasicFile* basicFile,
                         int64_t offset,
                         size_t len,
                         char* dst,
                         size_t* n)>
            Read{ErrInjectionOps::TestRead};
    std::function<Status(
            BasicFile* basicFile, int64_t offset, const char* src, size_t len)>
            Write{ErrInjectionOps::TestWrite};
    std::function<Status(BasicFile* basicFile)> Sync{ErrInjectionOps::TestSync};
    std::function<Status(BasicFile* basicFile)> Close{
            ErrInjectionOps::TestClose};
    std::function<Status(BasicFile* basicFile, size_t offset)> Truncate{
            ErrInjectionOps::TestTruncate};

    void Lock() {
        callbackMutex.lock();
    }

    void UnLock() {
        callbackMutex.unlock();
    }

    std::mutex callbackMutex;
};

class TestFile : public File {
public:
    TestFile(const std::string& path);
    ~TestFile() {
        Close();
    }
    Status Open(const int openFlags = OpenFlags::ReadWrite |
                                      OpenFlags::Create) override;
    Status Size(size_t* sz) override;
    Status Read(int64_t offset,
                size_t len,
                char* dst,
                size_t* n = nullptr) override;
    Status Write(int64_t offset, const char* src, size_t len) override;
    Status Sync() override;
    Status Close() override;
    static void SetCallback(std::shared_ptr<TestFileCallback> ops);
    Status Preallocate(size_t size, bool keepSize = true) override;
    Status Truncate(size_t size) override;
    std::string GetPath() const override;

private:
    static std::shared_ptr<TestFileCallback> ops;
    std::unique_ptr<BasicFile> basicFile;
    MAGMA_DISALLOW_COPY_AND_ASSIGN(TestFile);
};

std::unique_ptr<File> TestFileConstructor(const std::string& path);

} // namespace magma
