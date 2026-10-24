// Copyright 2018 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// VENDORED from magma util/file/test_file.cc. See test_file.h. CorruptWrite
// builds its half-filled buffer with std::vector instead of util/buffer.h.

#include "test_file.h"
#include "util/file/directory.h"
#include "util/file/file_impl.h"
#include <vector>

namespace magma {

TestFileSystem::TestFileSystem() {
    MakeFile = TestFileConstructor;
    MakeDirectory = DefaultDirectoryConstructor;
    RemoveAllWithCallback = DefaultFileRemover;
    Rename = DefaultFileRenamer;
}

std::shared_ptr<TestFileCallback> TestFile::ops;

std::unique_ptr<File> TestFileConstructor(const std::string& path) {
    std::unique_ptr<File> file = std::make_unique<TestFile>(path);
    return file;
}

TestFile::TestFile(const std::string& path) {
    basicFile = std::make_unique<BasicFile>(path);
}

Status TestFile::Open(const int openFlags) {
    decltype(ops->Open) open;
    {
        std::lock_guard<std::mutex> lock(ops->callbackMutex);
        open = ops->Open;
    }
    return open(basicFile.get(), openFlags);
}

Status TestFile::Size(size_t* sz) {
    decltype(ops->Size) size;
    {
        std::lock_guard<std::mutex> lock(ops->callbackMutex);
        size = ops->Size;
    }
    return size(basicFile.get(), sz);
}

Status TestFile::Read(int64_t offset, size_t len, char* dst, size_t* n) {
    decltype(ops->Read) read;
    {
        std::lock_guard<std::mutex> lock(ops->callbackMutex);
        read = ops->Read;
    }
    return read(basicFile.get(), offset, len, dst, n);
}

Status TestFile::Write(int64_t offset, const char* src, size_t len) {
    decltype(ops->Write) write;
    {
        std::lock_guard<std::mutex> lock(ops->callbackMutex);
        write = ops->Write;
    }
    return write(basicFile.get(), offset, src, len);
}

Status TestFile::Sync() {
    decltype(ops->Sync) sync;
    {
        std::lock_guard<std::mutex> lock(ops->callbackMutex);
        sync = ops->Sync;
    }
    return sync(basicFile.get());
}

Status TestFile::Close() {
    decltype(ops->Close) close;
    {
        std::lock_guard<std::mutex> lock(ops->callbackMutex);
        close = ops->Close;
    }

    return close(basicFile.get());
}

Status TestFile::Truncate(size_t offset) {
    decltype(ops->Truncate) truncate;
    {
        std::lock_guard<std::mutex> lock(ops->callbackMutex);
        truncate = ops->Truncate;
    }
    return truncate(basicFile.get(), offset);
}

void TestFile::SetCallback(std::shared_ptr<TestFileCallback> operation) {
    // Changing callback is not thread safe.
    // But this doesn't affect our tests because of how ctest runs tests:
    // * while different test suites are run in parallel, they run as different
    // processes.
    // * tests within a test suite are not run in parallel.
    ops = operation;
}

Status TestFile::Preallocate(size_t size, bool keepSize) {
    return basicFile->Preallocate(size, keepSize);
}

std::string TestFile::GetPath() const {
    return basicFile->GetPath();
}

Status ErrInjectionOps::TestOpen(BasicFile* basicFile, const int openFlags) {
    return basicFile->Open(openFlags);
}

Status ErrInjectionOps::FailOpen(BasicFile* basicFile, const int openFlags) {
    return Status(Status::IOError, "This open has failed");
}

Status ErrInjectionOps::FailSync(BasicFile* basicFile) {
    return Status(Status::IOError, "This sync has failed");
}

Status ErrInjectionOps::TestRead(BasicFile* basicFile,
                                 int64_t offset,
                                 size_t len,
                                 char* dst,
                                 size_t* n) {
    return basicFile->Read(offset, len, dst, n);
}

Status ErrInjectionOps::FailRead(BasicFile* basicFile,
                                 int64_t offset,
                                 size_t len,
                                 char* dst,
                                 size_t* n) {
    return Status(Status::IOError, "This read has failed");
}

Status ErrInjectionOps::TestWrite(BasicFile* basicFile,
                                  int64_t offset,
                                  const char* src,
                                  size_t len) {
    return basicFile->Write(offset, src, len);
}

Status ErrInjectionOps::FailWrite(BasicFile* basicFile,
                                  int64_t offset,
                                  const char* src,
                                  size_t len) {
    return Status(Status::IOError, "This write has failed");
}

Status ErrInjectionOps::CorruptWrite(BasicFile* basicFile,
                                     int64_t offset,
                                     const char* src,
                                     size_t len) {
    std::vector<char> buf(len, 0);
    std::copy(src, src + len / 2, buf.begin());
    return basicFile->Write(offset, buf.data(), len);
}

Status ErrInjectionOps::TestSync(BasicFile* basicFile) {
    return basicFile->Sync();
}

Status ErrInjectionOps::TestClose(BasicFile* basicFile) {
    return basicFile->Close();
}

Status ErrInjectionOps::TestSize(BasicFile* basicFile, size_t* size) {
    return basicFile->Size(size);
}

Status ErrInjectionOps::TestTruncate(BasicFile* basicFile, size_t offset) {
    return basicFile->Truncate(offset);
}

} // namespace magma
