// Copyright 2018 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <ctime>
#include <functional>
#include <limits>
#include <memory>
#include <string>

namespace journal {

class Status;

// Removes path, waiting if blocking, and passes the result to callback.
using FileRemover = std::function<Status(const std::string& path,
                                         bool blocking,
                                         std::function<void(Status)> callback)>;

using FileRenamer = std::function<Status(const std::string& oldFilePath,
                                         const std::string& newFilePath)>;

class File {
public:
    enum OpenFlags : int {
        ReadOnly = (1 << 0),
        WriteOnly = (1 << 1),
        ReadWrite = (1 << 2),
        Append = (1 << 3),
        Create = (1 << 4),
        DirectIO = (1 << 5),
        DSyncIO = (1 << 6),
        Exclusive = (1 << 7),
        SyncIO = (1 << 8),
        Trunc = (1 << 9)
    };

    File() = default;

    virtual Status Open(int openFlags = OpenFlags::ReadWrite |
                                        OpenFlags::Create) = 0;

    // Valid on an unopened File.
    virtual Status Size(size_t*) = 0;

    virtual Status Read(int64_t offset,
                        size_t len,
                        char* dst,
                        size_t* n = nullptr) = 0;

    virtual Status Write(int64_t offset, const char* src, size_t len) = 0;

    virtual Status Sync() = 0;

    virtual Status Close() = 0;

    // fallocate() on Linux; returns Invalid elsewhere. keepSize leaves the
    // file size unchanged.
    virtual Status Preallocate(size_t size, bool keepSize = true) = 0;

    virtual Status Truncate(size_t size) = 0;

    virtual std::string GetPath() const = 0;

    virtual ~File() = default;
};

class Directory {
public:
    enum OpenMode {
        // Creates the directory and any missing parents.
        ReadWrite,
        // Fails if the directory does not exist.
        ReadOnly
    };

    Directory() = default;
    virtual ~Directory() = default;

    virtual Status Open(OpenMode mode) = 0;
    virtual Status Sync() = 0;
};

using DirectoryConstructor =
        std::function<std::unique_ptr<Directory>(const std::string& path)>;
using FileConstructor =
        std::function<std::unique_ptr<File>(const std::string& path)>;

struct FileSystem {
    FileConstructor MakeFile{nullptr};
    DirectoryConstructor MakeDirectory{nullptr};

    // Removes a file or directory.
    FileRemover RemoveAllWithCallback{nullptr};

    Status RemoveAll(const std::string& path, bool blocking) const;

    FileRenamer Rename{nullptr};
};

class DefaultFileSystem : public FileSystem {
public:
    DefaultFileSystem();
};

} // namespace journal
