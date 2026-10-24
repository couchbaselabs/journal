// Copyright 2018 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// VENDORED from magma include/libmagma/file.h. Removed (unused by the log):
// FileLinker, File::AccessPattern, LastModificationTime, Destroy, Copy, Mmap,
// Munmap, SetAccessPattern, ReadAhead, CachedSize, GetBlockSize, GetDebugInfo,
// Lock, TryLock, Unlock, SetDirectIOAlignment, FileSystem::Link,
// FileSystem::DirectIOAlignment and FileSystem::IsUninitialized. OpenFlags is
// kept in full so the bit values stay identical.

#pragma once

#include "magma_visibility.h"
#include <ctime>
#include <functional>
#include <limits>
#include <memory>
#include <string>

namespace magma {

class Status;

/**
 * @param path to the file to be removed.
 * @param blocking whether to wait for the removal or do it asynchronously.
 * @param callback to be invoked after the file is attempted to be removed.
 * Status of the remove attempt is passed as the argument.
 */
using FileRemover = std::function<Status(const std::string& path,
                                         bool blocking,
                                         std::function<void(Status)> callback)>;

using FileRenamer = std::function<Status(const std::string& oldFilePath,
                                         const std::string& newFilePath)>;

// Abstract class defining file interface
class LIBMAGMA_API File {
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

    // Size returns the size of the file on disk.
    // This function can be invoked on an unopened File.
    virtual Status Size(size_t*) = 0;

    virtual Status Read(int64_t offset,
                        size_t len,
                        char* dst,
                        size_t* n = nullptr) = 0;

    virtual Status Write(int64_t offset, const char* src, size_t len) = 0;

    virtual Status Sync() = 0;

    virtual Status Close() = 0;

    // Preallocate is a wrapper for linux fallocate(). It is unsupported
    // on Windows or OSX platforms and always returns Status::Code::Invalid.
    // The purpose is to reduce file system activity by pre-allocating
    // filesystem extents. When keepSize=true, file size won't be updated,
    // otherwise it will.
    virtual Status Preallocate(size_t size, bool keepSize = true) = 0;

    // Truncate the tail of a file.
    virtual Status Truncate(size_t size) = 0;

    // Return file path
    virtual std::string GetPath() const = 0;

    virtual ~File() = default;
};

// Abstract class defining directory interface
class LIBMAGMA_API Directory {
public:
    enum OpenMode {
        // Create directory including parent directories if they do not exist
        ReadWrite,
        // Open directory only if it already exists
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

// Struct defining filesystem
struct LIBMAGMA_API FileSystem {
    FileConstructor MakeFile{nullptr};
    DirectoryConstructor MakeDirectory{nullptr};

    // Delete file or directory
    // Blocking return once the file in deleted.
    FileRemover RemoveAllWithCallback{nullptr};

    // Convenience wrapper over FileRemover when a callback isn't required.
    Status RemoveAll(const std::string& path, bool blocking) const;

    FileRenamer Rename{nullptr};
};

// DefaultFileSystem implements basic IO functionality used by magma
class LIBMAGMA_API DefaultFileSystem : public FileSystem {
public:
    DefaultFileSystem();
};

} // namespace magma
