// Copyright 2020 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// VENDORED from magma util/file/directory.h. The directory handle is a plain
// File instead of a ManagedFile from the fd-LRU cache, which is not vendored.
// GetFilePathFn is magma's typedef from util/file_manager.h. ReadOnlyDirectory
// is removed.

#pragma once

#include "include/libmagma/file.h"
#include "include/libmagma/status.h"
#include <functional>
#include <memory>

namespace magma {

using GetFilePathFn = std::function<std::string()>;

// Wrapper file class for directories to allow for fsync on the same.
//
// In Linux, to make a new file durable fsyncing both the file and its parent
// directory is required. This wrapper abstracts the directory fsync. Since
// there is no such requirement on Windows, implemented methods are no-op for
// it.
class BasicDirectory : public Directory {
public:
    BasicDirectory(FileConstructor mkFile, GetFilePathFn getFilePath) {
        directoryFile = mkFile(getFilePath());
    }

    Status Open(Directory::OpenMode mode) override;
    Status Sync() override;

private:
    std::unique_ptr<File> directoryFile;
};

std::unique_ptr<Directory> DefaultDirectoryConstructor(const std::string& path);

} // namespace magma
