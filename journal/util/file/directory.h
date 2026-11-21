// Copyright 2020 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "journal/util/file.h"
#include "journal/util/status.h"
#include <functional>
#include <memory>

namespace journal {

using GetFilePathFn = std::function<std::string()>;

// A directory opened as a file so it can be fsynced, which makes new entries
// durable on Linux. No-op on Windows.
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

} // namespace journal
