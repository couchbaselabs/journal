// Copyright 2018 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "journal/util/file.h"
#include "journal/util/status.h"
#include "journal/util/macros.h"
#include <cstring>
#include <functional>
#include <memory>

typedef int file_handle_t;

namespace journal {

class BasicFile : public File {
public:
    BasicFile(const std::string& path);

    ~BasicFile() {
        if (opened) {
            Close();
        }
    }

    Status Open(const int openFlags = OpenFlags::ReadWrite |
                                      OpenFlags::Create) override;
    Status Size(size_t*) override;
    Status Read(int64_t offset,
                size_t len,
                char* dst,
                size_t* n = nullptr) override;
    Status Write(int64_t offset, const char* src, size_t len) override;
    Status Sync() override;
    Status Close() override;
    std::string GetPath() const override;

    Status Preallocate(size_t size, bool keepSize = true) override;
    Status Truncate(size_t size) override;

protected:
    const int ReadModeMask = ReadOnly | WriteOnly | ReadWrite;
    file_handle_t fd;
    std::string path;

private:
    Status fileError(std::string msg, int64_t offset = -1, ssize_t len = -1);

    bool opened{false};
    JOURNAL_DISALLOW_COPY_AND_ASSIGN(BasicFile);
};

// Builds a status from errno.
Status FileErrorStatus(const std::string& path,
                       const std::string& msg = "",
                       int64_t offset = -1,
                       ssize_t len = 0);

std::unique_ptr<File> DefaultFileConstructor(const std::string& path);

Status DefaultFileRemover(const std::string& filepath,
                          bool blocking = true,
                          std::function<void(Status)> callback = nullptr);

Status RemoveAll(const std::string& filepath);

Status CreateDirectories(const std::string& path);

Status DefaultFileRenamer(const std::string& oldFilePath,
                          const std::string& newFilePath);

Status Exists(const std::string& path);

} // namespace journal
