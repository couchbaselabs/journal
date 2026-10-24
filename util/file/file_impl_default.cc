// Copyright 2020 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// VENDORED from magma util/file/file_impl_default.cc. Removed: ReadOnlyFile,
// ASyncFileRemover, DefaultFileLinker, Destroy, Copy, GetDebugInfo, the
// std::error_code overload of FileErrorStatus and the Windows error codes.
// cb::io and fmt calls are replaced by std::filesystem and std::stringstream.

#include "file_impl.h"
#include <sys/stat.h>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <thread>

namespace magma {

using namespace std::chrono_literals;

// Maximum number of iterations to check in case of missing files
static const uint64_t fileNotFoundDebugIterations = 10;

std::unique_ptr<File> DefaultFileConstructor(const std::string& path) {
    std::unique_ptr<File> file = std::make_unique<BasicFile>(path);
    return file;
}

Status DefaultFileRemover(const std::string& filepath,
                          bool blocking,
                          std::function<void(Status)> callback) {
    auto status = Exists(filepath);
    if (!status) {
        if (callback) {
            callback(status);
        }
        return status;
    }

    constexpr auto retryCount = 100;
    constexpr auto retryInterval = 100ms;

    auto count = 0;
    do {
        status = RemoveAll(filepath);
        if (status || !blocking) {
            break;
        }

        std::this_thread::sleep_for(retryInterval);
        count++;
        status = Exists(filepath);
        if (status.ErrorCode() == Status::Code::NotFound) {
            break;
        }
    } while (count < retryCount);

    if (callback) {
        callback(status);
    }

    return status;
}

Status RemoveAll(const std::string& filepath) {
    auto status = Exists(filepath);
    if (status) {
        std::error_code ec;
        std::filesystem::remove_all(filepath, ec);
        if (ec) {
            errno = ec.value();
            return FileErrorStatus(filepath, ec.message());
        }
    }

    return Status::OK();
}

Status DefaultFileRenamer(const std::string& oldFilePath,
                          const std::string& newFilePath) {
    auto status = rename(oldFilePath.c_str(), newFilePath.c_str());
    if (status == 0) {
        return Status::OK();
    }
    return FileErrorStatus(
            "", "Failed to rename " + oldFilePath + " to " + newFilePath);
}

Status Exists(const std::string& path) {
    struct stat st;
    auto rc = stat(path.c_str(), &st);
    if (rc) {
        return FileErrorStatus(path, "");
    }
    return Status::OK();
}

Status CreateDirectories(const std::string& path) {
    std::error_code ec;
    std::filesystem::create_directories(path, ec);
    if (ec) {
        std::stringstream ss;
        ss << "Unable to create directory: " << path << " - " << ec.message();
        return Status(Status::Code::IOError, ss.str());
    }

    return Status::OK();
}

Status BasicFile::fileError(std::string msg, int64_t offset, ssize_t len) {
    return FileErrorStatus(path, msg, offset, len);
}

std::string BasicFile::GetPath() const {
    return path;
}

std::string findClosestDir(std::string path) {
    auto currPath = path;
    int counter = fileNotFoundDebugIterations;
    while (counter > 0) {
        auto parentPath = std::filesystem::path(currPath).parent_path().string();
        struct stat st;
        auto rc = stat(currPath.c_str(), &st);
        if (rc == 0 || parentPath == currPath) {
            return parentPath;
        }
        currPath = parentPath;
        counter--;
    }
    return path;
}

Status fileErrorStatus(const std::string& path,
                       const std::string& msg,
                       int64_t offset,
                       ssize_t len,
                       int errorCode,
                       const std::string& errorStr) {
    std::stringstream ss;

    if (!path.empty()) {
        ss << "path:" << path << "  ";
    }
    if (!msg.empty()) {
        ss << "msg:" << msg << "  ";
    }
    if (errorCode) {
        ss << "error:" << errorStr << ". ";
        if (errorCode == ENOENT) {
            ss << "Closest non-empty parent directory:" << findClosestDir(path)
               << " ";
        }
    }
    if (offset > -1) {
        ss << " offset:" << offset << " len:" << len;
    }

    Status::Code eCode;

    switch (errorCode) {
    case 0:
        // This is the default value of `std::error_code`, and does not
        // indicate any error.
        eCode = Status::Code::Ok;
        break;
    case EACCES:
    case EPERM:
        eCode = Status::Code::NoAccess;
        break;
    case EMFILE:
    case EAGAIN:
        eCode = Status::Code::TransientIO;
        break;
    case ENOSPC:
        eCode = Status::Code::DiskFull;
        break;
    case ENOENT:
        eCode = Status::Code::NotFound;
        break;
    case ENOSYS:
    case EINVAL:
    case EFAULT:
    case EBADF:
        eCode = Status::Code::Invalid;
        break;
    default:
        eCode = Status::Code::IOError;
        break;
    }
    return Status(eCode, ss.str());
}

Status FileErrorStatus(const std::string& path,
                       const std::string& msg,
                       int64_t offset,
                       ssize_t len) {
    return fileErrorStatus(path, msg, offset, len, errno, strerror(errno));
}

} // namespace magma
