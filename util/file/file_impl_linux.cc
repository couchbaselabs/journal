// Copyright 2018 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// VENDORED from magma util/file/file_impl_linux.cc. Removed: the fiemap
// bypass, the coroutine/AIO read path, Mmap, Munmap, CachedSize, ReadAhead,
// SetAccessPattern, GetBlockSize, LastModificationTime and flock. The
// cb_strerror() call in Preallocate is replaced by strerror(errno).

#ifndef WIN32
#include "file_impl.h"

#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <sys/stat.h>
#include <unistd.h>
#include <sstream>

namespace magma {

BasicFile::BasicFile(const std::string& path) : path(path) {
    fd = -1;
}

Status BasicFile::Open(const int openFlags) {
    if (opened) {
        throw std::logic_error(path + ": already open");
    }

    int flags = 0;
#if defined(__linux__)
    // Always open with access time disabled
    flags |= O_NOATIME;
#endif

    switch (openFlags & ReadModeMask) {
    case ReadOnly:
        flags |= O_RDONLY;
        break;
    case WriteOnly:
        flags |= O_WRONLY;
        break;
    case ReadWrite:
        flags |= O_RDWR;
        break;
    default:
        return Status(Status::Invalid, "Unknown open flag.");
    }

    if (openFlags & Append)
        flags |= O_APPEND;
    if (openFlags & Create)
        flags |= O_CREAT;
    if (openFlags & DirectIO) {
#if defined(__linux__)
        flags |= O_DIRECT;
#else
        return Status(Status::Invalid, "Direct IO unsupported.");
#endif
    }
    if (openFlags & DSyncIO)
        flags |= O_DSYNC;
    if (openFlags & Exclusive)
        flags |= O_EXCL;
    if (openFlags & SyncIO)
        flags |= O_SYNC;
    if (openFlags & Trunc)
        flags |= O_TRUNC;

    fd = open(path.c_str(), flags, 0644);
    if (fd < 0) {
        return fileError("Unable to open file");
    }

    opened = true;
    return Status::OK();
}

Status BasicFile::Read(int64_t offset, size_t len, char* dst, size_t* n) {
    int readFd = fd;
    int64_t readOff = offset;

    {
        auto nread = len;
        while (nread > 0) {
            auto ret = pread(readFd, dst, nread, readOff);
            if (ret > 0) {
                dst += ret;
                readOff += ret;
                nread -= ret;
            } else if (ret == 0) { // End of the file
                // If return length arg is not provided, the call specifically
                // requested for reading full len.
                if (n == nullptr) {
                    return fileError("EOF", offset, len);
                }
                break;
            } else if (errno == EINTR || errno == EAGAIN) {
                continue;
            } else {
                return fileError("Unable to read from the file", offset, len);
            }
        }

        if (n != nullptr) {
            *n = len - nread;
        }
    }
    return Status::OK();
} // namespace magma

Status BasicFile::Write(int64_t offset, const char* src, size_t len) {
    ssize_t nwrite = len;
    while (nwrite > 0) {
        auto ret = pwrite(fd, src, nwrite, offset);
        if (ret >= 0) {
            src += ret;
            offset += ret;
            nwrite -= ret;
        } else if (errno == EINTR || errno == EAGAIN) {
            continue;
        } else {
            return fileError("Unable to write to the file", offset, len);
        }
    }

    return Status::OK();
}

Status BasicFile::Sync() {
#if defined(__linux__)
    auto ret = fdatasync(fd);
#else
    auto ret = fsync(fd);
#endif
    if (ret < 0) {
        std::stringstream ss;
        ss << "fsync error (" << errno << ") '" << strerror(errno) << "'  on "
           << path;
        return fileError(ss.str());
    }

    return Status::OK();
}

Status BasicFile::Close() {
    opened = false;
    auto ret = close(fd);
    if (ret < 0) {
        return fileError("Unable to close file");
    }

    fd = -1;
    return Status::OK();
}

Status BasicFile::Size(size_t* size) {
    int ret;
    struct stat st;

    if (opened) {
        ret = fstat(fd, &st);
    } else {
        ret = stat(path.c_str(), &st);
    }

    if (ret < 0) {
        return fileError("Unable to fetch file size");
    }
    *size = st.st_size;

    return Status::OK();
}

Status BasicFile::Truncate(size_t size) {
    size_t currSize = 0;
    auto status = Size(&currSize);
    if (!status) {
        return status;
    }

    if (size < currSize) {
        int ret = ftruncate(fd, size);
        if (ret != 0) {
            return Status(Status::Code::IOError,
                          GetPath() + ": Unable to truncate file of size " +
                                  std::to_string(currSize) + " bytes to " +
                                  std::to_string(size) + " bytes");
        }
    }

    return status;
}

Status BasicFile::Preallocate(size_t size, bool keepSize) {
#if defined(__linux__)
    size_t currSize = 0;
    auto status = Size(&currSize);
    if (!status) {
        return status;
    }

    if (currSize < size) {
#ifndef FALLOC_FL_KEEP_SIZE
#define FALLOC_FL_KEEP_SIZE 0x01
#endif
        int flag = 0;
        if (keepSize) {
            flag = FALLOC_FL_KEEP_SIZE;
        }

        auto ret = fallocate(fd, flag, currSize, size - currSize);
        if (ret == -1) {
            bool notSupported = errno == ENOSYS || errno == EOPNOTSUPP;
            return Status(notSupported ? Status::Code::Invalid
                                       : Status::Code::IOError,
                          "fallocate failed:" + std::string(strerror(errno)) +
                                  " path:" + GetPath() + " len:" +
                                  std::to_string(size) +
                                  " keepSize:" + (keepSize ? "true" : "false"));
        }
    }
    return Status::OK();
#else
    return Status(Status::Invalid, "Not supported");
#endif
}

} // namespace magma
#endif // #ifndef WIN32
