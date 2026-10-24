// Copyright 2020 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// VENDORED from magma util/file/directory.cc. See directory.h.

#include "directory.h"
#include "file_impl.h"

namespace magma {

Status BasicDirectory::Open(Directory::OpenMode mode) {
    if (mode == Directory::OpenMode::ReadWrite) {
        auto status = CreateDirectories(directoryFile->GetPath());
        if (!status) {
            return status;
        }
    }
#ifdef WIN32
    if (!Exists(directoryFile->GetPath())) {
        return Status(
                Status::Code::NotFound,
                "Directory " + directoryFile->GetPath() + " does not exist.");
    }
    return Status::OK();
#else
    return directoryFile->Open(File::OpenFlags::ReadOnly);
#endif
}

Status BasicDirectory::Sync() {
#ifdef WIN32
    return Status::OK();
#else
    return directoryFile->Sync();
#endif
}

std::unique_ptr<Directory> DefaultDirectoryConstructor(
        const std::string& path) {
    std::unique_ptr<Directory> dir = std::make_unique<BasicDirectory>(
            DefaultFileConstructor, [&]() { return path; });
    return dir;
}

} // namespace magma
