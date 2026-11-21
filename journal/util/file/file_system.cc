// Copyright 2021 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "directory.h"
#include "file_impl.h"

journal::Status journal::FileSystem::RemoveAll(const std::string& path,
                                           bool blocking) const {
    return RemoveAllWithCallback(path, blocking, nullptr);
}

journal::DefaultFileSystem::DefaultFileSystem() {
    MakeFile = DefaultFileConstructor;
    MakeDirectory = DefaultDirectoryConstructor;
    RemoveAllWithCallback = DefaultFileRemover;
    Rename = DefaultFileRenamer;
}
