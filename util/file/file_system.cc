// Copyright 2021 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// VENDORED from magma util/file/file_system.cc. Only FileSystem::RemoveAll
// and the DefaultFileSystem constructor are kept. Removed: IsUninitialized,
// ReadOnlyFileSystem, FileSystemWithHistogram, the rate-limited constructor
// and DetectDirectIOAlignment. file_system.h is not vendored because nothing
// it declares survives.

#include "directory.h"
#include "file_impl.h"

magma::Status magma::FileSystem::RemoveAll(const std::string& path,
                                           bool blocking) const {
    return RemoveAllWithCallback(path, blocking, nullptr);
}

magma::DefaultFileSystem::DefaultFileSystem() {
    MakeFile = DefaultFileConstructor;
    MakeDirectory = DefaultDirectoryConstructor;
    RemoveAllWithCallback = DefaultFileRemover;
    Rename = DefaultFileRenamer;
}
