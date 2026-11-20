// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// SetThreadName: names the calling thread for ps, top and profilers.
// Internal.
//
// platform's create_thread does this too, but links phosphor and folly; the
// journal builds without them.
#pragma once

#include <pthread.h>

#include <string>

namespace magma::journal::detail {

// Linux keeps the first 15 bytes.
inline void SetThreadName(const std::string& name) {
#if defined(__linux__)
    pthread_setname_np(pthread_self(), name.substr(0, 15).c_str());
#elif defined(__APPLE__)
    pthread_setname_np(name.c_str());
#endif
}

} // namespace magma::journal::detail
