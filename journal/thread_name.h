// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// Names the calling thread for ps, top and profilers.
#pragma once

#include <pthread.h>

#include <string>

namespace journal::detail {

// Linux keeps the first 15 bytes.
inline void SetThreadName(const std::string& name) {
#if defined(__linux__)
    pthread_setname_np(pthread_self(), name.substr(0, 15).c_str());
#elif defined(__APPLE__)
    pthread_setname_np(name.c_str());
#endif
}

} // namespace journal::detail
