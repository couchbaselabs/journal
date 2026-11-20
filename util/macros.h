// Copyright 2021 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#pragma once

namespace journal {
const int AlignBoundary = 4096;

#define IS_ALIGNED(x, y) (x % y == 0)

#define ROUND_DOWN(x, y) (((x) / (y)) * y)

#define ROUND_UP(x, y) (ROUND_DOWN((x) + (y)-1, y))

// Macro to alternate between 0 & 1
#define ALTERNATE_VAL(x) ((x) ^= 1)

// Macro to use for Alignment
#define ALIGN(x, y) (((x) + (y)-1) & (-(y)))

// A macro to disallow the copy constructor and operator= functions
#define JOURNAL_DISALLOW_COPY_AND_ASSIGN(TypeName) \
    TypeName(const TypeName&) = delete;          \
    void operator=(const TypeName&) = delete

// A macro to disallow the move constructor and operator= functions
#define JOURNAL_DISALLOW_MOVE_AND_ASSIGN(TypeName) \
    TypeName(const TypeName&&) = delete;         \
    void operator=(const TypeName&&) = delete

// A macro to disallow copy/move ctor/assignment
#define JOURNAL_DISALLOW_COPY_AND_MOVE(TypeName) \
    JOURNAL_DISALLOW_COPY_AND_ASSIGN(TypeName);  \
    JOURNAL_DISALLOW_MOVE_AND_ASSIGN(TypeName)

#define JOURNAL_DISALLOW_ASSIGN(TypeName) void operator=(const TypeName&) = delete
} // namespace journal
