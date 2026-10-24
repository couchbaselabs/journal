// Copyright 2018 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// VENDORED from magma include/libmagma/slice.h. Removed: the folly::IOBuf
// constructor and conversion, and the gsl-lite include. SubSlice is defined
// inline here because magma defines it in a source file that is not vendored.

#pragma once

#include "magma_visibility.h"
#include <algorithm>
#include <cstring>
#include <optional>
#include <string>
#include <string_view>

namespace magma {

// Slice points to bytes with a specified length
class LIBMAGMA_API Slice {
public:
    Slice(std::string_view src) : data(src.data()), len(src.size()) {
    }

    Slice(const char* d, size_t l) : data(d), len(l) {
    }

    Slice(const char* d) : data(d), len(strlen(d)) {
    }

    Slice(const std::string& src) : data(src.c_str()), len(src.length()) {
    }

    Slice() = default;

    const char* Data() const {
        return data;
    }

    size_t Len() const {
        return len;
    }

    void Reset() {
        data = nullptr;
        len = 0;
    }

    bool Empty() const {
        return len == 0;
    }

    void FromString(const std::string& s) {
        data = s.c_str();
        len = s.length();
    }

    void FromString(const char* d) {
        FromString(d, strlen(d));
    }

    void FromString(const char* d, size_t l) {
        data = d;
        len = l;
    }

    std::string ToString() const {
        return std::string(data, len);
    }

    operator std::string_view() const {
        return std::string_view(data, len);
    }

    // SubSlice method that shadows std::string::substr
    Slice SubSlice(size_t pos, size_t n = std::string::npos) const {
        pos = std::min(pos, len);
        return Slice(data + pos, std::min(n, len - pos));
    }

private:
    const char* data = nullptr;
    size_t len = 0;
};

inline bool operator==(Slice a, Slice b) {
    return a.Len() == b.Len() && memcmp(a.Data(), b.Data(), a.Len()) == 0;
}

inline bool operator!=(Slice a, Slice b) {
    return !(a == b);
}

} // namespace magma
