// Copyright 2018 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// VENDORED from magma util/common.cc. Only the Status stream operator that
// status.h declares is kept; JoinPath, hexdump and the json helpers are
// removed.

#include "include/libmagma/status.h"
#include <sstream>

namespace magma {

std::ostream& operator<<(std::ostream& os, const Status& status) {
    os << status.String();
    return os;
}

} // namespace magma
