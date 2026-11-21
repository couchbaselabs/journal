// Copyright 2018 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "journal/util/status.h"
#include <sstream>

namespace journal {

std::ostream& operator<<(std::ostream& os, const Status& status) {
    os << status.String();
    return os;
}

} // namespace journal
