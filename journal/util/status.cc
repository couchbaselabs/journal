// Copyright 2021 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "journal/util/status.h"
#include <memory>

namespace journal {

Status::Status(Code c, const std::string& error) {
    code = c;
    if (!IsOK()) {
        s = std::make_unique<state>(state{error});
    }
}

Status::Status(const std::string& error) {
    code = Internal;

    s = std::make_unique<state>(state{error});
}

Status::Status(const Status& status, const std::string& message) {
    code = status.code;
    if (status.s != nullptr) {
        s = std::make_unique<state>(state{message + ": " + status.s->msg});
    }
}

void Status::copyState(const state& from) {
    s = std::make_unique<state>(state{from.msg});
}

void Status::resetState() {
    s.reset();
}

Status::Status() : code(Ok) {
}

std::string Status::String() const {
    std::stringstream ss;
    switch (code) {
    case Code::Ok:
        ss << "OK";
        break;
    case Code::TransientIO:
        ss << "TransientIO: ";
        break;
    case Code::DiskFull:
        ss << "DiskFull: ";
        break;
    case Code::Internal:
        ss << "InternalError: ";
        break;
    case Code::Invalid:
        ss << "Invalid: ";
        break;
    case Code::Corruption:
        ss << "Corruption: ";
        break;
    case Code::NotFound:
        ss << "NotFound: ";
        break;
    case Code::IOError:
        ss << "IOError: ";
        break;
    case Code::ReadOnly:
        ss << "ReadOnly: ";
        break;
    case Code::Cancelled:
        ss << "Cancelled: ";
        break;
    case Code::NoAccess:
        ss << "NoAccess: ";
        break;
    };

    if (s) {
        ss << s->msg;
    }

    return ss.str();
}

} // namespace journal
