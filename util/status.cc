// Copyright 2021 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "include/libmagma/status.h"
#include <memory>

namespace magma {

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
    case Code::OkDocNotFound:
        ss << "OkDocNotFound";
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
    case Code::InvalidKVStore:
        ss << "InvalidKVStore: ";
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
    case Code::CheckpointNotFound:
        ss << "CheckpointNotFound: ";
        break;
    case Code::EncryptionKeyNotFound:
        ss << "EncryptionKeyNotFound: ";
        break;
    case Code::Cancelled:
        ss << "Cancelled: ";
        break;
    case Code::NoAccess:
        ss << "NoAccess: ";
        break;
    case Code::RetryLater:
        ss << "RetryLater: ";
        break;
    };

    if (s) {
        ss << s->msg;
    }

    return ss.str();
}

} // namespace magma
