// Copyright 2018 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <iostream>
#include <memory>
#include <sstream>
#include <string>

namespace journal {

// Result of an operation: a code and an optional message. Defaults to Ok.
class Status {
public:
    enum Code : int {
        // No errors.
        Ok,

        // Ok, but the looked-up item does not exist.
        OkDocNotFound,

        // An internal invariant was violated. Not recoverable.
        Internal,

        // The operation or an argument is invalid or unsupported.
        Invalid,

        // A subcode of Invalid: the named instance does not exist.
        InvalidKVStore,

        // On-disk state is not what was expected, e.g. a checksum mismatch.
        Corruption,

        // The requested resource does not exist.
        NotFound,

        // A file syscall failed. TransientIO, DiskFull and NoAccess refine it.
        IOError,

        // A modification was attempted while opened read-only.
        ReadOnly,

        // A recoverable filesystem error, e.g. too many open files.
        TransientIO,

        // Out of disk space. Recoverable once space is freed.
        DiskFull,

        // The operation was cancelled and may be retried.
        Cancelled,

        // The operation cannot proceed now; retry later.
        RetryLater,

        // A checkpoint was not found on disk.
        CheckpointNotFound,

        // The file's permissions do not allow the syscall.
        NoAccess,

        // A required encryption key was not found.
        EncryptionKeyNotFound,
    };

    Status();
    Status(Code code, const std::string& error);
    Status(const std::string& error);
    // Inline so that copying a status without a message stays cheap.
    Status(const Status& status) : code(status.code) {
        if (status.s) {
            copyState(*status.s);
        }
    }
    Status(Status&& status) noexcept
        : code(status.code), s(std::move(status.s)) {
    }
    // Copies status with message prefixed to its message.
    Status(const Status& status, const std::string& message);
    ~Status() {
        if (s) {
            resetState();
        }
    }

    void operator=(const Status& status) {
        code = status.code;
        if (status.s != s) {
            if (status.s) {
                copyState(*status.s);
            } else {
                resetState();
            }
        }
    }
    void operator=(Status&& status) noexcept {
        if (this == &status) {
            return;
        }
        code = status.code;
        if (s) {
            resetState();
        }
        s = std::move(status.s);
    }

    bool operator==(const Status& status) const {
        return code == status.code &&
               ((s && status.s && s->msg == status.s->msg) ||
                (!s && !status.s));
    }

    bool operator!=(const Status& status) const {
        return !(*this == status);
    }

    explicit operator bool() const {
        return IsOK();
    }

    // True for Ok and its subcodes.
    bool IsOK() const {
        return code == Ok || code == OkDocNotFound;
    }

    bool IsOkDocNotFound() const {
        return code == OkDocNotFound;
    }

    // True for Ok only, excluding the not-found subcode.
    bool IsOkDocFound() const {
        return code == Ok;
    }

    Code ErrorCode() const {
        return code;
    }

    std::string Message() const {
        if (s == nullptr) {
            return "";
        }

        return s->msg;
    }

    static Status OK() {
        return Status();
    }

    std::string String() const;

private:
    struct state {
        std::string msg;
    };

    void copyState(const state& from);
    void resetState();

    Code code;
    std::unique_ptr<state> s;
};

std::ostream& operator<<(std::ostream& os, const Status& status);
} // namespace journal
