// Copyright 2018 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "magma_visibility.h"
#include <iostream>
#include <memory>
#include <sstream>
#include <string>

namespace magma {

// Status implements error status.
// The default value for the status is OK.
class LIBMAGMA_API Status {
public:
    enum Code : int {
        // No errors.
        Ok,

        // This is a special case of code OK that indicates there were no errors
        // in processing the doc lookup request and
        // the doc was not found.
        OkDocNotFound,

        // Internal error indicates the operation failed due to violation of
        // some internal constraint or some unexpected state or encountering an
        // unexpected failure condition (for eg compression failure). These are
        // not recoverable.
        Internal,

        // Invalid indicates the operation or the input argument to a method is
        // not valid/supported. It is analogous to std::invalid_argument. These
        // are due to programmatic errors/improper usage of APIs by the user,
        // for example trying to open an already opened Magma instance.
        Invalid,

        // InvalidKVStore is a sub code under the Invalid code. It is used to
        // indicate an operation failed because the specified KVStore does not
        // exist. It is a recoverable error.
        InvalidKVStore,

        // Corruption means the on disk state of Magma is not what is expected.
        // Some examples of corruption: checksum mismatches, decompression
        // failures, etc. This is an unrecoverable error.
        Corruption,

        // NotFound indicates the requested resource does not exist. Whether
        // recovery is possible or not depends upon the context and what the
        // resource is. For example, when answering GetDocs, if a sstable is not
        // found, it means data loss and recovery is not possible.
        NotFound,

        // IOError is a generic error returned when a syscall related to file
        // operations fails. Recovery may be possible by addressing the cause.
        // TransientIO, DiskFull, NoAccess are special codes under the IOError.
        IOError,

        // ReadOnly means Magma is in a read only mode and a data modification
        // operation (file delete/create/write/truncate etc) was attempted that
        // is not allowed. This is a recoverable error. Recovery requires
        // reopening Magma is read-write mode.
        ReadOnly,

        // TransientIO maps to an error from the filesystem. This is a
        // recoverable error. To recover, the underlying cause needs to be
        // addressed. For example, if the error is crossing the limit of number
        // of open files, increasing the limit will resolve the error.
        TransientIO,

        // DiskFull maps to an error from the filesystem. This is a recoverable
        // error and can be recovered from if some disk space is freed up.
        DiskFull,

        // Cancelled indicates an operation (for eg a compaction) was cancelled.
        // It is safe to retry the operation.
        Cancelled,

        // RetryLater indicates the operation cannot proceed right now due to
        // some reason and should be retried later.
        RetryLater,

        // CheckpointNotFound indicates that a checkpoint was not found on disk.
        // It is a recoverable error. Resolving it depends on the context.
        CheckpointNotFound,

        // NoAccess maps to an error from the filesystem. It indicates the
        // performed syscall is not allowed based on current permissions set on
        // the file. This is recoverable if the file permissions are revised.
        NoAccess,

        // EncryptionKeyNotFound indicates that a required encryption key was
        // not found. It is a recoverable error once the required key is
        // provided.
        EncryptionKeyNotFound,
    };

    Status();
    Status(Code code, const std::string& error);
    Status(const std::string& error);
    // Copy, move and destruction stay inline for the common case of a status
    // with no message: GET paths assign and drop several per read.
    Status(const Status& status) : code(status.code) {
        if (status.s) {
            copyState(*status.s);
        }
    }
    Status(Status&& status) noexcept
        : code(status.code), s(std::move(status.s)) {
    }
    // Chain the given status with additional message.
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

    // Returns true if code is OK or any subcode of it.
    explicit operator bool() const {
        return IsOK();
    }

    // Returns true if code is OK or any subcode of it.
    bool IsOK() const {
        return code == Ok || code == OkDocNotFound;
    }

    // Returns true if code is OkDocNotFound.
    bool IsOkDocNotFound() const {
        return code == OkDocNotFound;
    }

    // Returns true if the doc is found by any of the Magma document fetch
    // methods (byId, bySeqno). This is a helper method and currently maps to
    // Status::Code::OK.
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

    // Allocate and free the message under the default execution env.
    void copyState(const state& from);
    void resetState();

    Code code;
    std::unique_ptr<state> s;
};

std::ostream& operator<<(std::ostream& os, const Status& status);
} // namespace magma
