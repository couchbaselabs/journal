// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "include/libmagma/status.h"

#include <gtest/gtest.h>

using namespace magma;

TEST(StatusTest, DefaultIsOk) {
    Status s;
    EXPECT_TRUE(s);
    EXPECT_TRUE(s.IsOK());
    EXPECT_EQ(Status::Ok, s.ErrorCode());
    EXPECT_EQ("OK", s.String());
    EXPECT_EQ("", s.Message());
    EXPECT_EQ(Status::OK(), s);
}

TEST(StatusTest, CodeAndMessage) {
    Status s(Status::IOError, "pwrite failed");
    EXPECT_FALSE(s);
    EXPECT_EQ(Status::IOError, s.ErrorCode());
    EXPECT_EQ("pwrite failed", s.Message());
    EXPECT_EQ("IOError: pwrite failed", s.String());
}

TEST(StatusTest, MessageOnlyIsInternal) {
    Status s("boom");
    EXPECT_EQ(Status::Internal, s.ErrorCode());
    EXPECT_EQ("InternalError: boom", s.String());
}

TEST(StatusTest, OkDocNotFoundCountsAsOk) {
    Status s(Status::OkDocNotFound, "ignored");
    EXPECT_TRUE(s.IsOK());
    EXPECT_TRUE(s.IsOkDocNotFound());
    EXPECT_FALSE(s.IsOkDocFound());
    EXPECT_EQ("", s.Message());
}

TEST(StatusTest, ChainingPrefixesTheMessage) {
    Status inner(Status::DiskFull, "ENOSPC");
    Status outer(inner, "writing segment 7");
    EXPECT_EQ(Status::DiskFull, outer.ErrorCode());
    EXPECT_EQ("writing segment 7: ENOSPC", outer.Message());
}

TEST(StatusTest, CopyAndMoveKeepCodeAndMessage) {
    Status s(Status::Corruption, "bad crc");
    Status copy(s);
    EXPECT_EQ(s, copy);

    Status assigned;
    assigned = s;
    EXPECT_EQ(s, assigned);

    Status moved(std::move(copy));
    EXPECT_EQ(s, moved);

    Status moveAssigned;
    moveAssigned = std::move(assigned);
    EXPECT_EQ(s, moveAssigned);
}

TEST(StatusTest, EveryCodeHasAPrefix) {
    const Status::Code codes[] = {Status::Internal,
                                  Status::Invalid,
                                  Status::InvalidKVStore,
                                  Status::Corruption,
                                  Status::NotFound,
                                  Status::IOError,
                                  Status::ReadOnly,
                                  Status::TransientIO,
                                  Status::DiskFull,
                                  Status::Cancelled,
                                  Status::RetryLater,
                                  Status::CheckpointNotFound,
                                  Status::NoAccess,
                                  Status::EncryptionKeyNotFound};
    for (auto code : codes) {
        Status s(code, "m");
        EXPECT_FALSE(s);
        EXPECT_NE(std::string::npos, s.String().find(": m")) << s.String();
    }
}
