// CRC-32C (Castagnoli). Internal. The checksum is Couchbase platform's
// three-lane hardware path; Crc32cPortable is the table reference the tests
// compare it against.
#pragma once

#include <platform/crc32c.h>

#include <cstddef>
#include <cstdint>

namespace magma::shared_log {

inline uint32_t Crc32c(uint32_t crc, const void* data, size_t n) {
    return ::crc32c(static_cast<const uint8_t*>(data), n, crc);
}

uint32_t Crc32cPortable(uint32_t crc, const void* data, size_t n);

} // namespace magma::shared_log
