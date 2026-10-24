// CRC-32C (Castagnoli). Internal. Carried over from shwal unchanged:
// SSE4.2 on x86-64, ARMv8 CRC on aarch64, slicing-by-8 tables otherwise.
// Magma's own checksum helpers pull in platform; this file does not.
#pragma once

#include <cstddef>
#include <cstdint>

namespace magma::shared_log {

uint32_t Crc32c(uint32_t crc, const void* data, size_t n);

// The table implementation, used as the reference for the hardware paths.
uint32_t Crc32cPortable(uint32_t crc, const void* data, size_t n);

} // namespace magma::shared_log
