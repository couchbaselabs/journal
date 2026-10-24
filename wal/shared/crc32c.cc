#include "wal/shared/crc32c.h"

#include <cstring>

#if defined(__x86_64__) || defined(_M_X64)
#include <cpuid.h>
#include <nmmintrin.h>
#define SHARED_LOG_X86 1
#endif
#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
#include <arm_acle.h>
#define SHARED_LOG_ARM_CRC 1
#endif

namespace magma::shared_log {
namespace {

uint32_t tbl[8][256];
bool tblInit = [] {
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t c = i;
        for (int k = 0; k < 8; k++) {
            c = (c & 1) ? (0x82f63b78u ^ (c >> 1)) : (c >> 1);
        }
        tbl[0][i] = c;
    }
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t c = tbl[0][i];
        for (int j = 1; j < 8; j++) {
            c = tbl[0][c & 0xff] ^ (c >> 8);
            tbl[j][i] = c;
        }
    }
    return true;
}();

#ifdef SHARED_LOG_X86
bool hwOk = [] {
    unsigned a, b, c, d;
    if (!__get_cpuid(1, &a, &b, &c, &d)) {
        return false;
    }
    return (c & (1u << 20)) != 0; // SSE4.2
}();

__attribute__((target("sse4.2"))) uint32_t crcHw(uint32_t crc,
                                                 const uint8_t* p,
                                                 size_t n) {
    uint64_t c = ~crc;
    while (n >= 8) {
        uint64_t v;
        memcpy(&v, p, 8);
        c = _mm_crc32_u64(c, v);
        p += 8;
        n -= 8;
    }
    uint32_t c32 = static_cast<uint32_t>(c);
    while (n--) {
        c32 = _mm_crc32_u8(c32, *p++);
    }
    return ~c32;
}
#endif

#ifdef SHARED_LOG_ARM_CRC
uint32_t crcArm(uint32_t crc, const uint8_t* p, size_t n) {
    uint32_t c = ~crc;
    while (n >= 8) {
        uint64_t v;
        memcpy(&v, p, 8);
        c = __crc32cd(c, v);
        p += 8;
        n -= 8;
    }
    while (n--) {
        c = __crc32cb(c, *p++);
    }
    return ~c;
}
#endif

} // namespace

uint32_t Crc32cPortable(uint32_t crc, const void* data, size_t n) {
    const auto* p = static_cast<const uint8_t*>(data);
    (void)tblInit;
    crc = ~crc;
    while (n >= 8) {
        uint64_t v;
        memcpy(&v, p, 8);
        v ^= crc;
        crc = tbl[7][v & 0xff] ^ tbl[6][(v >> 8) & 0xff] ^
              tbl[5][(v >> 16) & 0xff] ^ tbl[4][(v >> 24) & 0xff] ^
              tbl[3][(v >> 32) & 0xff] ^ tbl[2][(v >> 40) & 0xff] ^
              tbl[1][(v >> 48) & 0xff] ^ tbl[0][(v >> 56) & 0xff];
        p += 8;
        n -= 8;
    }
    while (n--) {
        crc = tbl[0][(crc ^ *p++) & 0xff] ^ (crc >> 8);
    }
    return ~crc;
}

uint32_t Crc32c(uint32_t crc, const void* data, size_t n) {
#ifdef SHARED_LOG_ARM_CRC
    return crcArm(crc, static_cast<const uint8_t*>(data), n);
#elif defined(SHARED_LOG_X86)
    if (hwOk) {
        return crcHw(crc, static_cast<const uint8_t*>(data), n);
    }
    return Crc32cPortable(crc, data, n);
#else
    return Crc32cPortable(crc, data, n);
#endif
}

} // namespace magma::shared_log
