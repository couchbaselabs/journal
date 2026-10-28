#include "wal/shared/crc32c.h"

#include <cstring>

namespace magma::shared_log {
namespace {

// Slicing-by-8 tables for the Castagnoli polynomial.
struct Tables {
    uint32_t t[8][256];
    Tables() {
        for (uint32_t i = 0; i < 256; i++) {
            uint32_t c = i;
            for (int k = 0; k < 8; k++) {
                c = (c & 1) ? (0x82f63b78u ^ (c >> 1)) : (c >> 1);
            }
            t[0][i] = c;
        }
        for (uint32_t i = 0; i < 256; i++) {
            uint32_t c = t[0][i];
            for (int j = 1; j < 8; j++) {
                c = t[0][c & 0xff] ^ (c >> 8);
                t[j][i] = c;
            }
        }
    }
};

const Tables tbl;

} // namespace

uint32_t Crc32cPortable(uint32_t crc, const void* data, size_t n) {
    const auto* p = static_cast<const uint8_t*>(data);
    crc = ~crc;
    while (n >= 8) {
        uint64_t v;
        memcpy(&v, p, 8);
        v ^= crc;
        crc = tbl.t[7][v & 0xff] ^ tbl.t[6][(v >> 8) & 0xff] ^
              tbl.t[5][(v >> 16) & 0xff] ^ tbl.t[4][(v >> 24) & 0xff] ^
              tbl.t[3][(v >> 32) & 0xff] ^ tbl.t[2][(v >> 40) & 0xff] ^
              tbl.t[1][(v >> 48) & 0xff] ^ tbl.t[0][(v >> 56) & 0xff];
        p += 8;
        n -= 8;
    }
    while (n--) {
        crc = tbl.t[0][(crc ^ *p++) & 0xff] ^ (crc >> 8);
    }
    return ~crc;
}

} // namespace magma::shared_log
