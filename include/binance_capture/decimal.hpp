#pragma once
// ─────────────────────────────────────────────────────────────────────────────
// decimal.hpp / decimal.cpp  ─  Exact decimal → int64_t, HFT edition.
//
// Identical precision semantics to v2 (ZIP: __int128, rejection of lossy).
// Added: FORCE_INLINE declaration so the compiler can inline it into the
// RapidJSON parse loop without a function-call overhead on each level.
// ─────────────────────────────────────────────────────────────────────────────
#pragma once
#include "platform.hpp"
#include <cstdint>
#include <string_view>
#include <stdexcept>

namespace blc {

// Declared here; defined in decimal.cpp.
// Returns scaled int64_t.  Throws on lossy precision or overflow.
int64_t parse_decimal_scaled(std::string_view s, int64_t scale);

// Fast path for known-clean Binance strings (no error checking).
// Use only in replay hot loop where input has already been validated once.
FORCE_INLINE int64_t parse_decimal_scaled_fast(const char* s, int64_t scale) noexcept {
#if defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#endif
    __int128 integer_part = 0;
    __int128 frac_part    = 0;
    __int128 frac_scale   = scale;
#if defined(__GNUC__)
#pragma GCC diagnostic pop
#endif
    bool in_frac = false;
    for (; *s; ++s) {
        if (*s == '.') { in_frac = true; continue; }
        if (UNLIKELY(*s < '0' || *s > '9')) break;
        if (!in_frac) {
            integer_part = integer_part * 10 + (*s - '0');
        } else if (frac_scale > 1) {
            frac_scale /= 10;
            frac_part   = frac_part * 10 + (*s - '0');
        }
    }
#if defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#endif
    const __int128 result = integer_part * scale + frac_part * frac_scale;
#if defined(__GNUC__)
#pragma GCC diagnostic pop
#endif
    return static_cast<int64_t>(result);
}

} // namespace blc
