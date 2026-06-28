// decimal.cpp  ─  Exact decimal → int64_t with __int128 and precision rejection.
#include "binance_capture/decimal.hpp"
#include <string>

namespace blc {

int64_t parse_decimal_scaled(std::string_view sv, int64_t scale) {
    if (sv.empty()) throw std::invalid_argument("parse_decimal_scaled: empty");
    bool neg = false;
    std::size_t i = 0;
    if (sv[0] == '-') { neg = true; ++i; } else if (sv[0] == '+') { ++i; }

#if defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#endif
    __int128 integer_part = 0, frac_part = 0, frac_scale = scale;
#if defined(__GNUC__)
#pragma GCC diagnostic pop
#endif
    bool in_frac = false, has_digit = false;

    for (; i < sv.size(); ++i) {
        char c = sv[i];
        if (c == '.') {
            if (in_frac) throw std::invalid_argument("parse_decimal_scaled: double '.'");
            in_frac = true; continue;
        }
        if (c < '0' || c > '9')
            throw std::invalid_argument("parse_decimal_scaled: non-digit in '" + std::string(sv) + "'");
        has_digit = true;
        int d = c - '0';
        if (!in_frac) {
            integer_part = integer_part * 10 + d;
        } else {
            if (frac_scale > 1) { frac_scale /= 10; frac_part = frac_part * 10 + d; }
            else if (d != 0)
                throw std::invalid_argument(
                    "parse_decimal_scaled: too much precision in '" + std::string(sv) +
                    "' for scale=" + std::to_string(scale));
        }
    }
    if (!has_digit) throw std::invalid_argument("parse_decimal_scaled: no digits");

#if defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#endif
    __int128 result = integer_part * (__int128)scale + frac_part * frac_scale;
    constexpr __int128 I64MAX = (__int128)INT64_MAX;
#if defined(__GNUC__)
#pragma GCC diagnostic pop
#endif
    if (result > I64MAX) throw std::overflow_error("parse_decimal_scaled: overflow");
    return neg ? -(int64_t)result : (int64_t)result;
}

} // namespace blc
