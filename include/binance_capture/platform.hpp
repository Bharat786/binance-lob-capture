#pragma once
// ─────────────────────────────────────────────────────────────────────────────
// platform.hpp  ─  Compiler/CPU portability macros.
//
// Rules:
//  • FORCE_INLINE   – always-inline, even at -O0 (critical hot paths)
//  • LIKELY/UNLIKELY– branch prediction hints throughout hot paths
//  • PREFETCH_R/W   – explicit cache prefetch (L1, read/write intent)
//  • PAUSE          – x86 PAUSE or ARM YIELD in spin loops
//  • CACHE_LINE     – alignment constant (64 bytes on x86/ARM64)
//  • NO_SANITIZE    – suppress ASan on carefully verified unsafe-but-correct
//                     patterns (pool allocator raw memory reuse)
// ─────────────────────────────────────────────────────────────────────────────

#pragma once
#include <cstddef>
#include <cstdint>

#if defined(__GNUC__) || defined(__clang__)
#  define FORCE_INLINE   __attribute__((always_inline)) inline
#  define LIKELY(x)      __builtin_expect(!!(x), 1)
#  define UNLIKELY(x)    __builtin_expect(!!(x), 0)
#  define PREFETCH_R(p)  __builtin_prefetch((p), 0, 1)   // read, L2
#  define PREFETCH_W(p)  __builtin_prefetch((p), 1, 1)   // write, L2
#  define NO_SANITIZE_ADDRESS __attribute__((no_sanitize("address")))
#else
#  define FORCE_INLINE   inline
#  define LIKELY(x)      (x)
#  define UNLIKELY(x)    (x)
#  define PREFETCH_R(p)  ((void)(p))
#  define PREFETCH_W(p)  ((void)(p))
#  define NO_SANITIZE_ADDRESS
#endif

inline constexpr std::size_t CACHE_LINE = 64;

// x86 PAUSE lowers power in spin loops and avoids memory-order violations
FORCE_INLINE void cpu_pause() noexcept {
#if defined(__x86_64__) || defined(__i386__)
    __asm__ __volatile__("pause" ::: "memory");
#elif defined(__aarch64__) || defined(__arm__)
    __asm__ __volatile__("yield" ::: "memory");
#else
    // Generic: compiler fence only
    __asm__ __volatile__("" ::: "memory");
#endif
}

// RDTSC – nanosecond-resolution cycle counter for internal latency tracking
FORCE_INLINE uint64_t rdtsc() noexcept {
#if defined(__x86_64__)
    uint32_t lo, hi;
    __asm__ __volatile__("rdtsc" : "=a"(lo), "=d"(hi));
    return (static_cast<uint64_t>(hi) << 32) | lo;
#else
    // ARM64 system counter (similar resolution)
    uint64_t val;
    __asm__ __volatile__("mrs %0, cntvct_el0" : "=r"(val));
    return val;
#endif
}
