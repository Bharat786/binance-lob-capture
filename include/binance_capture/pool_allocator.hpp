#pragma once
// ─────────────────────────────────────────────────────────────────────────────
// pool_allocator.hpp  ─  Fixed-size object slab pool (zero malloc on hot path).
//
// HFT rationale:
//   MsgFrame objects are produced at ~500/s (5 symbols × 3 streams × 100ms).
//   Using new/delete per frame:
//     • pollutes allocator free-lists
//     • causes TLB misses if frames scatter across pages
//     • adds ~200–500 ns of allocator overhead per frame
//
//   This slab pool pre-allocates N objects contiguously and recycles them
//   via a lock-free freelist (single-producer-single-consumer assumption
//   matches our threading model exactly).
//
//   Capacity: 1024 MsgFrames = 1024 × ~1100 bytes ≈ 1.1 MB (fits in L3).
//
// Contract:
//   • acquire()  – returns a pointer from the freelist; spins if empty.
//   • release(p) – returns p to the freelist.
//   • The pool must outlive all acquired objects.
//   • Not thread-safe for concurrent acquire() calls. Each thread owns one pool.
// ─────────────────────────────────────────────────────────────────────────────

#include "platform.hpp"
#include <array>
#include <atomic>
#include <cstddef>
#include <type_traits>
#include <new>

namespace blc {

template<typename T, std::size_t N>
class SlabPool {
    static_assert(N > 0 && (N & (N-1)) == 0, "N must be power of two");
public:
    SlabPool() noexcept {
        // Build initial freelist: all slots available
        for (std::size_t i = 0; i < N; ++i)
            freelist_[i] = &storage_[i].obj;
        head_.store(N, std::memory_order_relaxed);
    }

    // Acquire one object (spin if pool empty — should not happen at N=1024)
    FORCE_INLINE T* acquire() noexcept {
        while (true) {
            std::size_t h = head_.load(std::memory_order_acquire);
            if (LIKELY(h > 0)) {
                if (head_.compare_exchange_weak(h, h - 1,
                        std::memory_order_acquire,
                        std::memory_order_relaxed)) {
                    return freelist_[h - 1];
                }
            } else {
                cpu_pause();
            }
        }
    }

    FORCE_INLINE void release(T* p) noexcept {
        while (true) {
            std::size_t h = head_.load(std::memory_order_acquire);
            if (UNLIKELY(h >= N)) {
                cpu_pause();
                continue;
            }
            freelist_[h] = p;
            if (head_.compare_exchange_weak(h, h + 1,
                    std::memory_order_release,
                    std::memory_order_relaxed)) {
                return;
            }
        }
    }

    static constexpr std::size_t capacity() noexcept { return N; }

private:
    // Each slot is aligned storage for T to avoid constructor calls in pool init
    struct alignas(T) Slot {
        alignas(alignof(T)) char buf[sizeof(T)];
        T& obj = *reinterpret_cast<T*>(buf);
    };

    alignas(CACHE_LINE) std::array<Slot, N> storage_;
    alignas(CACHE_LINE) std::array<T*, N>   freelist_;
    alignas(CACHE_LINE) std::atomic<std::size_t> head_{0};
};

} // namespace blc
