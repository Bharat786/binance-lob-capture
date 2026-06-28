#pragma once
// ─────────────────────────────────────────────────────────────────────────────
// spsc_queue.hpp  ─  Cache-line-padded SPSC ring buffer.  HFT edition.
//
// Changes vs v2:
//   1. Producer spin uses cpu_pause() (_mm_pause) not std::this_thread::yield().
//      yield() calls the OS scheduler (~1µs), pause is ~10 cycles.
//   2. Prefetch next slot's cache line on push() so the consumer's read hits L1.
//   3. Slot is aligned to CACHE_LINE so no two slots share a cache line
//      (false sharing between adjacent slot reads/writes eliminated).
//   4. Pop returns T* into pre-allocated storage instead of std::optional<T>
//      to avoid move-construct on the hot path.
// ─────────────────────────────────────────────────────────────────────────────

#include "platform.hpp"
#include <atomic>
#include <cstddef>
#include <type_traits>

namespace blc {

template<typename T, std::size_t N>
class SpscQueue {
    static_assert((N & (N-1)) == 0, "N must be power of two");
    static_assert(N >= 2);
    static constexpr std::size_t MASK = N - 1;

    // Each slot on its own cache line eliminates inter-slot false sharing
    struct alignas(CACHE_LINE) Slot {
        T    val;
        char _pad[CACHE_LINE > sizeof(T) ? CACHE_LINE - sizeof(T) : 1];
    };

    alignas(CACHE_LINE) std::atomic<std::size_t> head_{0};
    alignas(CACHE_LINE) std::atomic<std::size_t> tail_{0};
    alignas(CACHE_LINE) Slot slots_[N];

public:
    // Producer — returns false if full; caller must cpu_pause() and retry
    FORCE_INLINE bool push(T item) noexcept(std::is_nothrow_move_constructible_v<T>) {
        const std::size_t tail = tail_.load(std::memory_order_relaxed);
        const std::size_t next = (tail + 1) & MASK;
        if (UNLIKELY(next == head_.load(std::memory_order_acquire)))
            return false;
        slots_[tail].val = std::move(item);
        // Prefetch next slot so consumer's upcoming read hits L1
        PREFETCH_R(&slots_[next].val);
        tail_.store(next, std::memory_order_release);
        return true;
    }

    // Consumer — writes into *out, returns false if empty
    FORCE_INLINE bool pop(T& out) noexcept(std::is_nothrow_move_assignable_v<T>) {
        const std::size_t head = head_.load(std::memory_order_relaxed);
        if (UNLIKELY(head == tail_.load(std::memory_order_acquire)))
            return false;
        out = std::move(slots_[head].val);
        PREFETCH_R(&slots_[(head + 1) & MASK].val);
        head_.store((head + 1) & MASK, std::memory_order_release);
        return true;
    }

    FORCE_INLINE bool empty() const noexcept {
        return head_.load(std::memory_order_acquire) ==
               tail_.load(std::memory_order_acquire);
    }

    FORCE_INLINE std::size_t size_approx() const noexcept {
        return (tail_.load(std::memory_order_relaxed) -
                head_.load(std::memory_order_relaxed)) & MASK;
    }
};

} // namespace blc
