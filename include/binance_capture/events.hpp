#pragma once
// ─────────────────────────────────────────────────────────────────────────────
// events.hpp  ─  Shared vocabulary types.  HFT edition.
//
// Key changes vs v2:
//
//  1. DepthLevel array is StackArray<ScaledLevel, 32>  (stack, no heap).
//     Binance depth messages contain at most ~20 changed levels at 100ms.
//     Replacing std::vector eliminates push_back allocations entirely.
//
//  2. MsgFrame uses a fixed char[2048] payload buffer.
//     The frame itself is pooled (SlabPool) so no malloc/free on hot path.
//     2048 covers Binance combined stream messages (~400–1800 bytes).
//
//  3. Timestamp uses clock_gettime(CLOCK_REALTIME) directly (one syscall,
//     no chrono template chain).
//
//  4. ScaleConfig is a plain struct of two int64_t values loaded once and
//     passed by const-ref.  No virtual dispatch, no dynamic lookup.
//
//  5. MAX_SYMBOLS = 16.  Symbol table is a flat array, not unordered_map.
//     Lookup is O(1) by pre-assigned int index (no hash, no bucket probe).
// ─────────────────────────────────────────────────────────────────────────────

#include "platform.hpp"
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <array>
#include <ctime>
#include <vector>

namespace blc {

// ── Constants ─────────────────────────────────────────────────────────────────
inline constexpr int64_t DEFAULT_PRICE_SCALE = 100'000'000LL;
inline constexpr int64_t DEFAULT_QTY_SCALE   = 100'000'000LL;
inline constexpr int     MAX_SYMBOLS         = 16;
inline constexpr int     MAX_LEVELS_PER_MSG  = 32; // Binance max per diff

// ── Enums ─────────────────────────────────────────────────────────────────────
enum class Venue : uint8_t { spot = 0, usdm = 1 };

enum class StreamKind : uint8_t {
    depth_diff = 0,
    depth5     = 1,
    trade      = 2,
    unknown    = 255,
};

FORCE_INLINE constexpr std::string_view venue_str(Venue v) noexcept {
    return v == Venue::spot ? "spot" : "usdm";
}
FORCE_INLINE constexpr std::string_view stream_kind_str(StreamKind k) noexcept {
    switch (k) {
        case StreamKind::depth_diff: return "depth_diff";
        case StreamKind::depth5:     return "depth5";
        case StreamKind::trade:      return "trade";
        default:                     return "unknown";
    }
}
FORCE_INLINE constexpr char stream_kind_char(StreamKind k) noexcept {
    switch (k) {
        case StreamKind::depth_diff: return 'D';
        case StreamKind::depth5:     return 'S';
        case StreamKind::trade:      return 'T';
        default:                     return '?';
    }
}

// ── Timestamp (direct clock_gettime, no chrono overhead) ─────────────────────
struct Timestamp {
    int64_t tsec  = 0;
    int32_t tnsec = 0;
};

FORCE_INLINE Timestamp now_ts() noexcept {
    struct timespec ts{};
    ::clock_gettime(CLOCK_REALTIME, &ts);
    return { ts.tv_sec, static_cast<int32_t>(ts.tv_nsec) };
}

// ── StackArray – fixed-capacity array on the stack, zero heap ─────────────────
template<typename T, int Cap>
struct StackArray {
    T   data[Cap];
    int sz = 0;
    FORCE_INLINE void push(const T& v) noexcept { if (LIKELY(sz < Cap)) data[sz++] = v; }
    FORCE_INLINE void clear() noexcept { sz = 0; }
    FORCE_INLINE int  size() const noexcept { return sz; }
    FORCE_INLINE T*   begin() noexcept { return data; }
    FORCE_INLINE T*   end()   noexcept { return data + sz; }
    FORCE_INLINE const T* begin() const noexcept { return data; }
    FORCE_INLINE const T* end()   const noexcept { return data + sz; }
};

// ── Scaled level (after parse_decimal_scaled) ─────────────────────────────────
struct ScaledLevel {
    int64_t price = 0;
    int64_t qty   = 0;
};

// ── DepthEvent (parsed; all data on stack) ────────────────────────────────────
struct DepthEvent {
    StreamKind kind{StreamKind::unknown};
    uint64_t   first_update_id{0};
    uint64_t   last_update_id{0};
    uint64_t   prev_update_id{0};
    StackArray<ScaledLevel, MAX_LEVELS_PER_MSG> bids;
    StackArray<ScaledLevel, MAX_LEVELS_PER_MSG> asks;
};

// ── REST Snapshot (heap is fine here — infrequent) ───────────────────────────
struct Snapshot {
    uint64_t                 last_update_id{0};
    std::vector<ScaledLevel> bids;
    std::vector<ScaledLevel> asks;
};

// ── MsgFrame – pooled, fixed payload buffer ───────────────────────────────────
// 16384 bytes covers larger Binance combined-stream messages with headroom.
// The frame is acquired from SlabPool, filled by the io thread,
// pushed into the SPSC queue as a pointer, and released by the processor.
static constexpr int FRAME_PAYLOAD_CAP = 16384;

struct MsgFrame {
    char      payload[FRAME_PAYLOAD_CAP]; // raw WebSocket text, NUL-terminated
    int       payload_len{0};
    Timestamp ts;
    uint32_t  shard_id{0};
    uint64_t  conn_epoch{0};
    uint64_t  conn_seq{0};
    Venue     venue{Venue::spot};
};

// ── ParsedMessage – transient, entirely on processor thread stack ─────────────
// payload_json is a std::string_view into rapidjson's StringBuffer
// (valid only for the duration of one process() call).
// We copy it to a char[512] to avoid allocation for the CSV write.
static constexpr int PAYLOAD_JSON_CAP = 8192;

struct ParsedMessage {
    Timestamp   ts;
    Venue       venue{Venue::spot};
    StreamKind  kind{StreamKind::unknown};
    uint32_t    shard_id{0};
    uint64_t    conn_epoch{0};
    uint64_t    conn_seq{0};
    int8_t      symbol_idx{-1};   // index into SymbolTable, -1 = unknown
    char        payload_json[PAYLOAD_JSON_CAP];
    int         payload_json_len{0};
    DepthEvent  depth;
    bool        is_buyer_maker{false};
};

// ── BookTop5 – top-of-book snapshot ──────────────────────────────────────────
struct BookTop5 {
    int64_t bid[5]    = {};
    int64_t bid_sz[5] = {};
    int64_t ask[5]    = {};
    int64_t ask_sz[5] = {};
    int8_t  bid_count = 0;
    int8_t  ask_count = 0;
};

// ── ScaleConfig ───────────────────────────────────────────────────────────────
struct ScaleConfig {
    int64_t price_scale{DEFAULT_PRICE_SCALE};
    int64_t qty_scale{DEFAULT_QTY_SCALE};
};

// ── SymbolTable – flat array, O(1) index lookup ───────────────────────────────
struct SymbolTable {
    std::array<char[16], MAX_SYMBOLS> names{};  // uppercase, NUL-padded
    int count{0};

    // Returns index (0-based) or -1
    FORCE_INLINE int8_t find(std::string_view sym) const noexcept {
        for (int i = 0; i < count; ++i)
            if (strncmp(names[i], sym.data(), sym.size()) == 0 &&
                names[i][sym.size()] == '\0')
                return static_cast<int8_t>(i);
        return -1;
    }

    // Add symbol, returns assigned index
    int8_t add(std::string_view sym) noexcept {
        int8_t idx = find(sym);
        if (idx >= 0) return idx;
        if (count >= MAX_SYMBOLS) return -1;
        std::strncpy(names[count], sym.data(), 15);
        names[count][15] = '\0';
        return static_cast<int8_t>(count++);
    }

    FORCE_INLINE std::string_view name(int8_t idx) const noexcept {
        return std::string_view(names[idx]);
    }
};

// ── Runtime Config ────────────────────────────────────────────────────────────
struct Config {
    Venue                    venue{Venue::spot};
    std::vector<std::string> symbols{"BTCUSDT"};
    std::string              output_dir{"./output"};
    int                      duration_secs{0};
    std::string              replay_csv;
    std::string              snapshot_log;
    ScaleConfig              scales{};
    int                      io_cpu{-1};   // -1 = no affinity pinning
    int                      proc_cpu{-1};
    bool                     rt_sched{false}; // request SCHED_FIFO
};

// ── Metrics – hot counters in a single cache line ────────────────────────────
// All are uint64_t incremented by single thread (processor) — no atomics needed
// on the hot path. Atomics only for the io thread's reconnect counter.
struct Metrics {
    // processor thread (no atomic needed — single writer)
    uint64_t msgs_received{0};
    uint64_t msgs_depth_diff{0};
    uint64_t msgs_depth5{0};
    uint64_t msgs_trade{0};
    uint64_t parse_errors{0};
    uint64_t seq_gaps{0};
    uint64_t resync_count{0};
    uint64_t stale_events{0};
    uint64_t depth5_refreshes{0};
    uint64_t mkt_rows_written{0};
    uint64_t lob_rows_written{0};
    uint64_t frame_oversized{0};  // payload > FRAME_PAYLOAD_CAP

    // io thread writes; processor reads on shutdown (use relaxed atomic)
    alignas(CACHE_LINE)
    uint64_t reconnects{0};
    uint64_t spsc_spins{0};

    // Latency histogram: msg-received-to-csv-written, in 100ns buckets
    // bucket[i] = count of messages with latency in [i*100ns, (i+1)*100ns)
    // 1000 buckets -> 0 to 100us range; final bucket is overflow (> 100us).
    static constexpr int HIST_BUCKET_NS = 100;
    static constexpr int HIST_BUCKETS = 1001;
    uint64_t latency_hist[HIST_BUCKETS]{};

    void record_latency_ns(uint64_t ns) noexcept {
        uint64_t bucket = ns / HIST_BUCKET_NS;
        if (UNLIKELY(bucket >= HIST_BUCKETS - 1)) bucket = HIST_BUCKETS - 1;
        ++latency_hist[bucket];
    }

    void dump() const noexcept;
};

} // namespace blc
