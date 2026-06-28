#pragma once
// ─────────────────────────────────────────────────────────────────────────────
// binance_client.hpp  ─  WsClient, Processor, CaptureApp declarations.
//                        HFT edition.
// ─────────────────────────────────────────────────────────────────────────────
#include "events.hpp"
#include "spsc_queue.hpp"
#include "order_book.hpp"
#include "fast_io.hpp"
#include "thread_utils.hpp"
#include "file_writer.hpp"
#include "pool_allocator.hpp"

#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <boost/beast/http.hpp>

#include <atomic>
#include <cctype>
#include <iostream>
#include <memory>
#include <string>
#include <array>
#include <thread>
#include <functional>
#include <vector>

namespace blc {

namespace beast     = boost::beast;
namespace http      = beast::http;
namespace websocket = beast::websocket;
namespace net       = boost::asio;
namespace ssl       = boost::asio::ssl;
using tcp           = net::ip::tcp;

// ── URL helpers ───────────────────────────────────────────────────────────────
// MAX_STREAM_PATH_BYTES: Binance rejects WS paths beyond ~4 KB.
// With MAX_SYMBOLS=16 and ~40 bytes per symbol's three streams, the worst case
// is 16 × 3 × ~20 = ~960 bytes — well within limit. Guard is a safety net.
inline constexpr std::size_t MAX_STREAM_PATH_BYTES = 4096;

inline std::string ws_host(Venue v)  { return v==Venue::spot ? "stream.binance.com" : "fstream.binance.com"; }
inline std::string ws_port(Venue v)  { return v==Venue::spot ? "9443" : "443"; }
inline std::string rest_host(Venue v){ return v==Venue::spot ? "api.binance.com"    : "fapi.binance.com"; }
inline std::string rest_snapshot_path(Venue v, const std::string& sym) {
    return v==Venue::spot ? "/api/v3/depth?symbol="+sym+"&limit=1000"
                          : "/fapi/v1/depth?symbol="+sym+"&limit=1000";
}
inline std::string build_stream_path(const std::vector<std::string>& syms, Venue) {
    std::string p; bool first = true;
    for (auto& s : syms) {
        std::string sl; for (char c : s) sl += (char)std::tolower(c);
        if (!first) p += '/';
        p += sl+"@depth@100ms/"+sl+"@depth5@100ms/"+sl+"@trade";
        first = false;
    }
    if (p.size() > MAX_STREAM_PATH_BYTES) {
        std::cerr << "[config] WARN: stream path length " << p.size()
                  << " exceeds MAX_STREAM_PATH_BYTES=" << MAX_STREAM_PATH_BYTES
                  << "; reduce symbol count to avoid Binance rejection\n";
    }
    return p;
}

// SPSC queue carries raw MsgFrame POINTERS (pooled, zero-copy)
using FrameQueue = SpscQueue<MsgFrame*, 65536>;

// ── WsClient ─────────────────────────────────────────────────────────────────
class WsClient : public std::enable_shared_from_this<WsClient> {
public:
    WsClient(net::io_context& ioc, ssl::context& ssl_ctx,
             std::string host, std::string port, std::string path,
             Venue venue, uint32_t shard_id,
             FrameQueue& queue,
             std::atomic<bool>& stop,
             Metrics& metrics);

    void start();
    void stop_client();

    // Pool must be provided by the owner (CaptureApp)
    // WsClient borrows frames from it
    void set_pool(SlabPool<MsgFrame, 1024>* pool) noexcept { pool_ = pool; }

private:
    void connect();
    void on_resolve(beast::error_code, tcp::resolver::results_type);
    void on_connect(beast::error_code);
    void on_ssl_handshake(beast::error_code);
    void on_ws_handshake(beast::error_code);
    void do_read();
    void on_read(beast::error_code, std::size_t);
    void schedule_reconnect();

    net::io_context&  ioc_;
    ssl::context&     ssl_ctx_;
    tcp::resolver     resolver_;
    std::string       host_, port_, path_;
    Venue             venue_;
    uint32_t          shard_id_;
    FrameQueue&       queue_;
    std::atomic<bool>& stop_;
    Metrics&          metrics_;
    net::steady_timer retry_timer_;
    SlabPool<MsgFrame, 1024>* pool_{nullptr};

    using WsStream = websocket::stream<beast::ssl_stream<beast::tcp_stream>>;
    std::unique_ptr<WsStream> ws_;
    beast::flat_buffer        rbuf_;

    uint64_t conn_epoch_{0};
    uint64_t conn_seq_{0};
    unsigned long backoff_ms_{1000};
};

// ── Processor ─────────────────────────────────────────────────────────────────
class Processor {
public:
    Processor(const Config& cfg,
              FrameQueue& queue,
              std::atomic<bool>& stop,
              SlabPool<MsgFrame, 1024>& pool,
              std::shared_ptr<FileWriter> snapshot_writer);

    void run();   // blocking — call from dedicated thread
    void flush();
    void seed_snapshot(const std::string& symbol, const Snapshot& snap) noexcept;
    const Metrics& metrics() const noexcept { return metrics_; }
    Metrics& metrics_ref()         noexcept { return metrics_; }

private:
    // Returns true on success; writes into msg
    bool parse_frame(MsgFrame* frame, ParsedMessage& msg) noexcept;
    void process(MsgFrame* frame) noexcept;
    void emit_lob_row(int8_t sym_idx, const ParsedMessage& msg,
                      StreamKind kind, char side) noexcept;
    void trigger_resync(int8_t sym_idx) noexcept;

    struct SymState {
        OrderBook          book;
        RingFileWriter*    market_writer{nullptr}; // owned by mkt_writers_ array
        RingFileWriter*    lob_writer{nullptr}; // owned by lob_writers_ array
        int32_t            inst_id{0};
    };

    const Config&    cfg_;
    FrameQueue&      queue_;
    std::atomic<bool>& stop_;
    SlabPool<MsgFrame, 1024>& pool_;
    std::shared_ptr<FileWriter> snapshot_writer_;

    SymbolTable      sym_table_;
    // Fixed-size arrays indexed by symbol index (no dynamic allocation)
    std::array<SymState, MAX_SYMBOLS>         states_{};
    std::array<RingFileWriter*, MAX_SYMBOLS>  mkt_ring_writers_{};
    std::array<RingFileWriter*, MAX_SYMBOLS>  lob_ring_writers_{};
    std::array<std::unique_ptr<RingFileWriter>, MAX_SYMBOLS> mkt_writer_storage_{};
    std::array<std::unique_ptr<RingFileWriter>, MAX_SYMBOLS> lob_writer_storage_{};

    // Per-thread stack-allocated CSV row builder (reused every row)
    CsvRowBuilder<16384> row_builder_;

    Metrics  metrics_{};
    uint64_t lob_seq_{0};
    int32_t  next_inst_id_{1};
};

// ── REST snapshot fetch ───────────────────────────────────────────────────────
Snapshot fetch_rest_snapshot(ssl::context& ssl_ctx,
                              net::io_context& ioc,
                              Venue venue,
                              const std::string& symbol,
                              const ScaleConfig& scales);

// ── CaptureApp ────────────────────────────────────────────────────────────────
class CaptureApp {
public:
    explicit CaptureApp(Config cfg);
    void run_live();
    void run_replay();

private:
    Config cfg_;
};

} // namespace blc
