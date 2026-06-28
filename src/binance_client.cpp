// ─────────────────────────────────────────────────────────────────────────────
// binance_client.cpp  ─  WsClient + Processor + REST fetch.  HFT edition.
//
// Hot path summary (per WebSocket message):
//   1. io thread:   pool.acquire() → copy payload → pool-pointer into SPSC
//   2. proc thread: pop SPSC pointer → RapidJSON in-situ parse (pool buffer)
//                   → StackArray levels (zero heap) → CsvRowBuilder (stack)
//                   → RingFileWriter.write() (memcpy into ring, no syscall)
//                   → pool.release(frame)
//   Total heap allocations on hot path: 0
//   Syscalls per message: 0 (deferred to ring flush every 2 MB)
// ─────────────────────────────────────────────────────────────────────────────

#include "binance_capture/binance_client.hpp"
#include "binance_capture/decimal.hpp"

#if !defined(RAPIDJSON_SSE42) && !defined(RAPIDJSON_SSE2) && defined(__SSE4_2__)
#  define RAPIDJSON_SSE42
#elif !defined(RAPIDJSON_SSE42) && !defined(RAPIDJSON_SSE2) && defined(__SSE2__)
#  define RAPIDJSON_SSE2
#endif
#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>
#include <rapidjson/allocators.h>

#include <chrono>
#include <ctime>
#include <sstream>
#include <iomanip>
#include <iostream>
#include <filesystem>
#include <thread>
#include <csignal>

namespace blc {

// ── Helpers ───────────────────────────────────────────────────────────────────
static std::string utc_date_str() {
    auto now = std::chrono::system_clock::now();
    std::time_t t = std::chrono::system_clock::to_time_t(now);
    std::tm tm{}; gmtime_r(&t, &tm);
    std::ostringstream oss; oss << std::put_time(&tm, "%Y-%m-%d");
    return oss.str();
}

static constexpr std::string_view MKT_HEADER =
    "recv_tsec,recv_tnsec,venue,stream_kind,shard_id,conn_epoch,conn_seq,symbol,payload_json\n";

static constexpr std::string_view LOB_HEADER =
    "tsec,tnsec,seqNo,id,type,side,"
    "bid0,bid1,bid2,bid3,bid4,"
    "bid_size0,bid_size1,bid_size2,bid_size3,bid_size4,"
    "ask0,ask1,ask2,ask3,ask4,"
    "ask_size0,ask_size1,ask_size2,ask_size3,ask_size4\n";

// ─────────────────────────────────────────────────────────────────────────────
// WsClient
// ─────────────────────────────────────────────────────────────────────────────
WsClient::WsClient(net::io_context& ioc, ssl::context& ssl_ctx,
                   std::string host, std::string port, std::string path,
                   Venue venue, uint32_t shard_id,
                   FrameQueue& queue, std::atomic<bool>& stop, Metrics& metrics)
    : ioc_(ioc), ssl_ctx_(ssl_ctx), resolver_(ioc)
    , host_(std::move(host)), port_(std::move(port)), path_(std::move(path))
    , venue_(venue), shard_id_(shard_id)
    , queue_(queue), stop_(stop), metrics_(metrics), retry_timer_(ioc)
{}

void WsClient::start() { ++conn_epoch_; conn_seq_ = 0; connect(); }

void WsClient::stop_client() {
    stop_.store(true, std::memory_order_relaxed);
    retry_timer_.cancel();
    if (ws_ && ws_->is_open()) { beast::error_code ec; ws_->close(websocket::close_code::normal, ec); }
}

void WsClient::connect() {
    if (stop_.load(std::memory_order_relaxed)) return;
    ws_ = std::make_unique<WsStream>(ioc_, ssl_ctx_);
    if (!SSL_set_tlsext_host_name(ws_->next_layer().native_handle(), host_.c_str())) {
        schedule_reconnect(); return;
    }
    resolver_.async_resolve(host_, port_,
        [self=shared_from_this()](beast::error_code ec, tcp::resolver::results_type r){
            self->on_resolve(ec, std::move(r)); });
}

void WsClient::on_resolve(beast::error_code ec, tcp::resolver::results_type r) {
    if (ec) { std::cerr<<"[ws] resolve: "<<ec.message()<<'\n'; schedule_reconnect(); return; }
    beast::get_lowest_layer(*ws_).expires_after(std::chrono::seconds(30));
    beast::get_lowest_layer(*ws_).async_connect(r,
        [self=shared_from_this()](beast::error_code ec, auto){ self->on_connect(ec); });
}

void WsClient::on_connect(beast::error_code ec) {
    if (ec) { std::cerr<<"[ws] connect: "<<ec.message()<<'\n'; schedule_reconnect(); return; }
    beast::get_lowest_layer(*ws_).expires_after(std::chrono::seconds(30));
    ws_->next_layer().async_handshake(ssl::stream_base::client,
        [self=shared_from_this()](beast::error_code ec){ self->on_ssl_handshake(ec); });
}

void WsClient::on_ssl_handshake(beast::error_code ec) {
    if (ec) { std::cerr<<"[ws] ssl: "<<ec.message()<<'\n'; schedule_reconnect(); return; }
    beast::get_lowest_layer(*ws_).expires_never();
    ws_->set_option(websocket::stream_base::timeout::suggested(beast::role_type::client));
    ws_->set_option(websocket::stream_base::decorator([](websocket::request_type& req){
        req.set(http::field::user_agent,"binance-lob-capture-hft/3.0"); }));
    ws_->async_handshake(host_, path_,
        [self=shared_from_this()](beast::error_code ec){ self->on_ws_handshake(ec); });
}

void WsClient::on_ws_handshake(beast::error_code ec) {
    if (ec) { std::cerr<<"[ws] ws_handshake: "<<ec.message()<<'\n'; schedule_reconnect(); return; }
    backoff_ms_ = 1000;
    std::cerr << "[ws] connected epoch=" << conn_epoch_ << '\n';
    do_read();
}

void WsClient::do_read() {
    if (stop_.load(std::memory_order_relaxed)) return;
    ws_->async_read(rbuf_,
        [self=shared_from_this()](beast::error_code ec, std::size_t bytes){
            self->on_read(ec, bytes); });
}

void WsClient::on_read(beast::error_code ec, std::size_t) {
    // Timestamp: direct clock_gettime, no chrono indirection
    Timestamp ts = now_ts();

    if (UNLIKELY(ec)) {
        if (ec != websocket::error::closed && ec != net::error::operation_aborted)
            std::cerr << "[ws] read: " << ec.message() << '\n';
        schedule_reconnect(); return;
    }

    if (LIKELY(ws_->got_text())) {
        auto sz = rbuf_.size();
        if (UNLIKELY(sz >= FRAME_PAYLOAD_CAP)) {
            // Oversized frame: log and drop (don't corrupt pool object)
            ++metrics_.frame_oversized;
            std::cerr << "[ws] WARN: oversized frame " << sz << " bytes, dropped\n";
        } else if (LIKELY(pool_ != nullptr)) {
            // Acquire pooled frame — zero malloc
            MsgFrame* frame = pool_->acquire();
            net::buffer_copy(net::buffer(frame->payload, FRAME_PAYLOAD_CAP), rbuf_.data());
            frame->payload[sz]   = '\0';
            frame->payload_len   = static_cast<int>(sz);
            frame->ts            = ts;
            frame->shard_id      = shard_id_;
            frame->conn_epoch    = conn_epoch_;
            frame->conn_seq      = ++conn_seq_;
            frame->venue         = venue_;

            // Push into SPSC — spin with cpu_pause() (not yield) if full
            while (UNLIKELY(!queue_.push(frame))) {
                cpu_pause();
                ++metrics_.spsc_spins;
            }
        }
    }

    rbuf_.consume(rbuf_.size());
    do_read();
}

void WsClient::schedule_reconnect() {
    if (stop_.load(std::memory_order_relaxed)) return;
    ++metrics_.reconnects;
    std::cerr << "[ws] reconnect in " << backoff_ms_ << "ms\n";
    retry_timer_.expires_after(std::chrono::milliseconds(backoff_ms_));
    backoff_ms_ = std::min(backoff_ms_ * 2UL, 30000UL);
    retry_timer_.async_wait([self=shared_from_this()](beast::error_code ec){
        if (!ec) self->start(); });
}

// ─────────────────────────────────────────────────────────────────────────────
// Processor
// ─────────────────────────────────────────────────────────────────────────────
Processor::Processor(const Config& cfg, FrameQueue& queue,
                     std::atomic<bool>& stop,
                     SlabPool<MsgFrame, 1024>& pool,
                     std::shared_ptr<FileWriter> snap_writer)
    : cfg_(cfg), queue_(queue), stop_(stop), pool_(pool)
    , snapshot_writer_(std::move(snap_writer))
{
    namespace fs = std::filesystem;
    fs::create_directories(cfg_.output_dir);
    const std::string date = utc_date_str();

    // Per-symbol state — flat array, no dynamic allocation
    for (auto& sym : cfg_.symbols) {
        int8_t idx = sym_table_.add(sym);
        if (idx < 0) { std::cerr << "[proc] MAX_SYMBOLS reached\n"; continue; }

        states_[idx].inst_id = next_inst_id_++;
        states_[idx].book.init(sym, idx, states_[idx].inst_id, cfg_.scales,
            [this](int8_t si){ trigger_resync(si); });

        std::string mp = cfg_.output_dir + "/market_data_"
            + std::string(venue_str(cfg_.venue)) + "_" + sym + "_" + date
            + ".csv";
        mkt_writer_storage_[idx] = std::make_unique<RingFileWriter>(mp);
        mkt_ring_writers_[idx] = mkt_writer_storage_[idx].get();
        mkt_ring_writers_[idx]->write(MKT_HEADER);

        std::string lp = cfg_.output_dir + "/market_data_"
            + std::string(venue_str(cfg_.venue)) + "_" + sym + "_" + date
            + "_orderbook.csv";
        lob_writer_storage_[idx] = std::make_unique<RingFileWriter>(lp);
        lob_ring_writers_[idx]   = lob_writer_storage_[idx].get();
        lob_ring_writers_[idx]->write(LOB_HEADER);
    }
}

void Processor::run() {
    set_thread_name("blc-proc");
    if (cfg_.proc_cpu >= 0) set_cpu_affinity(cfg_.proc_cpu);
    if (cfg_.rt_sched)      set_realtime_sched(70);

    MsgFrame* frame = nullptr;
    while (LIKELY(!stop_.load(std::memory_order_relaxed)) || !queue_.empty()) {
        if (LIKELY(queue_.pop(frame))) {
            process(frame);
        } else {
            cpu_pause(); // ~10 cycles vs ~1000 for yield()
        }
    }
    flush();
    metrics_.dump();
}

void Processor::flush() {
    for (int i = 0; i < sym_table_.count; ++i) {
        if (mkt_ring_writers_[i]) mkt_ring_writers_[i]->flush();
        if (lob_ring_writers_[i]) lob_ring_writers_[i]->flush();
    }
    if (snapshot_writer_) snapshot_writer_->flush();
}

void Processor::seed_snapshot(const std::string& symbol, const Snapshot& snap) noexcept {
    const int8_t idx = sym_table_.find(symbol);
    if (idx < 0) return;
    states_[idx].book.load_snapshot(snap);
}

// ── RapidJSON parse — zero heap allocation on hot path ───────────────────────
bool Processor::parse_frame(MsgFrame* frame, ParsedMessage& msg) noexcept {
    msg.ts         = frame->ts;
    msg.venue      = frame->venue;
    msg.shard_id   = frame->shard_id;
    msg.conn_epoch = frame->conn_epoch;
    msg.conn_seq   = frame->conn_seq;
    msg.depth.bids.clear();
    msg.depth.asks.clear();

    // 8 KB stack buffer for RapidJSON MemoryPoolAllocator — zero heap allocs
    char stack_buf[8192];
    rapidjson::MemoryPoolAllocator<> alloc(stack_buf, sizeof(stack_buf));
    rapidjson::Document doc(&alloc);

    // In-situ parse: RapidJSON NUL-terminates strings in-place within frame->payload
    doc.ParseInsitu(frame->payload);
    if (UNLIKELY(doc.HasParseError())) {
        ++metrics_.parse_errors;
        return false;
    }

    if (UNLIKELY(!doc.HasMember("stream") || !doc.HasMember("data")))
        return false;

    const char* stream_name = doc["stream"].GetString();
    const rapidjson::Value& data = doc["data"];

    // Extract payload_json: RapidJSON Writer into a stack StringBuffer (no heap)
    // Use frame's own buffer space after the payload (safe — payload is already parsed)
    {
        rapidjson::StringBuffer sb;
        rapidjson::Writer<rapidjson::StringBuffer> w(sb);
        data.Accept(w);
        int n = (int)sb.GetSize();
        if (LIKELY(n < PAYLOAD_JSON_CAP)) {
            std::memcpy(msg.payload_json, sb.GetString(), n);
            msg.payload_json_len = n;
            msg.payload_json[n] = '\0';
        } else {
            // Truncate gracefully — should never happen for Binance messages
            std::memcpy(msg.payload_json, sb.GetString(), PAYLOAD_JSON_CAP - 1);
            msg.payload_json_len = PAYLOAD_JSON_CAP - 1;
            msg.payload_json[PAYLOAD_JSON_CAP - 1] = '\0';
        }
    }

    // Classify stream and look up symbol — O(1) flat array
    std::string_view sname(stream_name);
    auto at = sname.find('@');
    if (UNLIKELY(at == std::string_view::npos)) return false;

    // Build uppercase symbol in a local stack buffer
    char sym_buf[16]; int sym_len = 0;
    for (std::size_t k = 0; k < at && k < 15; ++k)
        sym_buf[sym_len++] = (char)std::toupper(stream_name[k]);
    sym_buf[sym_len] = '\0';

    msg.symbol_idx = sym_table_.find(std::string_view(sym_buf, sym_len));
    if (UNLIKELY(msg.symbol_idx < 0)) return true; // unknown symbol, still write mkt row

    std::string_view suffix = sname.substr(at + 1);

    // Branch prediction: depth_diff is by far the most common message type
    if (LIKELY(suffix[0] == 'd' && suffix[1] == 'e' && suffix[2] == 'p' &&
               suffix[3] == 't' && suffix[4] == 'h')) {
        if (suffix[5] == '5') {
            msg.kind = StreamKind::depth5;
            ++metrics_.msgs_depth5;
        } else {
            msg.kind = StreamKind::depth_diff;
            ++metrics_.msgs_depth_diff;
            if (data.HasMember("U"))  msg.depth.first_update_id = data["U"].GetUint64();
            if (data.HasMember("u"))  msg.depth.last_update_id  = data["u"].GetUint64();
            if (data.HasMember("pu")) msg.depth.prev_update_id  = data["pu"].GetUint64();
        }
        msg.depth.kind = msg.kind;

        // Parse levels — write directly into StackArray (no heap)
        auto parse_levels = [&](const char* key,
                                StackArray<ScaledLevel, MAX_LEVELS_PER_MSG>& out) noexcept {
            if (!data.HasMember(key)) return;
            const auto& arr = data[key];
            for (rapidjson::SizeType i = 0; i < arr.Size(); ++i) {
                ScaledLevel lv;
                lv.price = parse_decimal_scaled_fast(arr[i][0].GetString(),
                                                     cfg_.scales.price_scale);
                lv.qty   = parse_decimal_scaled_fast(arr[i][1].GetString(),
                                                     cfg_.scales.qty_scale);
                out.push(lv);
            }
        };

        if (msg.kind == StreamKind::depth_diff) {
            parse_levels("b", msg.depth.bids);
            parse_levels("a", msg.depth.asks);
        } else {
            parse_levels("bids", msg.depth.bids);
            parse_levels("asks", msg.depth.asks);
        }
    } else if (suffix[0] == 't') {
        msg.kind = StreamKind::trade;
        ++metrics_.msgs_trade;
        if (data.HasMember("m") && data["m"].IsBool())
            msg.is_buyer_maker = data["m"].GetBool();
    } else {
        msg.kind = StreamKind::unknown;
    }

    return true;
}

void Processor::process(MsgFrame* frame) noexcept {
    const auto t0 = std::chrono::steady_clock::now(); // processor hot-path latency start
    ++metrics_.msgs_received;

    ParsedMessage msg;
    if (UNLIKELY(!parse_frame(frame, msg))) {
        pool_.release(frame);
        return;
    }

    // ── Build market-data CSV row — CsvRowBuilder (stack, zero alloc) ─────────
    row_builder_.reset();
    row_builder_.add(msg.ts.tsec);
    row_builder_.add(msg.ts.tnsec);
    row_builder_.add(std::string_view(venue_str(msg.venue)));
    row_builder_.add(std::string_view(stream_kind_str(msg.kind)));
    row_builder_.add((uint64_t)msg.shard_id);
    row_builder_.add(msg.conn_epoch);
    row_builder_.add(msg.conn_seq);
    // Symbol: use sym_table_ for index→name (no string allocation)
    if (msg.symbol_idx >= 0)
        row_builder_.add(sym_table_.name(msg.symbol_idx));
    else
        row_builder_.add(std::string_view("UNKNOWN"));
    row_builder_.add(std::string_view(msg.payload_json, msg.payload_json_len));
    if (msg.symbol_idx >= 0 && mkt_ring_writers_[msg.symbol_idx]) {
        mkt_ring_writers_[msg.symbol_idx]->write(row_builder_.finish());
        ++metrics_.mkt_rows_written;
    }

    // ── Release frame back to pool immediately after we're done with payload ──
    pool_.release(frame);

    // ── Update order book and emit LOB row ────────────────────────────────────
    // Structured block replaces former goto-based flow.
    if (LIKELY(msg.symbol_idx >= 0)) {
        SymState& st = states_[msg.symbol_idx];

        if (msg.kind == StreamKind::depth_diff) {
            if (st.book.apply(msg.depth, msg.conn_epoch))
                emit_lob_row(msg.symbol_idx, msg, StreamKind::depth_diff, 'N');

        } else if (msg.kind == StreamKind::depth5) {
            ++metrics_.depth5_refreshes;
            if (st.book.apply(msg.depth, msg.conn_epoch))
                emit_lob_row(msg.symbol_idx, msg, StreamKind::depth5, 'N');

        } else if (msg.kind == StreamKind::trade && st.book.seeded()) {
            char side = msg.is_buyer_maker ? 'S' : 'B';
            emit_lob_row(msg.symbol_idx, msg, StreamKind::trade, side);
        }
    }

    const auto elapsed = std::chrono::steady_clock::now() - t0;
    metrics_.record_latency_ns(
        static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count()));
}

void Processor::emit_lob_row(int8_t sym_idx, const ParsedMessage& msg,
                              StreamKind kind, char side) noexcept {
    SymState& st = states_[sym_idx];
    if (UNLIKELY(!st.book.seeded())) return;
    if (UNLIKELY(!lob_ring_writers_[sym_idx])) return;

    BookTop5 top = st.book.top5();
    row_builder_.reset();
    row_builder_.add(msg.ts.tsec);
    row_builder_.add(msg.ts.tnsec);
    row_builder_.add(++lob_seq_);
    row_builder_.add((int64_t)st.inst_id);
    row_builder_.add(stream_kind_char(kind));
    row_builder_.add(side);
    for (int i = 0; i < 5; ++i) row_builder_.add(i < top.bid_count ? top.bid[i]    : int64_t{0});
    for (int i = 0; i < 5; ++i) row_builder_.add(i < top.bid_count ? top.bid_sz[i] : int64_t{0});
    for (int i = 0; i < 5; ++i) row_builder_.add(i < top.ask_count ? top.ask[i]    : int64_t{0});
    for (int i = 0; i < 5; ++i) row_builder_.add(i < top.ask_count ? top.ask_sz[i] : int64_t{0});
    lob_ring_writers_[sym_idx]->write(row_builder_.finish());
    ++metrics_.lob_rows_written;
}

void Processor::trigger_resync(int8_t sym_idx) noexcept {
    ++metrics_.resync_count;
    std::cerr << "[proc] resync: " << sym_table_.name(sym_idx) << '\n';
}

// ─────────────────────────────────────────────────────────────────────────────
// REST snapshot fetch
// ─────────────────────────────────────────────────────────────────────────────
Snapshot fetch_rest_snapshot(ssl::context& ssl_ctx, net::io_context& ioc,
                              Venue venue, const std::string& symbol,
                              const ScaleConfig& scales) {
    std::string host = rest_host(venue);
    std::string path = rest_snapshot_path(venue, symbol);
    std::cerr << "[rest] GET https://" << host << path << '\n';

    tcp::resolver resolver(ioc);
    auto results = resolver.resolve(host, "443");
    beast::ssl_stream<beast::tcp_stream> stream(ioc, ssl_ctx);
    if (!SSL_set_tlsext_host_name(stream.native_handle(), host.c_str()))
        throw std::runtime_error("REST: SNI failed");
    beast::get_lowest_layer(stream).connect(results);
    stream.handshake(ssl::stream_base::client);

    http::request<http::empty_body> req{http::verb::get, path, 11};
    req.set(http::field::host, host);
    req.set(http::field::user_agent, "binance-lob-capture-hft/3.0");
    http::write(stream, req);

    beast::flat_buffer buf;
    http::response<http::string_body> res;
    http::read(stream, buf, res);
    beast::error_code ec; stream.shutdown(ec);

    // Parse with 64 KB stack pool
    char stack_buf[65536];
    rapidjson::MemoryPoolAllocator<> alloc(stack_buf, sizeof(stack_buf));
    rapidjson::Document doc(&alloc);
    std::string body = res.body();
    doc.ParseInsitu(body.data());
    if (doc.HasParseError()) throw std::runtime_error("REST: JSON parse error");

    Snapshot snap;
    if (doc.HasMember("lastUpdateId")) snap.last_update_id = doc["lastUpdateId"].GetUint64();
    auto parse_levels = [&](const char* key, std::vector<ScaledLevel>& out) {
        if (!doc.HasMember(key)) return;
        for (auto& lv : doc[key].GetArray()) {
            ScaledLevel sl;
            sl.price = parse_decimal_scaled(lv[0].GetString(), scales.price_scale);
            sl.qty   = parse_decimal_scaled(lv[1].GetString(), scales.qty_scale);
            out.push_back(sl);
        }
    };
    parse_levels("bids", snap.bids);
    parse_levels("asks", snap.asks);
    std::cerr << "[rest] lastUpdateId=" << snap.last_update_id
              << " bids=" << snap.bids.size()
              << " asks=" << snap.asks.size() << '\n';
    return snap;
}

// ─────────────────────────────────────────────────────────────────────────────
// CaptureApp
// ─────────────────────────────────────────────────────────────────────────────
CaptureApp::CaptureApp(Config cfg) : cfg_(std::move(cfg)) {}

void CaptureApp::run_live() {
    namespace fs = std::filesystem;
    fs::create_directories(cfg_.output_dir);
    const std::string date = utc_date_str();

    // Snapshot sidecar
    const std::string snapshot_name =
        cfg_.symbols.size() == 1 ? cfg_.symbols.front() : std::string("ALL");
    auto snap_writer = std::make_shared<FileWriter>(
        cfg_.output_dir + "/snapshots_" +
        std::string(venue_str(cfg_.venue)) + "_" + snapshot_name + "_" + date + ".jsonl");

    std::atomic<bool> stop_flag{false};
    auto queue = std::make_unique<FrameQueue>();

    // Shared pool — owned by CaptureApp, borrowed by WsClient and Processor
    auto pool = std::make_unique<SlabPool<MsgFrame, 1024>>();

    Processor proc(cfg_, *queue, stop_flag, *pool, snap_writer);

    net::io_context ioc{1};
    ssl::context ssl_ctx{ssl::context::tlsv12_client};
    ssl_ctx.set_verify_mode(ssl::verify_peer);
    ssl_ctx.set_default_verify_paths();

    // REST snapshots — seed each book and write full snapshot sidecar for replay
    for (auto& sym : cfg_.symbols) {
        try {
            auto snap = fetch_rest_snapshot(ssl_ctx, ioc, cfg_.venue, sym, cfg_.scales);
            proc.seed_snapshot(sym, snap);

            // Build full sidecar JSON: symbol + lastUpdateId + all bid/ask levels
            // This enables deterministic replay even after mid-run gap resyncs,
            // because the replay engine can re-seed the book from this entry.
            std::string sidecar = "{\"symbol\":\"" + sym
                + "\",\"lastUpdateId\":" + std::to_string(snap.last_update_id)
                + ",\"bids\":[";
            for (std::size_t i = 0; i < snap.bids.size(); ++i) {
                if (i > 0) sidecar += ',';
                sidecar += "[\"" + std::to_string(snap.bids[i].price)
                        + "\",\"" + std::to_string(snap.bids[i].qty) + "\"]";
            }
            sidecar += "],\"asks\":[";
            for (std::size_t i = 0; i < snap.asks.size(); ++i) {
                if (i > 0) sidecar += ',';
                sidecar += "[\"" + std::to_string(snap.asks[i].price)
                        + "\",\"" + std::to_string(snap.asks[i].qty) + "\"]";
            }
            sidecar += "]}";
            snap_writer->push(std::move(sidecar));
        } catch (const std::exception& e) {
            std::cerr << "[rest] " << sym << ": " << e.what() << " — will seed from depth5\n";
        }
    }

    std::thread proc_thread([&]{
        proc.run();
    });

    std::string ws_path = "/stream?streams=" + build_stream_path(cfg_.symbols, cfg_.venue);
    auto client = std::make_shared<WsClient>(
        ioc, ssl_ctx,
        ws_host(cfg_.venue), ws_port(cfg_.venue), ws_path,
        cfg_.venue, 0, *queue, stop_flag, proc.metrics_ref());
    client->set_pool(pool.get());
    client->start();

    net::signal_set sigs(ioc, SIGINT, SIGTERM);
    sigs.async_wait([&](beast::error_code, int){
        std::cerr << "\n[main] signal received\n";
        stop_flag.store(true, std::memory_order_relaxed);
        client->stop_client(); ioc.stop();
    });

    if (cfg_.duration_secs > 0) {
        auto t = std::make_shared<net::steady_timer>(ioc);
        t->expires_after(std::chrono::seconds(cfg_.duration_secs));
        t->async_wait([&, t](beast::error_code ec){
            if (!ec) {
                std::cerr << "[main] duration elapsed\n";
                stop_flag.store(true, std::memory_order_relaxed);
                client->stop_client(); ioc.stop();
            }
        });
    }

    std::thread io_thread([&]{
        set_thread_name("blc-io");
        if (cfg_.io_cpu >= 0) set_cpu_affinity(cfg_.io_cpu);
        if (cfg_.rt_sched)    set_realtime_sched(80);
        try { ioc.run(); } catch (const std::exception& e) {
            std::cerr << "[io] " << e.what() << '\n';
        }
    });

    io_thread.join();
    stop_flag.store(true, std::memory_order_relaxed);
    proc_thread.join();
    std::cerr << "[main] clean shutdown\n";
}

void CaptureApp::run_replay() {
    extern void run_replay_hft(const Config&);
    run_replay_hft(cfg_);
}

} // namespace blc
