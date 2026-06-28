// replay.cpp  ─  Replay market_data CSV → regenerate orderbook CSV.  HFT edition.
//
// Snapshot sidecar format (enriched v3):
//   Each line is a JSON object:
//   {"symbol":"BTCUSDT","lastUpdateId":12345,
//    "bids":[["<price_int64>","<qty_int64>"],...],
//    "asks":[["<price_int64>","<qty_int64>"],...]}
//
//   Prices and quantities in the sidecar are already scaled int64 strings
//   (written by CaptureApp::run_live() after fetch_rest_snapshot()).
//   This allows the replay engine to seed books exactly, including after
//   a mid-run gap/resync — making replay output deterministic.
//
// Gap/resync replay:
//   When conn_epoch changes between consecutive market CSV rows, the replay
//   engine resets and re-seeds the affected book from the sidecar, then
//   replays buffered diffs — mirroring the live path exactly.
#include "binance_capture/binance_client.hpp"
#include "binance_capture/decimal.hpp"
#include "binance_capture/fast_io.hpp"

#if !defined(RAPIDJSON_SSE42) && !defined(RAPIDJSON_SSE2) && defined(__SSE4_2__)
#  define RAPIDJSON_SSE42
#elif !defined(RAPIDJSON_SSE42) && !defined(RAPIDJSON_SSE2) && defined(__SSE2__)
#  define RAPIDJSON_SSE2
#endif
#include <rapidjson/document.h>
#include <rapidjson/allocators.h>

#include <fstream>
#include <iostream>
#include <filesystem>
#include <array>
#include <chrono>
#include <ctime>
#include <iomanip>
#include <sstream>

namespace blc {

static std::string utc_date_replay() {
    auto now = std::chrono::system_clock::now();
    std::time_t t = std::chrono::system_clock::to_time_t(now);
    std::tm tm{}; gmtime_r(&t, &tm);
    std::ostringstream oss; oss << std::put_time(&tm, "%Y-%m-%d");
    return oss.str();
}

// RFC-4180 field tokenizer (same as v2)
static std::vector<std::string> csv_split(const std::string& line) {
    std::vector<std::string> fields;
    std::string field;
    bool in_q = false;
    for (std::size_t i = 0; i < line.size(); ++i) {
        char c = line[i];
        if (in_q) {
            if (c=='"'){ if(i+1<line.size()&&line[i+1]=='"'){field+='"';++i;}else in_q=false; }
            else field+=c;
        } else {
            if (c=='"') in_q=true;
            else if (c==','){fields.push_back(field);field.clear();}
            else field+=c;
        }
    }
    fields.push_back(field); return fields;
}

enum MktCol:int{COL_TSEC=0,COL_TNSEC=1,COL_VENUE=2,COL_KIND=3,
                COL_SHARD=4,COL_EPOCH=5,COL_SEQ=6,COL_SYM=7,COL_PAYLOAD=8};

static constexpr std::string_view LOB_HDR =
    "tsec,tnsec,seqNo,id,type,side,"
    "bid0,bid1,bid2,bid3,bid4,"
    "bid_size0,bid_size1,bid_size2,bid_size3,bid_size4,"
    "ask0,ask1,ask2,ask3,ask4,"
    "ask_size0,ask_size1,ask_size2,ask_size3,ask_size4\n";

void run_replay_hft(const Config& cfg) {
    namespace fs = std::filesystem;
    fs::create_directories(cfg.output_dir);
    const std::string date = utc_date_replay();

    struct SymRep {
        OrderBook                        book;
        std::unique_ptr<RingFileWriter>  writer;
        int32_t                          inst_id{0};
        // Full snapshot for re-seeding after gap resyncs
        Snapshot                         snapshot;
        bool                             has_snapshot{false};
        uint64_t                         last_epoch{0};
    };

    SymbolTable              sym_table;
    std::array<SymRep, MAX_SYMBOLS> states{};
    int32_t  next_id = 1;
    uint64_t lob_seq = 0, row_num = 0, parse_errors = 0, resyncs = 0;
    CsvRowBuilder<16384> rb;

    // ── Load enriched snapshot sidecar ────────────────────────────────────────
    // Sidecar stores pre-scaled int64 prices/qtys as strings.
    // We use stoll() directly — no decimal parsing needed for replay.
    if (!cfg.snapshot_log.empty()) {
        std::ifstream slog(cfg.snapshot_log);
        std::string line;
        while (std::getline(slog, line)) {
            if (line.empty()) continue;
            char buf[1 << 17]; // 128 KB — large enough for 1000-level book JSON
            std::size_t copy_len = std::min(line.size(), sizeof(buf) - 1);
            std::memcpy(buf, line.data(), copy_len);
            buf[copy_len] = '\0';
            char sb[1 << 17];
            rapidjson::MemoryPoolAllocator<> al(sb, sizeof(sb));
            rapidjson::Document doc(&al);
            doc.ParseInsitu(buf);
            if (doc.HasParseError() || !doc.HasMember("symbol")) continue;

            std::string sym = doc["symbol"].GetString();
            int8_t idx = sym_table.add(sym);
            if (idx < 0) continue;

            Snapshot& snap = states[idx].snapshot;
            snap = Snapshot{};
            if (doc.HasMember("lastUpdateId"))
                snap.last_update_id = doc["lastUpdateId"].GetUint64();

            // Enriched sidecar: bids/asks are pre-scaled int64 strings
            auto load_levels = [&](const char* key, std::vector<ScaledLevel>& out) {
                if (!doc.HasMember(key)) return;
                for (auto& lv : doc[key].GetArray()) {
                    ScaledLevel sl;
                    sl.price = std::stoll(lv[0].GetString());
                    sl.qty   = std::stoll(lv[1].GetString());
                    out.push_back(sl);
                }
            };
            load_levels("bids", snap.bids);
            load_levels("asks", snap.asks);
            states[idx].has_snapshot = true;

            // Initialise book and seed it
            states[idx].inst_id = next_id++;
            states[idx].book.init(sym, idx, states[idx].inst_id, cfg.scales);
            states[idx].book.load_snapshot(snap);

            std::string path = cfg.output_dir + "/replay_"
                + std::string(venue_str(cfg.venue)) + "_" + sym + "_" + date + "_orderbook.csv";
            states[idx].writer = std::make_unique<RingFileWriter>(path);
            states[idx].writer->write(LOB_HDR);
        }
    }

    std::ifstream in(cfg.replay_csv);
    if (!in.is_open()) { std::cerr << "[replay] cannot open: " << cfg.replay_csv << '\n'; return; }
    std::string line; std::getline(in, line); // skip header

    while (std::getline(in, line)) {
        ++row_num;
        if (line.empty()) continue;
        auto fields = csv_split(line);
        if ((int)fields.size() <= COL_PAYLOAD) { ++parse_errors; continue; }

        Timestamp ts{std::stoll(fields[COL_TSEC]), std::stoi(fields[COL_TNSEC])};
        uint64_t conn_epoch = std::stoull(fields[COL_EPOCH]);
        const std::string& sym = fields[COL_SYM];
        const std::string& kind_s = fields[COL_KIND];
        std::string& payload = fields[COL_PAYLOAD];

        StreamKind kind = StreamKind::unknown;
        if (kind_s=="depth_diff") kind=StreamKind::depth_diff;
        else if (kind_s=="depth5") kind=StreamKind::depth5;
        else if (kind_s=="trade")  kind=StreamKind::trade;

        int8_t idx = sym_table.find(sym);
        if (idx < 0) {
            idx = sym_table.add(sym);
            if (idx < 0) continue;
            states[idx].inst_id = next_id++;
            states[idx].book.init(sym, idx, states[idx].inst_id, cfg.scales);
            std::string path = cfg.output_dir + "/replay_"
                + std::string(venue_str(cfg.venue)) + "_" + sym + "_" + date + "_orderbook.csv";
            states[idx].writer = std::make_unique<RingFileWriter>(path);
            states[idx].writer->write(LOB_HDR);
        }

        // ── Gap/resync detection: conn_epoch changed → re-seed from snapshot ──
        // This mirrors the live path: reset_epoch() is called in OrderBook when
        // conn_epoch changes. Here we reload the full snapshot so replay is
        // deterministic even when the original run had a WebSocket reconnect.
        if (conn_epoch != states[idx].last_epoch && states[idx].last_epoch != 0) {
            ++resyncs;
            std::cerr << "[replay] resync: sym=" << sym
                      << " old_epoch=" << states[idx].last_epoch
                      << " new_epoch=" << conn_epoch << '\n';
            states[idx].book.init(sym, idx, states[idx].inst_id, cfg.scales);
            if (states[idx].has_snapshot)
                states[idx].book.load_snapshot(states[idx].snapshot);
        }
        states[idx].last_epoch = conn_epoch;

        // Parse payload with RapidJSON + stack pool
        char stack_buf[8192];
        rapidjson::MemoryPoolAllocator<> alloc(stack_buf, sizeof(stack_buf));
        rapidjson::Document data(&alloc);
        data.ParseInsitu(payload.data());
        if (data.HasParseError()) { ++parse_errors; continue; }

        DepthEvent ev; ev.kind = kind;
        char side = 'N';

        auto pl = [&](const char* k, StackArray<ScaledLevel,MAX_LEVELS_PER_MSG>& out){
            if (!data.HasMember(k)) return;
            for (auto& lv : data[k].GetArray()) {
                ScaledLevel sl;
                sl.price = parse_decimal_scaled_fast(lv[0].GetString(), cfg.scales.price_scale);
                sl.qty   = parse_decimal_scaled_fast(lv[1].GetString(), cfg.scales.qty_scale);
                out.push(sl);
            }
        };

        if (kind==StreamKind::depth_diff) {
            if (data.HasMember("U")) ev.first_update_id=data["U"].GetUint64();
            if (data.HasMember("u")) ev.last_update_id =data["u"].GetUint64();
            if (data.HasMember("pu"))ev.prev_update_id =data["pu"].GetUint64();
            pl("b",ev.bids); pl("a",ev.asks);
            states[idx].book.apply(ev, conn_epoch);
        } else if (kind==StreamKind::depth5) {
            pl("bids",ev.bids); pl("asks",ev.asks);
            states[idx].book.apply(ev, conn_epoch);
        } else if (kind==StreamKind::trade) {
            if (data.HasMember("m")&&data["m"].IsBool())
                side = data["m"].GetBool() ? 'S' : 'B';
        }

        if (!states[idx].book.seeded()) continue;
        BookTop5 top = states[idx].book.top5();
        rb.reset();
        rb.add(ts.tsec); rb.add(ts.tnsec); rb.add(++lob_seq);
        rb.add((int64_t)states[idx].inst_id);
        rb.add(stream_kind_char(kind)); rb.add(side);
        for (int i=0;i<5;++i) rb.add(i<top.bid_count?top.bid[i]:int64_t{0});
        for (int i=0;i<5;++i) rb.add(i<top.bid_count?top.bid_sz[i]:int64_t{0});
        for (int i=0;i<5;++i) rb.add(i<top.ask_count?top.ask[i]:int64_t{0});
        for (int i=0;i<5;++i) rb.add(i<top.ask_count?top.ask_sz[i]:int64_t{0});
        states[idx].writer->write(rb.finish());
    }

    for (int i = 0; i < sym_table.count; ++i)
        if (states[i].writer) states[i].writer->flush();

    std::cerr << "[replay] rows=" << row_num
              << " lob_rows=" << lob_seq
              << " parse_errors=" << parse_errors
              << " resyncs=" << resyncs << '\n';
}

} // namespace blc
