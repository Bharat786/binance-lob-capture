// unit_tests.cpp  ─  HFT edition test suite.
// Covers all v2 cases PLUS: SlabPool, StackArray, fast_itoa, RingFileWriter,
// flat OrderBook (binary search + memmove), latency histogram.

#include <catch2/catch_test_macros.hpp>
#include "binance_capture/platform.hpp"
#include "binance_capture/decimal.hpp"
#include "binance_capture/fast_io.hpp"
#include "binance_capture/order_book.hpp"
#include "binance_capture/spsc_queue.hpp"
#include "binance_capture/pool_allocator.hpp"
#include "binance_capture/events.hpp"

#include <thread>
#include <filesystem>
#include <fstream>
#include <cstring>

using namespace blc;

// ── Decimal ───────────────────────────────────────────────────────────────────
TEST_CASE("decimal – typical BTC price", "[decimal]") {
    REQUIRE(parse_decimal_scaled("29123.45678900", 1e8) == 2912345678900LL);
}
TEST_CASE("decimal – minimum tick", "[decimal]") {
    REQUIRE(parse_decimal_scaled("0.00000001", 1e8) == 1LL);
}
TEST_CASE("decimal – rejects extra nonzero precision", "[decimal]") {
    REQUIRE_THROWS_AS(parse_decimal_scaled("1.000000001", 1e8), std::invalid_argument);
}
TEST_CASE("decimal – accepts trailing zero beyond scale", "[decimal]") {
    REQUIRE(parse_decimal_scaled("1.000000000", 1e8) == 100000000LL);
}
TEST_CASE("decimal – overflow throws", "[decimal]") {
    REQUIRE_THROWS_AS(parse_decimal_scaled("99999999999.99999999", 1e8), std::overflow_error);
}
TEST_CASE("decimal – fast path matches safe path", "[decimal]") {
    const char* s = "29123.45678900";
    int64_t safe = parse_decimal_scaled(s, 1e8);
    int64_t fast = parse_decimal_scaled_fast(s, 1e8);
    REQUIRE(safe == fast);
}

// ── fast_itoa ─────────────────────────────────────────────────────────────────
TEST_CASE("fast_itoa – zero", "[fast_io]") {
    char buf[21]; int n = fast_itoa(0, buf); buf[n]=0;
    REQUIRE(std::string(buf) == "0");
}
TEST_CASE("fast_itoa – positive", "[fast_io]") {
    char buf[21]; int n = fast_itoa(2912345678900LL, buf); buf[n]=0;
    REQUIRE(std::string(buf) == "2912345678900");
}
TEST_CASE("fast_itoa – negative", "[fast_io]") {
    char buf[21]; int n = fast_itoa(-42LL, buf); buf[n]=0;
    REQUIRE(std::string(buf) == "-42");
}

// ── CsvRowBuilder ─────────────────────────────────────────────────────────────
TEST_CASE("CsvRowBuilder – 26-column row (no heap)", "[fast_io]") {
    CsvRowBuilder<2048> rb;
    rb.reset();
    for (int i = 0; i < 6; ++i)  rb.add(int64_t(i));  // tsec..side (using ints)
    rb.add('D'); rb.add('N');
    for (int i = 0; i < 20; ++i) rb.add(int64_t(i));
    auto sv = rb.finish();
    int commas = 0;
    for (char c : sv) if (c==',') ++commas;
    REQUIRE(commas == 27); // 28 fields total in this test row
}
TEST_CASE("CsvRowBuilder – RFC-4180 quoting", "[fast_io]") {
    CsvRowBuilder<512> rb;
    rb.reset();
    rb.add(std::string_view("{\"a\":1,\"b\":2}"));
    auto sv = rb.finish();
    REQUIRE(sv.front() == '"');
}
TEST_CASE("CsvRowBuilder – reset reuses buffer", "[fast_io]") {
    CsvRowBuilder<128> rb;
    rb.reset(); rb.add(int64_t(1)); rb.add(int64_t(2)); rb.finish();
    rb.reset(); rb.add(int64_t(3)); rb.add(int64_t(4));
    auto sv = rb.finish();
    REQUIRE(sv == "3,4\n");
}

// ── RingFileWriter ────────────────────────────────────────────────────────────
TEST_CASE("RingFileWriter – writes lines correctly", "[fast_io]") {
    std::string p = "/tmp/test_ring_writer.csv";
    std::filesystem::remove(p);
    {
        RingFileWriter w(p);
        w.write(std::string_view("hello,world\n"));
        w.write(std::string_view("foo,bar\n"));
    }
    std::ifstream f(p);
    std::string content((std::istreambuf_iterator<char>(f)),
                         std::istreambuf_iterator<char>());
    REQUIRE(content == "hello,world\nfoo,bar\n");
}

// ── StackArray ────────────────────────────────────────────────────────────────
TEST_CASE("StackArray – push and iterate", "[events]") {
    StackArray<ScaledLevel, 8> sa;
    sa.push({100LL, 200LL});
    sa.push({300LL, 400LL});
    REQUIRE(sa.size() == 2);
    REQUIRE(sa.data[0].price == 100LL);
    REQUIRE(sa.data[1].qty   == 400LL);
    sa.clear();
    REQUIRE(sa.size() == 0);
}

// ── SlabPool ─────────────────────────────────────────────────────────────────
TEST_CASE("SlabPool – acquire/release cycle", "[pool]") {
    SlabPool<MsgFrame, 16> pool;
    MsgFrame* f1 = pool.acquire();
    MsgFrame* f2 = pool.acquire();
    REQUIRE(f1 != nullptr);
    REQUIRE(f2 != nullptr);
    REQUIRE(f1 != f2);
    pool.release(f1);
    pool.release(f2);
    // Should be able to re-acquire immediately
    MsgFrame* f3 = pool.acquire();
    REQUIRE(f3 != nullptr);
    pool.release(f3);
}
TEST_CASE("SlabPool – pointers are within slab", "[pool]") {
    SlabPool<MsgFrame, 8> pool;
    MsgFrame* ptrs[7];
    for (int i = 0; i < 7; ++i) ptrs[i] = pool.acquire();
    // All should be non-null (pool has 8 slots, acquiring 7)
    for (int i = 0; i < 7; ++i) REQUIRE(ptrs[i] != nullptr);
    for (int i = 0; i < 7; ++i) pool.release(ptrs[i]);
}

// ── OrderBook (flat array) ────────────────────────────────────────────────────
static ScaledLevel lv(const char* p, const char* q) {
    return {parse_decimal_scaled(p,1e8), parse_decimal_scaled(q,1e8)};
}
static DepthEvent make_d5(
    std::initializer_list<ScaledLevel> b,
    std::initializer_list<ScaledLevel> a) {
    DepthEvent ev; ev.kind=StreamKind::depth5;
    for(auto& l:b) ev.bids.push(l);
    for(auto& l:a) ev.asks.push(l);
    return ev;
}
static DepthEvent make_diff(uint64_t U, uint64_t u,
    std::initializer_list<ScaledLevel> b,
    std::initializer_list<ScaledLevel> a) {
    DepthEvent ev; ev.kind=StreamKind::depth_diff;
    ev.first_update_id=U; ev.last_update_id=u;
    for(auto& l:b) ev.bids.push(l);
    for(auto& l:a) ev.asks.push(l);
    return ev;
}

TEST_CASE("book – flat: depth5 seeds book", "[order_book]") {
    OrderBook b; b.init("BTCUSDT",1,1,{100000000LL,100000000LL});
    REQUIRE(!b.seeded());
    b.apply(make_d5({lv("30000","1"),lv("29999","2")},{lv("30001","1.5")}),1);
    REQUIRE(b.seeded());
    auto t = b.top5();
    REQUIRE(t.bid[0] == parse_decimal_scaled("30000",1e8));
    REQUIRE(t.ask[0] == parse_decimal_scaled("30001",1e8));
}
TEST_CASE("book – flat: qty=0 removes level", "[order_book]") {
    OrderBook b; b.init("BTCUSDT",1,1,{100000000LL,100000000LL});
    b.apply(make_d5({lv("30000","1"),lv("29999","2")},{lv("30001","1")}),1);
    b.apply(make_diff(1,2,{lv("30000","0")},{}),1);
    auto t = b.top5();
    REQUIRE(t.bid[0] == parse_decimal_scaled("29999",1e8));
}
TEST_CASE("book – flat: top5 always sorted", "[order_book]") {
    OrderBook b; b.init("BTCUSDT",1,1,{100000000LL,100000000LL});
    b.apply(make_d5(
        {lv("30003","1"),lv("30001","2"),lv("30005","0.5"),
         lv("30002","3"),lv("30004","1.5")},
        {lv("30006","1")}),1);
    auto t = b.top5();
    // Best bid = 30005 (highest)
    REQUIRE(t.bid[0] == parse_decimal_scaled("30005",1e8));
    REQUIRE(t.bid[1] == parse_decimal_scaled("30004",1e8));
    REQUIRE(t.bid[2] == parse_decimal_scaled("30003",1e8));
}
TEST_CASE("book – flat: new epoch resets + buffers diffs", "[order_book]") {
    OrderBook b; b.init("BTCUSDT",1,1,{100000000LL,100000000LL});
    b.apply(make_d5({lv("30000","1")},{lv("30001","1")}),1);
    REQUIRE(b.seeded());
    b.apply(make_diff(1,2,{},{lv("30002","9")}),2); // new epoch
    REQUIRE(!b.seeded());
    b.apply(make_d5({lv("31000","2")},{lv("31001","1")}),2);
    REQUIRE(b.seeded());
    auto t = b.top5();
    REQUIRE(t.ask[0] == parse_decimal_scaled("30002",1e8)); // from buffered diff
}
TEST_CASE("book – flat: stale diff ignored", "[order_book]") {
    OrderBook b; b.init("BTCUSDT",1,1,{100000000LL,100000000LL});
    b.apply(make_d5({lv("30000","1")},{lv("30001","1")}),1);
    b.apply(make_diff(1,5,{lv("30000","3")},{}),1);
    REQUIRE(b.last_update_id()==5);
    b.apply(make_diff(1,3,{lv("30000","0")},{}),1); // stale
    auto t = b.top5();
    REQUIRE(t.bid_sz[0] == parse_decimal_scaled("3",1e8));
}
TEST_CASE("book – flat: gap detection fires resync callback", "[order_book]") {
    bool fired = false;
    OrderBook b;
    b.init("BTCUSDT",1,1,{100000000LL,100000000LL},[&](int8_t){ fired=true; });
    Snapshot snap; snap.last_update_id=10;
    snap.bids.push_back(lv("30000","1")); snap.asks.push_back(lv("30001","1"));
    b.load_snapshot(snap);
    auto ev = make_diff(20,25,{lv("30000","2")},{});
    ev.first_update_id=20;
    b.apply(ev,1);
    REQUIRE(fired);
    REQUIRE(!b.seeded());
}

// ── SPSC Queue (HFT: cpu_pause spin, prefetch) ────────────────────────────────
TEST_CASE("spsc – push/pop correctness", "[spsc]") {
    SpscQueue<int,16> q;
    REQUIRE(q.empty());
    REQUIRE(q.push(42));
    int v=0; REQUIRE(q.pop(v)); REQUIRE(v==42);
    REQUIRE(q.empty());
}
TEST_CASE("spsc – FIFO ordering", "[spsc]") {
    SpscQueue<int,16> q;
    for(int i=0;i<10;++i) q.push(i);
    for(int i=0;i<10;++i){ int v = 0; q.pop(v); REQUIRE(v==i); }
}
TEST_CASE("spsc – threaded producer/consumer 50k msgs", "[spsc]") {
    constexpr int N=50000;
    SpscQueue<int,65536> q;
    std::vector<int> received; received.reserve(N);
    std::thread producer([&]{
        for(int i=0;i<N;++i){ while(!q.push(i)) cpu_pause(); }
    });
    std::thread consumer([&]{
        for(int i=0;i<N;){ int v; if(q.pop(v)){received.push_back(v);++i;}else cpu_pause(); }
    });
    producer.join(); consumer.join();
    REQUIRE((int)received.size()==N);
    for(int i=0;i<N;++i) REQUIRE(received[i]==i);
}

// ── SymbolTable ───────────────────────────────────────────────────────────────
TEST_CASE("symbol_table – O(1) index lookup", "[events]") {
    SymbolTable t;
    int8_t i1 = t.add("BTCUSDT");
    int8_t i2 = t.add("ETHUSDT");
    REQUIRE(i1 == 0); REQUIRE(i2 == 1);
    REQUIRE(t.find("BTCUSDT") == 0);
    REQUIRE(t.find("ETHUSDT") == 1);
    REQUIRE(t.find("SOLUSDT") == -1);
    // Re-adding returns same index
    REQUIRE(t.add("BTCUSDT") == 0);
}

// ── Latency histogram ─────────────────────────────────────────────────────────
TEST_CASE("metrics – latency histogram buckets", "[events]") {
    Metrics m;
    m.record_latency_ns(50);    // bucket 0
    m.record_latency_ns(150);   // bucket 1
    m.record_latency_ns(9999);  // bucket 99
    m.record_latency_ns(20000); // bucket 200
    m.record_latency_ns(200000); // overflow bucket
    REQUIRE(m.latency_hist[0]   == 1);
    REQUIRE(m.latency_hist[1]   == 1);
    REQUIRE(m.latency_hist[99]  == 1);
    REQUIRE(m.latency_hist[200] == 1);
    REQUIRE(m.latency_hist[Metrics::HIST_BUCKETS - 1] == 1);
}
