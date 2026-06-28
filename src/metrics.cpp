// metrics.cpp  ─  Metrics::dump() — histogram + counters.
#include "binance_capture/events.hpp"
#include <iostream>
#include <iomanip>

namespace blc {

void Metrics::dump() const noexcept {
    std::cerr << "\n══════════════ METRICS ══════════════\n"
              << " msgs_received  = " << msgs_received   << '\n'
              << " depth_diff     = " << msgs_depth_diff << '\n'
              << " depth5         = " << msgs_depth5     << '\n'
              << " trade          = " << msgs_trade      << '\n'
              << " parse_errors   = " << parse_errors    << '\n'
              << " reconnects     = " << reconnects      << '\n'
              << " seq_gaps       = " << seq_gaps        << '\n'
              << " resync_count   = " << resync_count    << '\n'
              << " stale_events   = " << stale_events    << '\n'
              << " mkt_rows       = " << mkt_rows_written<< '\n'
              << " lob_rows       = " << lob_rows_written<< '\n'
              << " spsc_spins     = " << spsc_spins      << '\n'
              << " frame_oversized= " << frame_oversized << '\n'
              << "\n── Latency histogram (msg→CSV, 100ns buckets) ──\n";

    // Print non-zero buckets
    uint64_t total = 0;
    for (int i = 0; i < HIST_BUCKETS; ++i) total += latency_hist[i];

    if (total > 0) {
        uint64_t cumulative = 0;
        for (int i = 0; i < HIST_BUCKETS; ++i) {
            if (latency_hist[i] == 0) continue;
            cumulative += latency_hist[i];
            double pct = 100.0 * cumulative / total;
            if (i < HIST_BUCKETS - 1) {
                std::cerr << "  < " << std::setw(5) << (i+1)*HIST_BUCKET_NS << " ns : "
                          << std::setw(8) << latency_hist[i]
                          << "  (p" << std::fixed << std::setprecision(1) << pct << ")\n";
            } else {
                std::cerr << "  > " << std::setw(6) << (HIST_BUCKETS - 1) * HIST_BUCKET_NS << " ns : "
                          << std::setw(8) << latency_hist[i]
                          << "  (overflow)\n";
            }
        }
        // Print p50/p99/p999
        uint64_t p50_target  = total * 50  / 100;
        uint64_t p99_target  = total * 99  / 100;
        uint64_t p999_target = total * 999 / 1000;
        uint64_t cum2 = 0; int p50=-1, p99=-1, p999=-1;
        for (int i = 0; i < HIST_BUCKETS; ++i) {
            cum2 += latency_hist[i];
            if (p50  < 0 && cum2 >= p50_target)  p50  = i;
            if (p99  < 0 && cum2 >= p99_target)  p99  = i;
            if (p999 < 0 && cum2 >= p999_target) p999 = i;
        }
        std::cerr << "\n  p50  ≈ " << (p50+1)*HIST_BUCKET_NS  << " ns\n"
                  << "  p99  ≈ " << (p99+1)*HIST_BUCKET_NS  << " ns\n"
                  << "  p999 ≈ " << (p999+1)*HIST_BUCKET_NS << " ns\n";
    } else {
        std::cerr << "  (no latency data)\n";
    }
    std::cerr << "═════════════════════════════════════\n";
}

} // namespace blc
