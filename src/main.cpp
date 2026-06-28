// main.cpp  ─  CLI parsing and dispatch.  HFT edition.
#include "binance_capture/events.hpp"
#include "binance_capture/binance_client.hpp"
#include <execinfo.h>
#include <csignal>
#include <unistd.h>
#include <iostream>
#include <sstream>
#include <cstdlib>

using namespace blc;

static void crash_handler(int sig) {
    void* frames[64];
    int n = ::backtrace(frames, 64);
    const char msg[] = "\n[crash] fatal signal; stack trace follows\n";
    const auto ignored = ::write(STDERR_FILENO, msg, sizeof(msg) - 1);
    (void)ignored;
    ::backtrace_symbols_fd(frames, n, STDERR_FILENO);
    std::_Exit(128 + sig);
}

static Config parse_args(int argc, char** argv) {
    Config cfg;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        auto nxt = [&]()->std::string{
            if(i+1>=argc){std::cerr<<"Missing value for "<<a<<'\n';std::exit(1);}
            return argv[++i];
        };
        if      (a=="--venue")        { auto v=nxt(); cfg.venue=(v=="usdm")?Venue::usdm:Venue::spot; }
        else if (a=="--symbols")      {
            cfg.symbols.clear(); std::istringstream ss(nxt()); std::string t;
            while(std::getline(ss,t,',')) if(!t.empty()) cfg.symbols.push_back(t);
        }
        else if (a=="--output-dir")   cfg.output_dir    = nxt();
        else if (a=="--duration")     cfg.duration_secs = std::stoi(nxt());
        else if (a=="--replay")       cfg.replay_csv    = nxt();
        else if (a=="--snapshot-log") cfg.snapshot_log  = nxt();
        else if (a=="--price-scale")  cfg.scales.price_scale = std::stoll(nxt());
        else if (a=="--qty-scale")    cfg.scales.qty_scale   = std::stoll(nxt());
        else if (a=="--io-cpu")       cfg.io_cpu        = std::stoi(nxt());
        else if (a=="--proc-cpu")     cfg.proc_cpu      = std::stoi(nxt());
        else if (a=="--rt-sched")     cfg.rt_sched      = true;
        else if (a=="--help"||a=="-h") {
            std::cout <<
                "Usage: binance_capture [options]\n"
                "  --venue spot|usdm\n"
                "  --symbols SYM1,SYM2\n"
                "  --output-dir PATH\n"
                "  --duration SECS       (0=unlimited)\n"
                "  --replay   CSV_FILE\n"
                "  --snapshot-log FILE\n"
                "  --price-scale N       (default 100000000)\n"
                "  --qty-scale   N       (default 100000000)\n"
                "  --io-cpu   N          (pin io thread to CPU N)\n"
                "  --proc-cpu N          (pin processor thread to CPU N)\n"
                "  --rt-sched            (request SCHED_FIFO; needs CAP_SYS_NICE)\n";
            std::exit(0);
        }
    }
    return cfg;
}

int main(int argc, char** argv) {
    std::signal(SIGSEGV, crash_handler);
    std::signal(SIGABRT, crash_handler);
    Config cfg = parse_args(argc, argv);
    bool replay = !cfg.replay_csv.empty();
    CaptureApp app(std::move(cfg));
    if (replay) app.run_replay();
    else        app.run_live();
    return 0;
}
