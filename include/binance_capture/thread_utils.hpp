#pragma once
// ─────────────────────────────────────────────────────────────────────────────
// thread_utils.hpp  ─  CPU affinity, real-time scheduling, NUMA notes.
//
// HFT rationale:
//   Without affinity pinning, the OS scheduler can migrate threads between
//   cores mid-run. This causes:
//     • L1/L2 cache invalidation (all hot data must be re-fetched)
//     • NUMA remote-memory access if migrated to another socket
//     • Jitter in measured latencies (can add 5–50µs spikes)
//
//   SCHED_FIFO prio 70–80:
//     • Prevents preemption by normal tasks (kernel timers still preempt)
//     • Requires CAP_SYS_NICE or running as root
//     • Documents in README as optional; degrades gracefully if denied
//
//   NUMA:
//     • For multi-socket servers: pin io thread to NUMA node 0 (NIC-adjacent)
//     • Pin processor thread to the same node
//     • This codebase documents the intent; actual numa_alloc_onnode()
//       requires libnuma and is left as a documented extension point.
// ─────────────────────────────────────────────────────────────────────────────
#include "platform.hpp"
#include <pthread.h>
#include <sched.h>
#include <string>
#include <iostream>

namespace blc {

// Set CPU affinity for the calling thread.
// cpu_id: logical CPU number (0-based). -1 = no-op.
inline bool set_cpu_affinity(int cpu_id) noexcept {
    if (cpu_id < 0) return true; // no-op
#if defined(__linux__)
    cpu_set_t cs;
    CPU_ZERO(&cs);
    CPU_SET(cpu_id, &cs);
    int rc = pthread_setaffinity_np(pthread_self(), sizeof(cs), &cs);
    if (rc != 0) {
        std::cerr << "[thread] affinity pin to CPU " << cpu_id
                  << " failed (rc=" << rc << ") — continuing without pin\n";
        return false;
    }
    std::cerr << "[thread] pinned to CPU " << cpu_id << '\n';
    return true;
#else
    std::cerr << "[thread] affinity not supported on this platform\n";
    return false;
#endif
}

// Request SCHED_FIFO real-time scheduling.
// priority: 1–99 (80 for io thread, 70 for processor thread recommended).
// Fails gracefully if CAP_SYS_NICE not available.
inline bool set_realtime_sched(int priority) noexcept {
#if defined(__linux__)
    struct sched_param sp{};
    sp.sched_priority = priority;
    int rc = pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);
    if (rc != 0) {
        std::cerr << "[thread] SCHED_FIFO prio " << priority
                  << " denied (rc=" << rc
                  << ") — run as root or grant CAP_SYS_NICE for RT scheduling\n";
        return false;
    }
    std::cerr << "[thread] SCHED_FIFO priority=" << priority << " granted\n";
    return true;
#else
    (void)priority;
    return false;
#endif
}

// Set a human-readable thread name (visible in htop, perf, gdb).
inline void set_thread_name(const char* name) noexcept {
#if defined(__linux__)
    pthread_setname_np(pthread_self(), name);
#elif defined(__APPLE__)
    pthread_setname_np(name);
#endif
}

} // namespace blc
