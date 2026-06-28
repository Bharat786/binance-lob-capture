#pragma once
// ─────────────────────────────────────────────────────────────────────────────
// fast_io.hpp  ─  Zero-allocation I/O primitives for the hot CSV path.
//
// HFT rationale:
//   std::to_string() allocates a std::string on every call.
//   At 18,000 rows/second (5 symbols × both CSVs × ~20 fields each) that is
//   ~360,000 std::string constructions/destructions per second — pure overhead.
//
//   fast_itoa: writes directly into a caller-provided char buffer.
//   No heap, no libc formatting overhead.
//
//   CsvRowBuilder: assembles a complete CSV row into a fixed char[512] buffer
//   and returns a string_view pointing into it. One memcpy to the file buffer.
//
//   RingFileWriter: 4 MB ring buffer. Flushes to disk when the ring is half-
//   full or on explicit flush(). Uses writev() to batch-write multiple
//   segments in one syscall. Drastically reduces write() call frequency.
// ─────────────────────────────────────────────────────────────────────────────
#include "platform.hpp"
#include <cstdint>
#include <cstring>
#include <string_view>
#include <array>
#include <fcntl.h>
#include <unistd.h>
#include <sys/uio.h>
#include <stdexcept>
#include <string>
#include <cerrno>
#include <iostream>

namespace blc {

// ── fast_itoa ─────────────────────────────────────────────────────────────────
// Write int64_t into buf, returns chars written.  buf must be >= 21 bytes.
//
// INT64_MIN fix: the pattern `static_cast<uint64_t>(-v)` is undefined behaviour
// when v == INT64_MIN because -INT64_MIN overflows signed int64_t.
// We handle INT64_MIN explicitly before negating.
FORCE_INLINE int fast_itoa(int64_t v, char* buf) noexcept {
    if (v == 0) { buf[0] = '0'; return 1; }
    // Special-case INT64_MIN to avoid signed overflow UB on negation
    if (UNLIKELY(v == INT64_MIN)) {
        // INT64_MIN = -9223372036854775808
        static constexpr char kMin[] = "-9223372036854775808";
        static constexpr int  kLen   = 20;
        std::memcpy(buf, kMin, kLen);
        return kLen;
    }
    char tmp[21];
    bool neg = (v < 0);
    uint64_t u = neg ? static_cast<uint64_t>(-v) : static_cast<uint64_t>(v);
    int n = 0;
    while (u > 0) { tmp[n++] = '0' + (u % 10); u /= 10; }
    if (neg) tmp[n++] = '-';
    for (int i = 0, j = n - 1; i < j; ++i, --j) {
        char c = tmp[i]; tmp[i] = tmp[j]; tmp[j] = c;
    }
    std::memcpy(buf, tmp, n);
    return n;
}

FORCE_INLINE int fast_u64toa(uint64_t v, char* buf) noexcept {
    return fast_itoa(static_cast<int64_t>(v), buf);
}

// ── CsvRowBuilder ─────────────────────────────────────────────────────────────
// Builds a CSV row into a stack-allocated char[Cap] buffer.
// No heap.  Reuse the same builder object for each row (call reset()).
template<int Cap = 2048>
class CsvRowBuilder {
public:
    FORCE_INLINE void reset() noexcept { len_ = 0; first_ = true; }

    FORCE_INLINE void add(int64_t v) noexcept {
        sep();
        char tmp[21];
        int n = fast_itoa(v, tmp);
        if (LIKELY(len_ + n < Cap)) {
            std::memcpy(buf_ + len_, tmp, n);
            len_ += n;
        }
    }

    FORCE_INLINE void add(int32_t v) noexcept { add(static_cast<int64_t>(v)); }
    FORCE_INLINE void add(uint64_t v) noexcept { add(static_cast<int64_t>(v)); }
    FORCE_INLINE void add(uint32_t v) noexcept { add(static_cast<int64_t>(v)); }

    FORCE_INLINE void add(char c) noexcept {
        sep();
        if (LIKELY(len_ + 1 < Cap)) buf_[len_++] = c;
    }

    // String field with RFC-4180 escaping
    FORCE_INLINE void add(std::string_view sv) noexcept {
        sep();
        // Check if quoting is needed
        bool need_quote = false;
        for (char c : sv)
            if (c == ',' || c == '"' || c == '\n' || c == '\r') { need_quote = true; break; }

        if (!need_quote) {
            if (LIKELY(len_ + (int)sv.size() < Cap)) {
                std::memcpy(buf_ + len_, sv.data(), sv.size());
                len_ += (int)sv.size();
            }
        } else {
            if (LIKELY(len_ + 1 < Cap)) buf_[len_++] = '"';
            for (char c : sv) {
                if (c == '"' && LIKELY(len_ + 1 < Cap)) buf_[len_++] = '"';
                if (LIKELY(len_ + 1 < Cap)) buf_[len_++] = c;
            }
            if (LIKELY(len_ + 1 < Cap)) buf_[len_++] = '"';
        }
    }

    // Finish row: appends '\n', returns view of complete row
    FORCE_INLINE std::string_view finish() noexcept {
        if (LIKELY(len_ + 1 < Cap)) buf_[len_++] = '\n';
        first_ = true;
        return std::string_view(buf_, len_);
    }

    FORCE_INLINE std::string_view view() const noexcept {
        return std::string_view(buf_, len_);
    }

private:
    FORCE_INLINE void sep() noexcept {
        if (!first_ && LIKELY(len_ + 1 < Cap)) buf_[len_++] = ',';
        first_ = false;
    }

    char buf_[Cap];
    int  len_{0};
    bool first_{true};
};

// ── RingFileWriter ────────────────────────────────────────────────────────────
// 4 MB ring buffer. Appends string_view data. Flushes to disk when ring is
// half-full OR on explicit flush() call. Uses writev() for two-segment
// wrap-around. One file descriptor, O_WRONLY | O_CREAT | O_APPEND.
//
// Design invariants (maintained at all times):
//   tail_ = read position (oldest unwritten byte)
//   head_ = write position (next byte to fill)
//   used_ = bytes pending flush  (used_ <= RING_SIZE always)
//   Contiguous region: ring_[tail_ .. tail_+used_) mod RING_SIZE
//
// Overflow guard: if an incoming write would push used_ > RING_SIZE we flush
// first, so we never overwrite un-flushed data. A single write larger than
// RING_SIZE/2 (pathological) is handled by the pre-flush.
//
// Thread-safety: NOT thread-safe. Owned by one thread (processor).
static constexpr std::size_t RING_SIZE = 4 * 1024 * 1024; // 4 MB

class RingFileWriter {
public:
    explicit RingFileWriter(const std::string& path) {
        fd_ = ::open(path.c_str(),
                     O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
        if (fd_ < 0)
            throw std::runtime_error("RingFileWriter: open failed: " + path +
                                     " (" + std::strerror(errno) + ")");
    }

    ~RingFileWriter() { flush(); if (fd_ >= 0) ::close(fd_); }

    FORCE_INLINE void write(std::string_view sv) noexcept {
        const char* src = sv.data();
        std::size_t n   = sv.size();

        // Overflow guard: flush before writing if the incoming data would
        // exceed ring capacity and corrupt un-flushed data.
        if (UNLIKELY(used_ + n > RING_SIZE)) flush();

        while (n > 0) {
            // Space available to the right of head_ before ring end
            std::size_t space = RING_SIZE - head_;
            std::size_t chunk = (n < space) ? n : space;
            std::memcpy(ring_ + head_, src, chunk);
            head_ += chunk;
            used_ += chunk;
            src   += chunk;
            n     -= chunk;
            if (head_ >= RING_SIZE) head_ = 0; // wrap write pointer
        }

        // Lazy flush: when ring is half-full, write to disk proactively
        if (UNLIKELY(used_ >= RING_SIZE / 2)) flush();
    }

    void write_line(std::string_view sv) noexcept {
        write(sv); // sv from CsvRowBuilder already has '\n'
    }

    void flush() noexcept {
        if (used_ == 0) return;

        // Derive tail (oldest byte) from head and used_.
        // Invariant: tail = (head_ - used_ + RING_SIZE) % RING_SIZE
        // Using the modulo-free form to avoid division:
        std::size_t tail = (head_ >= used_)
                           ? (head_ - used_)
                           : (RING_SIZE - (used_ - head_));

        if (tail + used_ <= RING_SIZE) {
            // Data is contiguous — single write
            ssize_t written = ::write(fd_, ring_ + tail, used_);
            if (UNLIKELY(written < 0))
                std::cerr << "[io] write failed: " << std::strerror(errno) << '\n';
        } else {
            // Data wraps around the ring end — two segments via writev
            std::size_t seg1 = RING_SIZE - tail;
            std::size_t seg2 = used_ - seg1;
            iovec iov[2];
            iov[0].iov_base = ring_ + tail; iov[0].iov_len = seg1;
            iov[1].iov_base = ring_;        iov[1].iov_len = seg2;
            ssize_t written = ::writev(fd_, iov, 2);
            if (UNLIKELY(written < 0))
                std::cerr << "[io] writev failed: " << std::strerror(errno) << '\n';
        }
        used_ = 0;
        // Note: head_ is NOT reset — it continues advancing.
        // After flush(), tail == head_ (all data consumed), but since
        // used_==0 the next write simply resumes from head_.
    }

    bool is_open() const noexcept { return fd_ >= 0; }

private:
    int         fd_{-1};
    char        ring_[RING_SIZE];
    std::size_t head_{0}; // next write position (wraps at RING_SIZE)
    std::size_t used_{0}; // bytes pending flush (0 <= used_ <= RING_SIZE)
};

} // namespace blc
