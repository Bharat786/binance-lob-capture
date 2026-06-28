#pragma once
// file_writer.hpp — blocking back-pressure FileWriter (same as v2, used for sidecar)
#include <string>
#include <queue>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <fstream>
#include <stdexcept>

namespace blc {

class FileWriter {
public:
    explicit FileWriter(const std::string& path, std::size_t max_q = 4096) : max_q_(max_q) {
        ofs_.open(path, std::ios::out | std::ios::app);
        if (!ofs_.is_open()) throw std::runtime_error("FileWriter: cannot open: " + path);
        worker_ = std::thread([this]{ run(); });
    }
    ~FileWriter() {
        { std::lock_guard<std::mutex> lk(mu_); done_ = true; }
        cv_w_.notify_one();
        if (worker_.joinable()) worker_.join();
    }
    void push(std::string line) {
        std::unique_lock<std::mutex> lk(mu_);
        cv_p_.wait(lk, [this]{ return q_.size() < max_q_; });
        q_.push(std::move(line));
        lk.unlock(); cv_w_.notify_one();
    }
    void flush() {
        std::unique_lock<std::mutex> lk(mu_);
        cv_p_.wait(lk, [this]{ return q_.empty(); });
        lk.unlock(); ofs_.flush();
    }
private:
    void run() {
        while (true) {
            std::unique_lock<std::mutex> lk(mu_);
            cv_w_.wait(lk, [this]{ return !q_.empty() || done_; });
            while (!q_.empty()) {
                auto line = std::move(q_.front()); q_.pop();
                lk.unlock(); cv_p_.notify_one();
                ofs_ << line << '\n';
                lk.lock();
            }
            if (done_ && q_.empty()) break;
        }
        ofs_.flush();
    }
    std::ofstream           ofs_;
    std::queue<std::string> q_;
    std::mutex              mu_;
    std::condition_variable cv_w_, cv_p_;
    std::thread             worker_;
    std::size_t             max_q_;
    bool                    done_{false};
};

} // namespace blc
