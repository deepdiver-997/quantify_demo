#pragma once
#include <atomic>
#include <thread>
#include <iostream>
#include <chrono>
#include "double_buffer_book.h"

// 策略线程（读者）：无锁读订单簿快照，spread 超阈值发"信号"。
// 拿到的快照是旧但内部一致的——这正是双副本的意义：不需要最新，但不能撕裂。
class Strategy {
    DoubleBufferBook& book;
    std::atomic<bool>& book_done;
    int signal_count = 0;
    std::thread t;

public:
    Strategy(DoubleBufferBook& b, std::atomic<bool>& done) : book(b), book_done(done) {}

    void start() { t = std::thread(&Strategy::run, this); }
    void join()  { if (t.joinable()) t.join(); }

    int signals() const { return signal_count; }   // join 后读，无竞态

private:
    void run() {
        const int threshold = 150;   // spread > 150 ticks（1.50 元）视为信号
        bool in_signal = false;      // 只在 无信号→有信号 翻转时打印，避免刷屏

        while (!book_done.load(std::memory_order_acquire)) {
            const OrderBook* b = book.acquire();
            int bid = b->best_bid_tick();
            int ask = b->best_ask_tick();

            if (bid >= 0 && ask >= 0) {
                // 一致性断言：快照非空时买一必须低于卖一，否则说明读到了撕裂/竞态
                if (bid >= ask) {
                    std::cerr << "BOOK CORRUPTED: bid=" << bid << " ask=" << ask << "\n";
                    std::abort();
                }
                int spread = ask - bid;
                bool now_signal = (spread > threshold);
                if (now_signal && !in_signal) {
                    std::cout << "[signal] spread=" << spread
                              << "  bid=" << bid << "  ask=" << ask << "\n";
                    ++signal_count;
                }
                in_signal = now_signal;
            }
            book.release(b);

            // 限制采样频率，避免吃满 CPU
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    }
};
