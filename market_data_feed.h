#pragma once
#include <atomic>
#include <thread>
#include <random>
#include <vector>
#include <chrono>
#include "tick.h"
#include "SPSC.h"

constexpr size_t QUEUE_CAP = 4096;   // feed → 更新者 的 SPSC 队列容量

// 模拟行情源（读取线程，生产者）：
// 按 seq 单调递增生成 ADD/MODIFY/DELETE，push 进 SPSC 队列。
// 订单对象走 new/delete，由更新者消费后释放（模拟低延迟指针传递）。
class MarketDataFeed {
    SPSC_Q<Tick, QUEUE_CAP>& q;
    std::atomic<bool>& feed_done;
    uint64_t total_ticks;
    uint64_t start_seq;      // 起始 seq（恢复后续跑：= 恢复出的 seq+1）
    uint64_t start_order_id; // 起始 order_id（恢复后续跑：= 恢复出的最大 id+1，避免 id 冲突）
    std::thread t;

public:
    MarketDataFeed(SPSC_Q<Tick, QUEUE_CAP>& queue, std::atomic<bool>& done, uint64_t n,
                   uint64_t seq0 = 1, uint64_t id0 = 1)
        : q(queue), feed_done(done), total_ticks(n),
          start_seq(seq0), start_order_id(id0) {}

    void start() { t = std::thread(&MarketDataFeed::run, this); }
    void join()  { if (t.joinable()) t.join(); }

private:
    void run() {
        std::mt19937 rng(42);   // 固定 seed，便于复现
        std::uniform_int_distribution<int>      side(0, 1);
        std::uniform_int_distribution<int>      px(-80, 80);
        std::uniform_int_distribution<uint32_t> qty(1, 500);
        std::uniform_int_distribution<int>      roll(0, 99);

        std::vector<uint64_t> live_ids;   // 已生成且未删除的 order_id，供 MODIFY/DELETE 引用
        uint64_t seq = start_seq, next_id = start_order_id;

        for (uint64_t i = 0; i < total_ticks; ++i) {
            Tick* tk = new Tick;
            tk->seq = seq++;
            int r = roll(rng);

            // 让书保持"适度稀疏"：太少强制 ADD、太多强制 DELETE，spread 才会波动。
            // 否则书太稠密时买一/卖一恒定，价差几乎不动，策略阈值永远触发不了。
            bool force_add = live_ids.size() <= 5;
            bool force_del = live_ids.size() > 150;

            if (force_add || (!force_del && r < 40)) {
                // ADD（40%）
                tk->type = TickType::ADD;
                tk->order_id = next_id++;
                tk->is_bid = (side(rng) == 0);
                int center = tk->is_bid ? 9900 : 10100;   // 买盘围绕 99.00，卖盘围绕 101.00
                tk->price_tick = center + px(rng);
                tk->qty = qty(rng);
                live_ids.push_back(tk->order_id);
            } else if (!force_del && r < 60) {
                // MODIFY 已存在订单（只改数量，20%）
                tk->type = TickType::MODIFY;
                tk->order_id = live_ids[rng() % live_ids.size()];
                tk->qty = qty(rng);
            } else {
                // DELETE 已存在订单（swap-erase O(1) 移除）
                tk->type = TickType::DELETE;
                auto pos = live_ids.begin() + (rng() % live_ids.size());
                tk->order_id = *pos;
                *pos = live_ids.back();
                live_ids.pop_back();
            }

            // push，满则让出 CPU（更新者线程在消费）
            while (!q.push(tk)) std::this_thread::yield();

            // 控制节奏，让 demo 跑约 1~2 秒，给策略线程采样窗口
            if ((seq & 63) == 0)
                std::this_thread::sleep_for(std::chrono::microseconds(300));
        }
        feed_done.store(true, std::memory_order_release);
    }
};
