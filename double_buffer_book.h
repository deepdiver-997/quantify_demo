#pragma once
#include <atomic>
#include <deque>
#include <thread>
#include <vector>
#include <algorithm>
#include "order_book.h"
#include "tick.h"

// 双副本订单簿：更新线程独占写，策略线程无锁读「不可变快照」。
//
// 增量更新 + journal 回放（不做全量拷贝）：
//   每个副本记录自己的 applied_seq。更新线程把 journal 里该副本缺的 diff 依序补上，
//   再 swap 发布。feed 的 tick 一经 SPSC 队列消费就进 journal，供落后副本回放追赶。
//
// 读者安全（读者计数器 + seqlock）：
//   读者在 live 快照上自增 readers[idx]，更新者覆写该副本前自旋等 readers[idx]==0；
//   seq_lock 封住「读 live 指针 → 自增 readers」与「swap」之间的竞态。
//   读者拿到的永远是一个内部一致、不会中途被改写的快照。
class DoubleBufferBook {
    OrderBook buf[2];
    uint64_t  applied_seq[2] = {0, 0};     // 每个副本最后应用的 seq
    std::atomic<int>  live{0};             // 当前发布给读者的副本下标
    std::atomic<int>  readers[2] = {0, 0}; // 每个副本正在被多少读者读取
    std::atomic<uint64_t> seq_lock{0};     // 奇数=写者在 swap
    std::deque<Tick> journal;              // 尚未应用到所有副本的 tick（生产换预分配 ring buffer）

public:
    // 写者（唯一更新线程）。ticks 必须按 seq 递增且不重复。
    void apply_batch(std::vector<Tick>&& ticks) {
        if (ticks.empty()) return;
        for (auto& t : ticks) journal.push_back(t);

        int back = live.load(std::memory_order_relaxed) ^ 1;

        // 等上一轮 live 的读者全部离开，才能动这个副本
        while (readers[back].load(std::memory_order_acquire) != 0)
            std::this_thread::yield();

        // 把 back 缺的 diff 依序补上（journal 已按 seq 有序）
        bool advanced = false;
        for (auto& t : journal) {
            if (t.seq > applied_seq[back]) {
                buf[back].apply(t);
                applied_seq[back] = t.seq;
                advanced = true;
            }
        }
        if (!advanced) return;   // back 已是最新，无需 swap

        // 发布：seq_lock 置奇 → 切 live → 置偶
        seq_lock.fetch_add(1, std::memory_order_acquire);
        live.store(back, std::memory_order_release);
        seq_lock.fetch_add(1, std::memory_order_release);

        // 裁剪 journal：所有副本都已应用的 tick 丢弃
        uint64_t minSeq = std::min(applied_seq[0], applied_seq[1]);
        while (!journal.empty() && journal.front().seq <= minSeq)
            journal.pop_front();
    }

    // 读者（策略线程）：返回不可变快照指针，读完必须调 release()。
    const OrderBook* acquire() {
        for (;;) {
            uint64_t s = seq_lock.load(std::memory_order_acquire);
            if (s & 1) { std::this_thread::yield(); continue; }  // 写者在 swap，等
            int idx = live.load(std::memory_order_acquire);
            readers[idx].fetch_add(1, std::memory_order_relaxed);
            if (seq_lock.load(std::memory_order_acquire) == s)   // 期间无 swap
                return &buf[idx];
            readers[idx].fetch_sub(1, std::memory_order_relaxed); // 有 swap，重试
        }
    }
    void release(const OrderBook* p) {
        int idx = (p == &buf[0]) ? 0 : 1;
        readers[idx].fetch_sub(1, std::memory_order_release);    // release: 让写者看到读完成
    }

    // ---- 快照/恢复支持（供 mmap 持久化调用）----
    // 当前发布给读者的副本（只有更新线程调用，串行安全；读者只读，并发读无冲突）
    const OrderBook& current_book() const {
        return buf[live.load(std::memory_order_relaxed)];
    }
    uint64_t current_seq() const {
        return applied_seq[live.load(std::memory_order_relaxed)];
    }
    // 恢复：把外部重建出的状态设为两份副本的起点，之后重放 journal 增量
    void restore(const OrderBook& state, uint64_t seq) {
        buf[0] = state;
        buf[1] = state;
        applied_seq[0] = applied_seq[1] = seq;
        live.store(0, std::memory_order_relaxed);
        journal.clear();
    }
};
