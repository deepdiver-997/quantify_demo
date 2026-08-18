#pragma once
#include <array>
#include <unordered_map>
#include <cstdint>
#include <climits>
#include "tick.h"

// 价格阶梯常量：下标 = price_tick - LADDER_LOW
constexpr int32_t LADDER_LOW = 9000;  // 阶梯覆盖的最低价位（下标 0），即 90.00
constexpr int32_t RANGE      = 2000;  // 覆盖 90.00 ~ 110.00。feed 的价格必须落在
                                      // [LADDER_LOW, LADDER_LOW+RANGE) 内，否则越界被忽略

struct PriceLevel { uint64_t total_qty = 0; };
struct OrderInfo  { int32_t price_tick; uint32_t qty; bool is_bid; };

// 快照序列化用的平铺订单记录（order_id 跟随自身，便于恢复时重建哈希表）
struct FlatOrder {
    uint64_t  order_id;
    OrderInfo info;
};

// 数组价格阶梯订单簿。单线程使用：只被订单簿更新线程访问。
// 买/卖各一张阶梯（同一价位不会同时存在买和卖），只做档位聚合 + 轻量订单表
// （订单表只用于 MODIFY/DELETE 定位，不做档内 list / 时间优先）。
class OrderBook {
    std::array<PriceLevel, RANGE> bid_ladder;
    std::array<PriceLevel, RANGE> ask_ladder;
    std::unordered_map<uint64_t, OrderInfo> orders;

    void addQty(const OrderInfo& o, uint64_t q) {
        int idx = o.price_tick - LADDER_LOW;
        if (idx < 0 || idx >= RANGE) return;
        (o.is_bid ? bid_ladder[idx] : ask_ladder[idx]).total_qty += q;
    }
    void subQty(const OrderInfo& o, uint64_t q) {
        int idx = o.price_tick - LADDER_LOW;
        if (idx < 0 || idx >= RANGE) return;
        uint64_t& tq = (o.is_bid ? bid_ladder[idx] : ask_ladder[idx]).total_qty;
        tq = (tq >= q) ? tq - q : 0;
    }

public:
    // 应用一条增量。假定 tick 按 seq 递增到达且不回放。
    void apply(const Tick& t) {
        switch (t.type) {
            case TickType::ADD: {
                auto [it, ok] = orders.emplace(t.order_id, OrderInfo{t.price_tick, t.qty, t.is_bid});
                if (!ok) return;               // 重复 order_id，忽略
                addQty(it->second, t.qty);
                break;
            }
            case TickType::MODIFY: {
                auto it = orders.find(t.order_id);
                if (it == orders.end()) return;   // 未知订单，忽略
                if (t.qty > it->second.qty)       addQty(it->second, t.qty - it->second.qty);
                else if (t.qty < it->second.qty)  subQty(it->second, it->second.qty - t.qty);
                it->second.qty = t.qty;
                break;
            }
            case TickType::DELETE: {
                auto it = orders.find(t.order_id);
                if (it == orders.end()) return;
                subQty(it->second, it->second.qty);
                orders.erase(it);
                break;
            }
        }
    }

    // 最优买价：买盘阶梯从高到低扫描
    int best_bid_tick() const {
        for (int32_t i = RANGE - 1; i >= 0; --i)
            if (bid_ladder[i].total_qty > 0) return LADDER_LOW + i;
        return -1;
    }
    // 最优卖价：卖盘阶梯从低到高扫描
    int best_ask_tick() const {
        for (int32_t i = 0; i < RANGE; ++i)
            if (ask_ladder[i].total_qty > 0) return LADDER_LOW + i;
        return -1;
    }
    // 价差（tick 数）；任一侧为空返回 INT_MAX
    int spread_ticks() const {
        int b = best_bid_tick(), a = best_ask_tick();
        if (b < 0 || a < 0) return INT_MAX;
        return a - b;
    }

    // ---- 快照/恢复支持（供 mmap 持久化调用）----
    const std::array<PriceLevel, RANGE>& bid_ladder_view() const { return bid_ladder; }
    const std::array<PriceLevel, RANGE>& ask_ladder_view() const { return ask_ladder; }
    size_t order_count() const { return orders.size(); }
    // 最大 order_id，恢复后让行情源接续编号、避免 id 冲突
    uint64_t max_order_id() const {
        uint64_t m = 0;
        for (const auto& [id, o] : orders) if (id > m) m = id;
        return m;
    }
    // 把所有订单平铺写入 out，返回写入数量（不超过 cap）
    size_t dump_orders(FlatOrder* out, size_t cap) const {
        size_t n = 0;
        for (const auto& [id, o] : orders) {
            if (n >= cap) break;
            out[n++] = FlatOrder{id, o};
        }
        return n;
    }
    // 从快照数据重建（ladder + 平铺订单）
    void restore(const std::array<PriceLevel, RANGE>& bid,
                 const std::array<PriceLevel, RANGE>& ask,
                 const FlatOrder* ord, size_t n) {
        bid_ladder = bid;
        ask_ladder = ask;
        orders.clear();
        orders.reserve(n);
        for (size_t i = 0; i < n; ++i) orders[ord[i].order_id] = ord[i].info;
    }
};
