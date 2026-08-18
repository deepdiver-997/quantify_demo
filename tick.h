#pragma once
#include <cstdint>

// 交易所推送的增量行情事件（seq 全局单调递增）
enum class TickType : uint8_t {
    ADD,     // 新增挂单
    MODIFY,  // 修改挂单数量
    DELETE,  // 删除挂单
};

struct Tick {
    TickType type;
    uint64_t seq;         // 行情流全局序列号
    uint64_t order_id;
    bool     is_bid;      // true=买盘, false=卖盘
    int32_t  price_tick;  // 整数价位（下标 = price_tick - BASE_TICK）
    uint32_t qty;         // ADD: 挂单量; MODIFY: 新数量; DELETE: 忽略
};
