#pragma once
#include <atomic>
#include <array>
#include <optional>
#include <cstddef>

// 单生产者单消费者无锁队列（指针语义，值 T 以 T* 传递）。
// 一写一读：push 是唯一写者，pop 是唯一读者。内存序为 Vyukov 标准写法。
template <typename T, size_t Cap>
class SPSC_Q {
    static_assert(Cap > 1, "Cap 必须 >= 2，否则无法区分空/满");
    std::array<T*, Cap> arr;
    alignas(64) std::atomic<size_t> head{0};   // 消费者游标
    alignas(64) std::atomic<size_t> back{0};   // 生产者游标
    size_t next(size_t i) { return (i + 1) % Cap; }
public:
    bool push(T *data) {
        size_t b = back.load(std::memory_order_relaxed);
        size_t h = head.load(std::memory_order_acquire);
        if (next(b) == h) return false;   // 满
        arr[b] = data;
        back.store(next(b), std::memory_order_release);
        return true;
    }
    std::optional<T*> pop() {
        size_t h = head.load(std::memory_order_relaxed);
        size_t b = back.load(std::memory_order_acquire);
        if (h == b) return std::nullopt;  // 空
        T *val = arr[h];
        head.store(next(h), std::memory_order_release);
        return val;
    }
};
