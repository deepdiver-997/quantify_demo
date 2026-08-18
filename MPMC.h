#include <atomic>
#include <array>
#include <iostream>
#include <optional>

// ─────────────────────────────────────────────────────────────────────────
// version 字段的同步与内存序说明（为什么 load 必须是 acquire）
//
// 槽位状态机（b = 生产者写计数，h = 消费者读计数，槽位下标 i = b % Cap）：
//     version == b            → 可写（空闲，生产者可 claim 位置 b）
//     version == b + Cap - 1  → 可读（数据已写入，消费者可取走）
//     version == h + Cap      → 已消费，恰好等于该槽下一轮的可写计数
//
// 数据可见性完全靠 version 的 release/acquire 对，编号对应：
//     (1) e.data = val                       ← push 写数据
//     (2) e.version.store(b+Cap-1, release)  ← push 发布数据
//     (3) ver = e.version.load(...)          ← pop 读版本号
//     (4) T *ret = e.data                    ← pop 读数据
//
// 若 (3) 用 relaxed：读得到 (2) 的值，但不建立任何 happens-before，
// (4) 与 (1) 之间就没有顺序约束 → 数据竞争（UB）。
// 弱内存序（ARM/POWER）允许 load 乱序/推测执行，全局顺序可能变成：
//     生产者: (1) 写 data ──────→ (2) version=.. (release)
//     消费者: (4) 读 data ← 被提前到 (1) 生效之前，读到旧值
//             (3) ver==h+Cap-1 → 检查通过
//     → 返回旧数据。坏顺序 4→1→2→3：(3) 通过只说明版本号对，
//       (4) 的值在发出那一刻就锁定了，不会因检查通过而重新读。
//     好顺序 1→4→2→3（(4) 落在 (1) 之后，读到新值），但那只是运气。
//
// 因此 (3) 必须用 acquire：acquire 到 (2) 的 release 后，
// happens-before 链 (1)→(2)⇄(3)→(4) 成立，硬件保证 (4) 不会重排到 (3) 之前。
// push 里读 version 同理（配对 pop 末尾的 release，
// 保证消费端读完 data 之前，下一轮生产者不会覆盖该槽）。
// ─────────────────────────────────────────────────────────────────────────

template <typename T, size_t Cap>
class MPMC_Q {
    struct Entry {
        std::atomic<size_t> version;
        T *data;
    };
    std::array<Entry, Cap> arr;
    alignas(64) std::atomic<size_t> head{0};
    alignas(64) std::atomic<size_t> back{0};
public:
    MPMC_Q() {
        for (size_t i = 0;i < Cap;++i) {
            arr[i].data = nullptr;
            arr[i].version = i;
        }
    }
    bool push(T *val) {
        size_t b = back.load(memory_order_relaxed);
        size_t ind, ver;
        do {
            ind = b % Cap;
            Entry &e = arr[ind];
            ver = e.version.load(memory_order_acquire);
            if (ver != b) return false;
        } while (!back.compare_exchange_weak(b, b + 1, memory_order_release, memory_order_relaxed));
        Entry &e = arr[ind];
        e.data = val;
        e.version.store(ver + Cap - 1, memory_order_release);
        return true;
    }
    std::optional<T*> pop() {
        size_t h = head.load(memory_order_relaxed);
        size_t ver;
        do {
            Entry &e = arr[h % Cap];
            ver = e.version.load(memory_order_acquire);
            if (h + Cap - 1 != ver)
                return std::nullopt;
        } while (!head.compare_exchange_weak(h, h + 1, memory_order_release, memory_order_relaxed));
        Entry &e = arr[h % Cap];
        T *ret = e.data;
        e.version.store(ver + 1, memory_order_release);
        return ret;
    }
};