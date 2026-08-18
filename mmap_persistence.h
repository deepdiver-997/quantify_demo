#pragma once
#include <array>
#include <cstdint>
#include <cstddef>
#include <cstring>
#include <cstdio>
#include <atomic>
#include <string>
#include <vector>
#include <algorithm>
#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include "order_book.h"
#include "tick.h"
#include "double_buffer_book.h"

// mmap 快速恢复：单文件双区布局。
//
//   ┌─────────────────────────────┐
//   │ 快照区（定长）               │  定期全量序列化订单簿，magic release store 最后写
//   │   snap_seq + ladders + 平铺   │  写序：先数据 → magic.store(release)，再 msync
//   │   orders + magic(atomic)     │
//   ├─────────────────────────────┤
//   │ journal 环形区（定长）        │  快照之后的 tick 就地追加；head(atomic) 即 commit 点
//   │   jr_head/tail + Tick[]      │  写序：先 tick 数据 → jr_head.store(release)
//   └─────────────────────────────┘
//
// 恢复：校验快照 magic → 重建订单簿 → 重放 journal 中 seq > snap_seq 的 tick。
// 崩溃一致性：快照靠"magic 最后写"识别半成品；journal 靠"head 最后推进"识别半条 tick。
// 进程崩溃级恢复靠 page cache（免 msync）；断电级落盘靠写快照时的 msync(MS_SYNC)。

constexpr uint64_t SNAPSHOT_MAGIC = 0x534E4150534E4150ULL;  // "SNAPSNAP"
constexpr size_t   MMAP_MAX_ORDERS = 100000;
constexpr size_t   MMAP_JR_CAP     = 65536;

static_assert(std::atomic<uint64_t>::is_always_lock_free,
              "mmap 里的原子必须是 lock-free 才能跨进程/崩溃恢复使用");

struct PersistLayout {
    // ---- 快照区（magic 作为 commit 标记，release store 最后写）----
    uint64_t    snap_seq;
    PriceLevel  bid_ladder[RANGE];
    PriceLevel  ask_ladder[RANGE];
    uint64_t    order_count;
    FlatOrder   orders[MMAP_MAX_ORDERS];
    std::atomic<uint64_t> magic;   // 8 字节 8 对齐（前面是 8 对齐的 orders 数组），lock-free
    // ---- journal 环形区 ----
    uint64_t    jr_capacity;   // 恒为 MMAP_JR_CAP（新文件初始化）
    std::atomic<uint64_t> jr_head;   // 下一条要写的位置 = commit 点
    uint64_t    jr_tail;       // 重放起点
    Tick        jr_data[MMAP_JR_CAP];
};

class PersistFile {
    int         fd = -1;
    size_t      file_size = 0;
    void*       base = MAP_FAILED;

    PersistLayout* L() const { return (PersistLayout*)base; }

public:
    // fresh=true 会先删掉旧文件（强制全新开始）
    PersistFile(const std::string& path, bool fresh) {
        if (fresh) ::remove(path.c_str());
        fd = ::open(path.c_str(), O_RDWR | O_CREAT, 0644);
        if (fd < 0) { std::perror("open"); return; }
        file_size = sizeof(PersistLayout);
        if (::ftruncate(fd, file_size) != 0) { std::perror("ftruncate"); ::close(fd); fd = -1; return; }
        base = ::mmap(nullptr, file_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (base == MAP_FAILED) { std::perror("mmap"); ::close(fd); fd = -1; return; }
        // 新文件全零：magic=0 → 视为无快照；jr_capacity=0 → 这里补上
        if (L()->jr_capacity == 0) L()->jr_capacity = MMAP_JR_CAP;
    }
    ~PersistFile() {
        if (base != MAP_FAILED) ::munmap(base, file_size);
        if (fd >= 0) ::close(fd);
    }
    bool ok() const { return base != MAP_FAILED && fd >= 0; }

    bool has_valid_snapshot() const { return L()->magic.load(std::memory_order_acquire) == SNAPSHOT_MAGIC; }

    // 快照：数据先写 → magic.store(release) 发布数据（release store 自身就是存-存屏障）
    void write_snapshot(const OrderBook& book, uint64_t seq) {
        PersistLayout* p = L();
        p->snap_seq = seq;
        std::memcpy(p->bid_ladder, book.bid_ladder_view().data(), sizeof(PriceLevel) * RANGE);
        std::memcpy(p->ask_ladder, book.ask_ladder_view().data(), sizeof(PriceLevel) * RANGE);
        p->order_count = book.dump_orders(p->orders, MMAP_MAX_ORDERS);
        p->magic.store(SNAPSHOT_MAGIC, std::memory_order_release);  // commit 标记，最后写
        ::msync(base, file_size, MS_SYNC);                          // 断电级落盘
    }

    // journal 追加：tick 数据先写 → jr_head.store(release) 推进 commit 点
    void journal_append(const Tick& t) {
        PersistLayout* p = L();
        uint64_t head = p->jr_head.load(std::memory_order_relaxed);
        p->jr_data[head % p->jr_capacity] = t;
        p->jr_head.store(head + 1, std::memory_order_release);
    }
    size_t journal_size() const { return L()->jr_head.load(std::memory_order_relaxed) - L()->jr_tail; }
    bool   journal_full() const { return journal_size() >= MMAP_JR_CAP - 1; }
    void   journal_reset()      { L()->jr_tail = L()->jr_head.load(std::memory_order_relaxed); }

    // 恢复：加载快照 → 重放 journal。返回是否有可恢复数据。
    bool recover(DoubleBufferBook& book) {
        PersistLayout* p = L();
        bool have_snap = (p->magic.load(std::memory_order_acquire) == SNAPSHOT_MAGIC);
        if (have_snap) {
            std::array<PriceLevel, RANGE> bid, ask;
            std::copy(p->bid_ladder, p->bid_ladder + RANGE, bid.begin());
            std::copy(p->ask_ladder, p->ask_ladder + RANGE, ask.begin());
            OrderBook state;
            state.restore(bid, ask, p->orders, p->order_count);
            book.restore(state, p->snap_seq);
        }
        // 重放 journal（seq 单调，批量化走 apply_batch）
        uint64_t jr_head = p->jr_head.load(std::memory_order_acquire);
        std::vector<Tick> batch;
        batch.reserve(256);
        for (uint64_t i = p->jr_tail; i < jr_head; ++i) {
            batch.push_back(p->jr_data[i % p->jr_capacity]);
            if (batch.size() >= 256) {
                book.apply_batch(std::move(batch));
                batch.clear();
                batch.reserve(256);
            }
        }
        if (!batch.empty()) book.apply_batch(std::move(batch));
        return have_snap || (jr_head > p->jr_tail);
    }
};
