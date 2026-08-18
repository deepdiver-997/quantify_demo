#include <atomic>
#include <vector>
#include <iostream>
#include <thread>
#include <string>
#include "tick.h"
#include "SPSC.h"
#include "double_buffer_book.h"
#include "market_data_feed.h"
#include "strategy.h"
#include "mmap_persistence.h"

int main(int argc, char** argv) {
    constexpr uint64_t NUM_TICKS         = 200'000;
    constexpr uint64_t SNAPSHOT_INTERVAL = 5000;   // 每应用这么多 tick 落一次快照

    // CLI：./demo [持久化文件] [--fresh]
    std::string persist_path = "book.mmap";
    bool fresh = false;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--fresh") fresh = true;
        else persist_path = a;
    }

    SPSC_Q<Tick, QUEUE_CAP> queue;
    DoubleBufferBook book;
    std::atomic<bool> feed_done{false};
    std::atomic<bool> book_done{false};

    PersistFile persist(persist_path, fresh);
    if (!persist.ok()) { std::cerr << "[persist] init failed\n"; return 1; }

    // 启动前恢复：加载快照 + 重放 journal，并让行情源接续 seq/order_id
    uint64_t start_seq = 1, start_order_id = 1;
    if (persist.recover(book)) {
        start_seq = book.current_seq() + 1;
        start_order_id = book.current_book().max_order_id() + 1;
        std::cout << "[persist] recovered @seq=" << book.current_seq()
                  << "  orders=" << book.current_book().order_count()
                  << "  -> feed continues from seq=" << start_seq << "\n";
    } else {
        std::cout << "[persist] fresh start\n";
    }

    MarketDataFeed feed(queue, feed_done, NUM_TICKS, start_seq, start_order_id);
    Strategy strat(book, book_done);

    feed.start();    // 线程 A：行情源
    strat.start();   // 线程 C：策略读者

    // 线程 B：更新者循环（主线程）。
    std::vector<Tick> batch;
    batch.reserve(256);
    uint64_t applied = 0;
    uint64_t last_snap = 0;

    while (true) {
        batch.clear();
        while (batch.size() < 256) {
            auto t = queue.pop();            // std::optional<Tick*>
            if (!t) break;
            batch.push_back(**t);            // 拷贝出值
            delete *t;                       // 释放 feed 分配的对象
        }

        if (!batch.empty()) {
            // 先落 journal（恢复的真相源），再应用到双副本订单簿
            for (const auto& tk : batch) persist.journal_append(tk);
            uint64_t n = batch.size();
            book.apply_batch(std::move(batch));
            applied += n;

            // 定期快照：journal 空间也快满时强制落一次
            if (applied - last_snap >= SNAPSHOT_INTERVAL || persist.journal_full()) {
                persist.write_snapshot(book.current_book(), book.current_seq());
                persist.journal_reset();
                last_snap = applied;
                std::cout << "[persist] snapshot @seq=" << book.current_seq() << "\n";
            }
        } else if (feed_done.load(std::memory_order_acquire)) {
            break;                           // 队列排空且 feed 已完成
        } else {
            std::this_thread::yield();
        }
    }
    book_done.store(true, std::memory_order_release);

    feed.join();
    strat.join();

    // 干净退出：落一次最终快照，供下次运行恢复
    persist.write_snapshot(book.current_book(), book.current_seq());
    persist.journal_reset();
    std::cout << "[persist] final snapshot @seq=" << book.current_seq() << "\n";

    // 汇总
    const OrderBook& finalBook = book.current_book();
    int bid = finalBook.best_bid_tick();
    int ask = finalBook.best_ask_tick();
    std::cout << "=== summary ===\n";
    std::cout << "ticks produced : " << NUM_TICKS << "\n";
    std::cout << "ticks applied  : " << applied << "\n";
    std::cout << "signals        : " << strat.signals() << "\n";
    std::cout << "book orders    : " << finalBook.order_count() << "\n";
    if (bid >= 0) std::cout << "final best bid : " << bid << " (" << bid / 100.0 << ")\n";
    if (ask >= 0) std::cout << "final best ask : " << ask << " (" << ask / 100.0 << ")\n";
    return 0;
}
