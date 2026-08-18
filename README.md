# Quantify — 低延迟行情 → 订单簿 Demo

用于量化求职展示的最小闭环：模拟行情源 → 无锁队列 → 双副本订单簿 → 策略无锁读快照，并带 mmap 崩溃快速恢复。

## 架构

```
MarketDataFeed(线程A) ──push──▶ SPSC 无锁队列 ──pop──▶ 更新者(主线程)
                                                          │
                                                          ▼
                                                   双副本订单簿 (原子发布)
                                                          ▲
                                                          │ acquire/release
                                                   Strategy(线程C) 读不可变快照
```

三个线程：

- **MarketDataFeed（线程 A）**：行情源，按 seq 递增生成 ADD/MODIFY/DELETE，new/delete 传指针（模拟低延迟对象传递）
- **更新者（主线程）**：从 SPSC 队列批量取 tick，应用到双副本订单簿，定期把快照 + journal 落 mmap
- **Strategy（线程 C）**：无锁读订单簿快照，价差超阈值发"信号"，并全程断言快照一致性（bid < ask）

## 组件

| 文件 | 说明 |
|------|------|
| `SPSC.h` | 单生产者单消费者无锁队列（指针语义，Vyukov 标准内存序） |
| `MPMC.h` | 多生产者多消费者无锁队列（每槽 version 状态机 + acquire/release 成对） |
| `tick.h` | 行情事件 Tick（Add/Modify/Delete，seq 全局递增） |
| `order_book.h` | 数组价格阶梯订单簿（买/卖各一张 ladder + 轻量订单表做撤单定位） |
| `double_buffer_book.h` | 双副本订单簿：增量 journal 回放 + 读者计数器 + seqlock |
| `market_data_feed.h` | 模拟行情源线程 |
| `strategy.h` | 策略线程：读快照、价差信号、一致性断言 |
| `mmap_persistence.h` | mmap 崩溃恢复：快照区 + journal 环形区，magic/head 原子 commit |
| `main.cpp` | 组装与运行 |

## 构建与运行

```bash
g++ -std=c++17 -O2 -pthread main.cpp -o demo
./demo            # 恢复已有 book.mmap 并续跑
./demo --fresh    # 删掉旧持久化文件，全新开始
./demo my.mmap    # 指定持久化文件
```

## 关键设计

### 双副本订单簿
- 更新线程独占写，策略线程无锁读**不可变快照**——可能旧，但内部一致
- 增量更新 + journal 回放：每个副本记录 `applied_seq`，落后时从 journal 补齐缺失 diff，不做全量拷贝
- 读者安全：每副本原子读者计数 + seqlock 封住 swap 竞态；更新者覆写某副本前先等该副本读者离开

### mmap 崩溃快速恢复
- 单文件双区：**快照区**（`magic` 原子 commit 标记）+ **journal 环形区**（`head` 原子 commit 点）
- 写序都是"先写数据 → `release store` 推进 commit 点"；崩溃只可能留下未提交的半成品，恢复时拒绝
- 进程崩溃恢复靠 page cache（免 msync）；断电级落盘靠写快照时的 `msync(MS_SYNC)`
- 恢复流程：校验快照 magic → 重建订单簿 → 重放 journal → 行情源接续 seq/order_id 续跑

### 一致性验证
- 策略线程全程断言 `bid < ask`，撕裂/竞态会触发 `abort`
- ThreadSanitizer / ASan+UBSan 零报告

## 面试可讲的点
- mmap 防进程崩溃、不防断电——`msync` 才落盘
- 交易所推送带 seq 的增量流，本地 journal 回放追赶，不是"按副本拉 diff"
- `release`/`acquire` 必须成对；普通 store 不携带 release 语义，commit 点应做成原子
- 数组价格阶梯 vs map：O(1) 更新 + 连续内存顺序扫描，常数极小
