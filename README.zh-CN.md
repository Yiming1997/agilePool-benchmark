# agilePool-benchmark

agilePool 性能实验室：用于基准测试 goroutine 池的脚本、配置和结果。

## 测试环境

| 项目 | 值 |
|------|-----|
| CPU | Intel(R) Core(TM) Ultra 9 275HX（24 核） |
| 内存 | 32 GB |
| 操作系统 | Microsoft Windows 11 家庭中文版 (10.0.26100) |
| Go 版本 | 1.23.4 |

## 基准测试

### 突发场景（Burst）

模拟突发流量模式：基础负载（20万 tasks/s）与突发峰值（150万 tasks/s）在 10 秒窗口内交替（共 720 万 tasks），使用 10 个分片分摊提交压力。

*场景由 millsll 贡献。*

#### 1M 任务（3 次平均）

| 池 | 耗时 | 内存 (B/op) | 分配次数 |
|----|------|-------------|---------|
| AgilePool MinHeap | 13.98s | 83.1 MB | 1.47M |
| AgilePool LinkedList | 13.95s | 89.6 MB | 2.15M |
| AgilePool Slice | 13.96s | 106.3 MB | 1.52M |
| AgilePool RingQueue | 13.98s | 75.4 MB | 1.44M |
| AgilePool Multi MinHeap ⚡ | **13.78s** | **42.0 MB** 🏆 | **897.8K** |
| AgilePool Multi LinkedList ⚡ | **13.89s** | 49.7 MB | 1.29M |
| Ants | 14.02s | 127.1 MB | 7.43M |
| **Pond** 💀 | **13.03s** | **1.79 GB** | **44.6M** |

#### 10M 任务（3 次平均）

| 池 | 耗时 | 内存 (B/op) | 分配次数 |
|----|------|-------------|---------|
| AgilePool MinHeap | 14.01s | 77.2 MB | 1.29M |
| AgilePool LinkedList | 14.02s | 94.8 MB | 2.19M |
| Ants | 14.15s | 133.5 MB | 7.43M |
| **Pond** 💀 | **15.04s** | **1.86 GB** | **44.3M** |

### 池顺序提交（Submit + Wait）

顺序提交 N 个任务（每个任务 sleep 10ms），等待全部完成。测试端到端吞吐量，包含 worker 调度和任务执行时间。

#### 1M 任务（3 次平均）

| 池 | 耗时 | 内存 (B/op) | 分配次数 |
|----|------|-------------|---------|
| **AgilePool Multi LinkedList** 🏆 | **0.407s** | 54.5 MB | 1.20M |
| AgilePool Multi MinHeap | 0.430s | 54.9 MB | 1.15M |
| AntsMultiPool | 0.482s | **28.1 MB** 🏆 | 1.18M |
| AgilePool MinHeap | 0.509s | 57.8 MB | 1.42M |
| AgilePool LinkedList | 0.560s | 64.1 MB | 1.70M |
| AgilePool RingQueue | 0.585s | 59.6 MB | 1.55M |
| AgilePool Slice | 0.585s | 66.6 MB | 1.53M |
| AntsPool | 0.683s | 27.0 MB | 1.15M |
| **Pond** 💀 | **1.308s** | **339 MB** | **9.02M** |

#### 10M 任务（3 次平均）

| 池 | 耗时 | 内存 (B/op) | 分配次数 |
|----|------|-------------|---------|
| **AgilePool Multi MinHeap** 🏆 | **2.47s** | 201 MB | 10.2M |
| AgilePool Multi LinkedList | 2.48s | **200 MB** | 10.2M |
| AgilePool MinHeap | 3.48s | 494 MB | 12.9M |
| AgilePool LinkedList | 4.43s | 617 MB | 17.0M |
| AgilePool RingQueue | 4.60s | 568 MB | 14.7M |
| AgilePool Slice | 4.99s | 691 MB | 15.3M |
| AntsMultiPool | 5.31s | 173 MB | **10.2M** |
| AntsPool | 7.34s | **170 MB** 🏆 | 10.2M |
| **Pond** 💀 | **15.28s** | **3.38 GB** | **90.2M** |

### 吞吐量（纯提交，无需等待）

仅测量提交速度，不等待任务完成。尽可能快地提交任务。

#### 1M 任务（3 次平均）

| 池 | 耗时 | 内存 (B/op) | 分配次数 |
|----|------|-------------|---------|
| **AgilePool Multi MinHeap** ⚡ | **0.034s** | 31.0 MB | **529** |
| AgilePool Multi LinkedList | 0.037s | 31.0 MB | **497** |
| AgilePool RingQueue | 0.405s | 40.7 MB | 0.40M |
| AgilePool LinkedList | 0.426s | 43.8 MB | 0.63M |
| AgilePool MinHeap | 0.445s | 38.7 MB | 0.42M |
| AgilePool Slice | 0.457s | 50.5 MB | 0.53M |
| AntsMultiPool | 0.458s | **10.3 MB** 🏆 | 0.16M |
| AntsPool | 0.650s | 11.3 MB | 0.16M |
| **Pond** 💀 | **1.199s** | **324 MB** | **8.01M** |

#### 10M 任务（3 次平均）

| 池 | 耗时 | 内存 (B/op) | 分配次数 |
|----|------|-------------|---------|
| **AgilePool Multi MinHeap** ⚡ | **2.26s** | 52.1 MB | **163.8K** |
| AgilePool Multi LinkedList | 2.23s | 47.1 MB | 185.9K |
| AgilePool LinkedList | 3.76s | 419 MB | 5.01M |
| AgilePool Slice | 4.27s | 495 MB | 4.23M |
| AntsMultiPool | 4.29s | **12.8 MB** 🏆 | 182.2K |
| AgilePool RingQueue | 4.31s | 418 MB | 4.23M |
| AgilePool MinHeap | 4.69s | 403 MB | 4.08M |
| AntsPool | 6.90s | 16.3 MB | 206.1K |
| **Pond** 💀 | **15.10s** | **3.38 GB** | **80.1M** |

### 并行（b.RunParallel）

使用 `b.RunParallel` 从多个 goroutine 并发提交任务。

| 池 | 耗时 (1M) | 耗时 (10M) |
|----|-----------|------------|
| AgilePool MinHeap | 27.4μs | 55.8μs |
| AgilePool LinkedList | 27.3μs | 32.1μs |
| AgilePool Slice | 26.9μs | 28.5μs |
| AgilePool RingQueue | 24.3μs | 23.6μs |
| AgilePool Multi MinHeap | 35.7μs | 32.9μs |
| AgilePool Multi LinkedList | 37.0μs | 32.6μs |
| AntsPool | 29.7μs | 24.4μs |
| **AntsMultiPool** 🐌 | 10.2ms | 9.96ms |
| **Pond** 🐌 | 10.2ms | 10.3ms |

> 注：AntsMultiPool 和 Pond 在 Parallel 模式下存在约 10ms 的启动开销。

### 扩展性（1M → 10M）

| 池 | 1M 耗时 | 10M 耗时 | 扩展比 |
|----|---------|----------|--------|
| AgilePool Multi LinkedList | 0.407s | 2.48s | **6.1x** ✅ |
| AgilePool Multi MinHeap | 0.430s | 2.47s | **5.7x** ✅ |
| AgilePool MinHeap | 0.509s | 3.48s | **6.8x** ✅ |
| AntsMultiPool | 0.482s | 5.31s | **11.0x** 🔻 |
| AntsPool | 0.683s | 7.34s | **10.7x** 🔻 |
| **Pond** | **1.308s** | **15.28s** | **11.7x** 🔻 |

## 关键发现

1. **多池在大规模下胜出**：10M 任务时 AgilePool Multi 比 AntsMultiPool 快 2 倍，内存基本持平。
2. **Pond 存在严重内存问题**：突发场景消耗 1.86 GB（AgilePool 仅 77 MB）。10M 吞吐量达到 3.38 GB。
3. **AgilePool 单池内存**：分块缓冲在 10M 任务时分配约 400-690 MB，高于 Ants（约 170 MB）。这是设计取舍——分块链表用内存换取无锁批量操作。
4. **AgilePool Multi 消除分块缓冲开销**：10M 吞吐量下，分配次数从 400 万（单池）降至 16.4 万（多池）——每个任务几乎零开销。
5. **突发场景**：各池绝对耗时相近（由 10 秒模拟窗口主导），但 Pond 内存是 AgilePool 的 20 倍。
6. **并行模式**：AgilePool 和单 AntsPool 微秒级完成。AntsMultiPool 和 Pond 有约 10ms 冷启动延迟。

## 运行方法

```bash
# 运行所有基准测试（各 1 次迭代）
go test -bench=. -benchtime=1x

# 运行 3 次取平均
go test -bench=. -benchtime=1x -count=3

# 运行特定池的基准测试
go test -bench="AgilePool|Ants|Pond" -benchtime=1x -count=3

# 跳过 Pond（避免大任务 OOM）
go test -bench="(AgilePool|Ants|Goroutine|Channel|ErrGroup|Semaphore)" -benchtime=1x -count=3
```
