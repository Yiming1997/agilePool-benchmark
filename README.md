# agilePool-benchmark

The agilePool Performance Lab: scripts, configs, and results for benchmarking the goroutine pool.

## Environment

| Item | Value |
|------|-------|
| CPU | Intel(R) Core(TM) Ultra 9 275HX (24 cores) |
| Memory | 32 GB |
| OS | Microsoft Windows 11 家庭中文版 (10.0.26100) |
| Go | 1.23.4 |

## Benchmarks

### Burst Scenario

Simulates burst traffic patterns: base load (200k tasks/s) alternating with burst spikes (1.5M tasks/s) over a 10-second window (7.2M total tasks), using 10 shards to distribute the submission load.

*Scenario contributed by millsll.*

#### 1M Run (3-run average)

| Pool | Time | Memory (B/op) | Allocs |
|------|------|---------------|--------|
| AgilePool MinHeap | 13.98s | 83.1 MB | 1.47M |
| AgilePool LinkedList | 13.95s | 89.6 MB | 2.15M |
| AgilePool Slice | 13.96s | 106.3 MB | 1.52M |
| AgilePool RingQueue | 13.98s | 75.4 MB | 1.44M |
| AgilePool Multi MinHeap ⚡ | **13.78s** | **42.0 MB** 🏆 | **897.8K** |
| AgilePool Multi LinkedList ⚡ | **13.89s** | 49.7 MB | 1.29M |
| Ants | 14.02s | 127.1 MB | 7.43M |
| **Pond** 💀 | **13.03s** | **1.79 GB** | **44.6M** |

#### 10M Run (3-run average)

| Pool | Time | Memory (B/op) | Allocs |
|------|------|---------------|--------|
| AgilePool MinHeap | 14.01s | 77.2 MB | 1.29M |
| AgilePool LinkedList | 14.02s | 94.8 MB | 2.19M |
| Ants | 14.15s | 133.5 MB | 7.43M |
| **Pond** 💀 | **15.04s** | **1.86 GB** | **44.3M** |

### Pool Sequential (Submit + Wait)

Submits N tasks sequentially with a WaitGroup, each task sleeping 10ms. Tests end-to-end throughput including worker scheduling and task execution.

#### 1M Tasks (3-run average)

| Pool | Time | Memory (B/op) | Allocs |
|------|------|---------------|--------|
| **AgilePool Multi LinkedList** 🏆 | **0.407s** | 54.5 MB | 1.20M |
| AgilePool Multi MinHeap | 0.430s | 54.9 MB | 1.15M |
| AgilePool MinHeap | 0.509s | 57.8 MB | 1.42M |
| AntsMultiPool | 0.482s | **28.1 MB** 🏆 | 1.18M |
| AgilePool LinkedList | 0.560s | 64.1 MB | 1.70M |
| AgilePool RingQueue | 0.585s | 59.6 MB | 1.55M |
| AgilePool Slice | 0.585s | 66.6 MB | 1.53M |
| AntsPool | 0.683s | 27.0 MB | 1.15M |
| **Pond** 💀 | **1.308s** | **339 MB** | **9.02M** |

#### 10M Tasks (3-run average)

| Pool | Time | Memory (B/op) | Allocs |
|------|------|---------------|--------|
| **AgilePool Multi MinHeap** 🏆 | **2.47s** | 201 MB | 10.2M |
| AgilePool Multi LinkedList | 2.48s | **200 MB** | 10.2M |
| AgilePool MinHeap | 3.48s | 494 MB | 12.9M |
| AgilePool LinkedList | 4.43s | 617 MB | 17.0M |
| AgilePool RingQueue | 4.60s | 568 MB | 14.7M |
| AgilePool Slice | 4.99s | 691 MB | 15.3M |
| AntsMultiPool | 5.31s | 173 MB | **10.2M** |
| AntsPool | 7.34s | **170 MB** 🏆 | 10.2M |
| **Pond** 💀 | **15.28s** | **3.38 GB** | **90.2M** |

### Throughput (Submit only, no wait)

Measures pure submission throughput without waiting for task completion. Tasks are submitted as fast as possible.

#### 1M Tasks (3-run average)

| Pool | Time | Memory (B/op) | Allocs |
|------|------|---------------|--------|
| **AgilePool Multi MinHeap** ⚡ | **0.034s** | 31.0 MB | **529** |
| AgilePool Multi LinkedList | 0.037s | 31.0 MB | **497** |
| AgilePool RingQueue | 0.405s | 40.7 MB | 0.40M |
| AgilePool LinkedList | 0.426s | 43.8 MB | 0.63M |
| AgilePool MinHeap | 0.445s | 38.7 MB | 0.42M |
| AgilePool Slice | 0.457s | 50.5 MB | 0.53M |
| AntsMultiPool | 0.458s | **10.3 MB** 🏆 | 0.16M |
| AntsPool | 0.650s | 11.3 MB | 0.16M |
| **Pond** 💀 | **1.199s** | **324 MB** | **8.01M** |

#### 10M Tasks (3-run average)

| Pool | Time | Memory (B/op) | Allocs |
|------|------|---------------|--------|
| **AgilePool Multi MinHeap** ⚡ | **2.26s** | 52.1 MB | **163.8K** |
| AgilePool Multi LinkedList | 2.23s | 47.1 MB | 185.9K |
| AgilePool LinkedList | 3.76s | 419 MB | 5.01M |
| AgilePool Slice | 4.27s | 495 MB | 4.23M |
| AntsMultiPool | 4.29s | **12.8 MB** 🏆 | 182.2K |
| AgilePool RingQueue | 4.31s | 418 MB | 4.23M |
| AgilePool MinHeap | 4.69s | 403 MB | 4.08M |
| AntsPool | 6.90s | 16.3 MB | 206.1K |
| **Pond** 💀 | **15.10s** | **3.38 GB** | **80.1M** |

### Parallel (b.RunParallel)

Uses `b.RunParallel` to submit tasks from multiple goroutines concurrently.

| Pool | Time (1M) | Time (10M) |
|------|-----------|------------|
| AgilePool MinHeap | 27.4μs | 55.8μs |
| AgilePool LinkedList | 27.3μs | 32.1μs |
| AgilePool Slice | 26.9μs | 28.5μs |
| AgilePool RingQueue | 24.3μs | 23.6μs |
| AgilePool Multi MinHeap | 35.7μs | 32.9μs |
| AgilePool Multi LinkedList | 37.0μs | 32.6μs |
| AntsPool | 29.7μs | 24.4μs |
| **AntsMultiPool** 🐌 | 10.2ms | 9.96ms |
| **Pond** 🐌 | 10.2ms | 10.3ms |

> Note: AntsMultiPool and Pond have ~10ms startup overhead in Parallel mode.

### Scalability (1M → 10M)

| Pool | 1M Time | 10M Time | Scale Factor |
|------|---------|----------|-------------|
| AgilePool Multi LinkedList | 0.407s | 2.48s | **6.1x** ✅ |
| AgilePool Multi MinHeap | 0.430s | 2.47s | **5.7x** ✅ |
| AgilePool MinHeap | 0.509s | 3.48s | **6.8x** ✅ |
| AntsMultiPool | 0.482s | 5.31s | **11.0x** 🔻 |
| AntsPool | 0.683s | 7.34s | **10.7x** 🔻 |
| **Pond** | **1.308s** | **15.28s** | **11.7x** 🔻 |

## Key Findings

1. **Multi-pool wins at scale**: AgilePool Multi is 2x faster than AntsMultiPool at 10M tasks, with comparable memory.
2. **Pond has severe memory issues**: Burst scenario consumes 1.86 GB (vs 77 MB for AgilePool). Throughput at 10M hits 3.38 GB.
3. **AgilePool single-pool memory**: Chunked buffer allocates ~400-690 MB at 10M tasks, higher than Ants (~170 MB). This is by design — the chunked list trades memory for lock-free batch operations.
4. **AgilePool Multi eliminates chunked-buffer overhead**: At 10M Throughput, allocation count drops from 4M (single pool) to 164K (multi pool) — almost zero per-task overhead.
5. **Burst scenario**: All pools perform similarly in absolute time (dominated by the 10s simulation window), but Pond uses 20x more memory than AgilePool.
6. **Parallel mode**: AgilePool and single AntsPool are microsecond-fast. AntsMultiPool and Pond have ~10ms cold-start latency.

## Running

```bash
# Run all benchmarks (1 iteration each)
go test -bench=. -benchtime=1x

# Run 3 iterations for average
go test -bench=. -benchtime=1x -count=3

# Run specific pool benchmarks
go test -bench="AgilePool|Ants|Pond" -benchtime=1x -count=3

# Skip Pond (avoid OOM on large runs)
go test -bench="(AgilePool|Ants|Goroutine|Channel|ErrGroup|Semaphore)" -benchtime=1x -count=3
```
