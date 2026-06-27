// Real-world I/O simulation benchmarks with high latency variance.
// Three patterns: uniform random, bimodal (cache hit/miss), long-tail.
package agilepool_test

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agilepool "github.com/Yiming1997/agilePool/v2"
	"github.com/alitto/pond/v2"
	gopool "github.com/devchat-ai/gopool"
	"github.com/panjf2000/ants/v2"
)

const (
	VariableTaskNum    = 5e5  // 500K tasks
	VariableWorkerCap  = 1e4  // 10K workers
)

// ---------- Pattern 1: Uniform Random (5~50ms, avg ~27.5ms) ----------
// Simulates variable network/database calls.

func uniformIOTask() {
	// rand.IntN(46) → 0..45, +5 → 5..50 ms
	n := rand.IntN(46) + 5
	time.Sleep(time.Duration(n) * time.Millisecond)
}

func BenchmarkUniformGoroutines(b *testing.B) {
	var wg sync.WaitGroup
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			go func() {
				uniformIOTask()
				wg.Done()
			}()
		}
		wg.Wait()
	}
}

func BenchmarkUniformAgilePool(b *testing.B) {
	var wg sync.WaitGroup
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(VariableWorkerCap),
		agilepool.WithIdleContainerType(agilepool.MinHeapType),
	))
	defer pool.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			pool.Submit(agilepool.TaskFunc(func() error {
				uniformIOTask()
				wg.Done()
				return nil
			}))
		}
		wg.Wait()
	}
}

func BenchmarkUniformAnts(b *testing.B) {
	var wg sync.WaitGroup
	p, _ := ants.NewPool(VariableWorkerCap)
	defer p.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			_ = p.Submit(func() {
				uniformIOTask()
				wg.Done()
			})
		}
		wg.Wait()
	}
}

func BenchmarkUniformPond(b *testing.B) {
	var wg sync.WaitGroup
	pool := pond.NewPool(VariableWorkerCap)
	defer pool.StopAndWait()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			pool.Submit(func() {
				uniformIOTask()
				wg.Done()
			})
		}
		wg.Wait()
	}
}

func BenchmarkUniformGopool(b *testing.B) {
	var wg sync.WaitGroup
	pool := gopool.NewGoPool(VariableWorkerCap)
	defer pool.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			pool.AddTask(func() (interface{}, error) {
				uniformIOTask()
				wg.Done()
				return nil, nil
			})
		}
		wg.Wait()
	}
}

// ---------- Pattern 2: Bimodal (80% 1ms fast + 20% 100ms slow) ----------
// Simulates cache hit (fast path) vs cache miss / DB fallback (slow path).

func bimodalIOTask() {
	if rand.IntN(100) < 80 {
		time.Sleep(1 * time.Millisecond)  // 80% cache hit
	} else {
		time.Sleep(100 * time.Millisecond) // 20% cache miss
	}
}

func BenchmarkBimodalGoroutines(b *testing.B) {
	var wg sync.WaitGroup
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			go func() {
				bimodalIOTask()
				wg.Done()
			}()
		}
		wg.Wait()
	}
}

func BenchmarkBimodalAgilePool(b *testing.B) {
	var wg sync.WaitGroup
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(VariableWorkerCap),
		agilepool.WithIdleContainerType(agilepool.MinHeapType),
	))
	defer pool.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			pool.Submit(agilepool.TaskFunc(func() error {
				bimodalIOTask()
				wg.Done()
				return nil
			}))
		}
		wg.Wait()
	}
}

func BenchmarkBimodalAnts(b *testing.B) {
	var wg sync.WaitGroup
	p, _ := ants.NewPool(VariableWorkerCap)
	defer p.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			_ = p.Submit(func() {
				bimodalIOTask()
				wg.Done()
			})
		}
		wg.Wait()
	}
}

func BenchmarkBimodalPond(b *testing.B) {
	var wg sync.WaitGroup
	pool := pond.NewPool(VariableWorkerCap)
	defer pool.StopAndWait()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			pool.Submit(func() {
				bimodalIOTask()
				wg.Done()
			})
		}
		wg.Wait()
	}
}

func BenchmarkBimodalGopool(b *testing.B) {
	var wg sync.WaitGroup
	pool := gopool.NewGoPool(VariableWorkerCap)
	defer pool.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			pool.AddTask(func() (interface{}, error) {
				bimodalIOTask()
				wg.Done()
				return nil, nil
			})
		}
		wg.Wait()
	}
}

// ---------- Pattern 3: Long-Tail (60% 1-3ms, 30% 10-30ms, 10% 50-200ms) ----------
// Simulates real-world latency with occasional slow outliers (P99-style).

func longTailIOTask() {
	r := rand.IntN(100)
	switch {
	case r < 60:
		// 60% fast: 1-3ms
		time.Sleep(time.Duration(rand.IntN(3)+1) * time.Millisecond)
	case r < 90:
		// 30% medium: 10-30ms
		time.Sleep(time.Duration(rand.IntN(21)+10) * time.Millisecond)
	default:
		// 10% slow: 50-200ms (P90-P99 outliers)
		time.Sleep(time.Duration(rand.IntN(151)+50) * time.Millisecond)
	}
}

func BenchmarkLongTailGoroutines(b *testing.B) {
	var wg sync.WaitGroup
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			go func() {
				longTailIOTask()
				wg.Done()
			}()
		}
		wg.Wait()
	}
}

func BenchmarkLongTailAgilePool(b *testing.B) {
	var wg sync.WaitGroup
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(VariableWorkerCap),
		agilepool.WithIdleContainerType(agilepool.MinHeapType),
	))
	defer pool.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			pool.Submit(agilepool.TaskFunc(func() error {
				longTailIOTask()
				wg.Done()
				return nil
			}))
		}
		wg.Wait()
	}
}

func BenchmarkLongTailAnts(b *testing.B) {
	var wg sync.WaitGroup
	p, _ := ants.NewPool(VariableWorkerCap)
	defer p.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			_ = p.Submit(func() {
				longTailIOTask()
				wg.Done()
			})
		}
		wg.Wait()
	}
}

func BenchmarkLongTailPond(b *testing.B) {
	var wg sync.WaitGroup
	pool := pond.NewPool(VariableWorkerCap)
	defer pool.StopAndWait()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			pool.Submit(func() {
				longTailIOTask()
				wg.Done()
			})
		}
		wg.Wait()
	}
}

func BenchmarkLongTailGopool(b *testing.B) {
	var wg sync.WaitGroup
	pool := gopool.NewGoPool(VariableWorkerCap)
	defer pool.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			pool.AddTask(func() (interface{}, error) {
				longTailIOTask()
				wg.Done()
				return nil, nil
			})
		}
		wg.Wait()
	}
}

// ---------- Throughput variants (no wg.Wait) for the variable patterns ----------

func BenchmarkUniformThroughputAgilePool(b *testing.B) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(VariableWorkerCap),
		agilepool.WithIdleContainerType(agilepool.MinHeapType),
	))
	defer pool.Close()

	task := agilepool.TaskFunc(func() error {
		uniformIOTask()
		return nil
	})

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < VariableTaskNum; j++ {
			pool.Submit(task)
		}
	}
}

func BenchmarkUniformThroughputAnts(b *testing.B) {
	p, _ := ants.NewPool(VariableWorkerCap)
	defer p.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < VariableTaskNum; j++ {
			_ = p.Submit(uniformIOTask)
		}
	}
}

func BenchmarkUniformThroughputGopool(b *testing.B) {
	pool := gopool.NewGoPool(VariableWorkerCap)
	defer pool.Release()

	task := func() (interface{}, error) {
		uniformIOTask()
		return nil, nil
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < VariableTaskNum; j++ {
			pool.AddTask(task)
		}
	}
}

// ---------- Skewed task mix: 50% short + 30% medium + 20% long, partitioned ----------
// Simulates a service handling mixed request types where slow requests block workers.

func BenchmarkSkewedMixAgilePool(b *testing.B) {
	var wg sync.WaitGroup
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(VariableWorkerCap),
		agilepool.WithIdleContainerType(agilepool.MinHeapType),
	))
	defer pool.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			j := j // capture
			pool.Submit(agilepool.TaskFunc(func() error {
				mod := j % 10
				switch {
				case mod < 5:
					time.Sleep(2 * time.Millisecond)   // 50% fast
				case mod < 8:
					time.Sleep(30 * time.Millisecond)  // 30% medium
				default:
					time.Sleep(150 * time.Millisecond) // 20% slow
				}
				wg.Done()
				return nil
			}))
		}
		wg.Wait()
	}
}

func BenchmarkSkewedMixAnts(b *testing.B) {
	var wg sync.WaitGroup
	p, _ := ants.NewPool(VariableWorkerCap)
	defer p.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			j := j
			_ = p.Submit(func() {
				mod := j % 10
				switch {
				case mod < 5:
					time.Sleep(2 * time.Millisecond)
				case mod < 8:
					time.Sleep(30 * time.Millisecond)
				default:
					time.Sleep(150 * time.Millisecond)
				}
				wg.Done()
			})
		}
		wg.Wait()
	}
}

func BenchmarkSkewedMixGopool(b *testing.B) {
	var wg sync.WaitGroup
	pool := gopool.NewGoPool(VariableWorkerCap)
	defer pool.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			j := j
			pool.AddTask(func() (interface{}, error) {
				mod := j % 10
				switch {
				case mod < 5:
					time.Sleep(2 * time.Millisecond)
				case mod < 8:
					time.Sleep(30 * time.Millisecond)
				default:
					time.Sleep(150 * time.Millisecond)
				}
				wg.Done()
				return nil, nil
			})
		}
		wg.Wait()
	}
}

func BenchmarkSkewedMixPond(b *testing.B) {
	var wg sync.WaitGroup
	pool := pond.NewPool(VariableWorkerCap)
	defer pool.StopAndWait()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(VariableTaskNum)
		for j := 0; j < VariableTaskNum; j++ {
			j := j
			pool.Submit(func() {
				mod := j % 10
				switch {
				case mod < 5:
					time.Sleep(2 * time.Millisecond)
				case mod < 8:
					time.Sleep(30 * time.Millisecond)
				default:
					time.Sleep(150 * time.Millisecond)
				}
				wg.Done()
			})
		}
		wg.Wait()
	}
}

// ---------- Burst + variable latency combo ----------
// Simulates real traffic burst where task durations also vary.

func BenchmarkVariableBurstAgilePool(b *testing.B) {
	const (
		submitterCount = 5000
		tickInterval   = time.Millisecond
		ticksPerSec    = 1000
		numShards      = 10
	)

	phases := []phase{
		{ticks: 2 * ticksPerSec, tokens: 100},  // 0-2s base 100K/s
		{ticks: 2 * ticksPerSec, tokens: 800},  // 2-4s burst 800K/s
		{ticks: 2 * ticksPerSec, tokens: 100},  // 4-6s base
		{ticks: 2 * ticksPerSec, tokens: 800},  // 6-8s burst
		{ticks: 2 * ticksPerSec, tokens: 100},  // 8-10s base
	}

	for i := 0; i < b.N; i++ {
		b.ReportAllocs()
		pool := agilepool.NewPool(agilepool.NewConfig(
			agilepool.WithCleanPeriod(500*time.Millisecond),
			agilepool.WithTaskQueueSize(10000),
			agilepool.WithWorkerNumCapacity(10000),
			agilepool.WithIdleContainerType(agilepool.MinHeapType),
		))

		var submittedCount int64
		var submitWG sync.WaitGroup
		submittersPerShard := submitterCount / numShards
		for s := 0; s < numShards; s++ {
			tokenCh := make(chan struct{}, 5000)
			go dispenseTokens(b, s, tokenCh, phases, tickInterval)
			for g := 0; g < submittersPerShard; g++ {
				submitWG.Add(1)
				go func() {
					defer submitWG.Done()
					for range tokenCh {
						atomic.AddInt64(&submittedCount, 1)
						pool.Submit(agilepool.TaskFunc(func() error {
							// Variable I/O: 1-50ms random
							time.Sleep(time.Duration(rand.IntN(50)+1) * time.Millisecond)
							return nil
						}))
					}
				}()
			}
		}
		submitWG.Wait()
		pool.Wait()
		b.Logf("Total submitted tasks: %d", atomic.LoadInt64(&submittedCount))
		pool.Close()
	}
}

func BenchmarkVariableBurstGopool(b *testing.B) {
	const (
		submitterCount = 5000
		tickInterval   = time.Millisecond
		ticksPerSec    = 1000
		numShards      = 10
	)

	phases := []phase{
		{ticks: 2 * ticksPerSec, tokens: 100},
		{ticks: 2 * ticksPerSec, tokens: 800},
		{ticks: 2 * ticksPerSec, tokens: 100},
		{ticks: 2 * ticksPerSec, tokens: 800},
		{ticks: 2 * ticksPerSec, tokens: 100},
	}

	for i := 0; i < b.N; i++ {
		b.ReportAllocs()
		pool := gopool.NewGoPool(10000, gopool.WithTaskQueueSize(1000000))
		var submittedCount int64
		var submitWG sync.WaitGroup

		submittersPerShard := submitterCount / numShards
		for s := 0; s < numShards; s++ {
			tokenCh := make(chan struct{}, 5000)
			go dispenseTokens(b, s, tokenCh, phases, tickInterval)
			for g := 0; g < submittersPerShard; g++ {
				submitWG.Add(1)
				go func() {
					defer submitWG.Done()
					for range tokenCh {
						atomic.AddInt64(&submittedCount, 1)
						pool.AddTask(func() (interface{}, error) {
							time.Sleep(time.Duration(rand.IntN(50)+1) * time.Millisecond)
							return nil, nil
						})
					}
				}()
			}
		}
		submitWG.Wait()
		pool.Wait()
		pool.Release()
		b.Logf("Total submitted tasks: %d", atomic.LoadInt64(&submittedCount))
	}
}

func BenchmarkVariableBurstAnts(b *testing.B) {
	const (
		submitterCount = 5000
		tickInterval   = time.Millisecond
		ticksPerSec    = 1000
		numShards      = 10
	)

	phases := []phase{
		{ticks: 2 * ticksPerSec, tokens: 100},
		{ticks: 2 * ticksPerSec, tokens: 800},
		{ticks: 2 * ticksPerSec, tokens: 100},
		{ticks: 2 * ticksPerSec, tokens: 800},
		{ticks: 2 * ticksPerSec, tokens: 100},
	}

	for i := 0; i < b.N; i++ {
		b.ReportAllocs()
		p, _ := ants.NewPool(10000, ants.WithNonblocking(true))
		var submittedCount int64
		var submitWG sync.WaitGroup
		var taskWG sync.WaitGroup

		submittersPerShard := submitterCount / numShards
		for s := 0; s < numShards; s++ {
			tokenCh := make(chan struct{}, 5000)
			go dispenseTokens(b, s, tokenCh, phases, tickInterval)
			for g := 0; g < submittersPerShard; g++ {
				submitWG.Add(1)
				go func() {
					defer submitWG.Done()
					for range tokenCh {
						atomic.AddInt64(&submittedCount, 1)
						taskWG.Add(1)
						err := p.Submit(func() {
							time.Sleep(time.Duration(rand.IntN(50)+1) * time.Millisecond)
							taskWG.Done()
						})
						if err != nil {
							taskWG.Done()
						}
					}
				}()
			}
		}
		submitWG.Wait()
		taskWG.Wait()
		p.Release()
		b.Logf("Total submitted tasks: %d", atomic.LoadInt64(&submittedCount))
	}
}
