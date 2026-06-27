// Burst benchmark scenario contributed by millsll.
// Simulates burst traffic patterns: base load (200k tasks/s) alternating
// with burst spikes (1.5M tasks/s) over a 10-second window, using 10 shards
// to distribute the submission load.

package agilepool_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agilepool "github.com/Yiming1997/agilePool/v2"
	"github.com/alitto/pond/v2"
	gopool "github.com/devchat-ai/gopool"
	"github.com/panjf2000/ants/v2"
)

type phase struct {
	ticks  int
	tokens int
}

// dispenseTokens dispatches tokens at a controlled rate per phase, then closes the channel.
func dispenseTokens(b *testing.B, shard int, tokenCh chan<- struct{}, phases []phase, tickInterval time.Duration) {
	for _, p := range phases {
		for tick := 0; tick < p.ticks; tick++ {
			for t := 0; t < p.tokens; t++ {
				tokenCh <- struct{}{}
			}
			time.Sleep(tickInterval)
		}
	}
	close(tokenCh)
}

// submitTasks spawns submitters that read tokens from tokenCh and submit tasks to the pool.
func submitTasks(pool *agilepool.Pool, tokenCh <-chan struct{}, submitters int, submitWG *sync.WaitGroup, submittedCount *int64) {
	for g := 0; g < submitters; g++ {
		submitWG.Add(1)
		go func() {
			defer submitWG.Done()
			for range tokenCh {
				atomic.AddInt64(submittedCount, 1)
				pool.Submit(agilepool.TaskFunc(func() error {
					time.Sleep(10 * time.Millisecond)
					return nil
				}))
			}
		}()
	}
}

// burst 20w ~ 150w tasks per sec, 10 shards
func BenchmarkAgilePoolBurstMinHeap(b *testing.B) {
	const (
		submitterCount  = 20000   // 并发提交
		baseRatePerSec  = 200000  // 基础速率/s
		burstRatePerSec = 1500000 // 突发速率/s
		tickInterval    = time.Millisecond
		ticksPerSec     = int(time.Second / tickInterval) // 1000
		basePerTick     = baseRatePerSec / ticksPerSec    // 200
		burstPerTick    = burstRatePerSec / ticksPerSec   // 1500
		numShards       = 10                              // 分片(单chan无法支持大量submitter)
	)

	phases := []phase{
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},  // 0-2s  base
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards}, // 2-4s  burst  ← spike 1
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},  // 4-6s  base
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards}, // 6-8s  burst  ← spike 2
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},  // 8-10s base
	}

	for i := 0; i < b.N; i++ {
		b.ReportAllocs()
		pool := agilepool.NewPool(agilepool.NewConfig(
			agilepool.WithCleanPeriod(500*time.Millisecond),
			agilepool.WithTaskQueueSize(10000),
			agilepool.WithWorkerNumCapacity(20000),
			agilepool.WithIdleContainerType(agilepool.MinHeapType),
		))

		// 10 shards, each handles 1/10 of tokens and submitters
		submittersPerShard := submitterCount / numShards

		var submittedCount int64
		var submitWG sync.WaitGroup
		for s := 0; s < numShards; s++ {
			tokenCh := make(chan struct{}, 10000)
			go dispenseTokens(b, s, tokenCh, phases, tickInterval)
			submitTasks(pool, tokenCh, submittersPerShard, &submitWG, &submittedCount)
		}

		submitWG.Wait()
		pool.Wait()
		b.Logf("Total submitted tasks: %d", atomic.LoadInt64(&submittedCount))
		pool.Close()
	}
}

func BenchmarkAgilePoolBurstLinkedList(b *testing.B) {
	const (
		submitterCount  = 20000   // 并发提交
		baseRatePerSec  = 200000  // 基础速率/s
		burstRatePerSec = 1500000 // 突发速率/s
		tickInterval    = time.Millisecond
		ticksPerSec     = int(time.Second / tickInterval) // 1000
		basePerTick     = baseRatePerSec / ticksPerSec    // 200
		burstPerTick    = burstRatePerSec / ticksPerSec   // 1500
		numShards       = 10                              // 分片(单chan无法支持大量submitter)
	)

	phases := []phase{
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},  // 0-2s  base
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards}, // 2-4s  burst  ← spike 1
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},  // 4-6s  base
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards}, // 6-8s  burst  ← spike 2
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},  // 8-10s base
	}

	for i := 0; i < b.N; i++ {
		b.ReportAllocs()
		pool := agilepool.NewPool(agilepool.NewConfig(
			agilepool.WithCleanPeriod(500*time.Millisecond),
			agilepool.WithTaskQueueSize(10000),
			agilepool.WithWorkerNumCapacity(20000),
			agilepool.WithIdleContainerType(agilepool.LinkedListType),
		))

		// 10 shards, each handles 1/10 of tokens and submitters
		submittersPerShard := submitterCount / numShards

		var submittedCount int64
		var submitWG sync.WaitGroup
		for s := 0; s < numShards; s++ {
			tokenCh := make(chan struct{}, 10000)
			go dispenseTokens(b, s, tokenCh, phases, tickInterval)
			submitTasks(pool, tokenCh, submittersPerShard, &submitWG, &submittedCount)
		}

		submitWG.Wait()
		pool.Wait()
		b.Logf("Total submitted tasks: %d", atomic.LoadInt64(&submittedCount))
		pool.Close()
	}
}

func BenchmarkAntsBurst(b *testing.B) {
	const (
		submitterCount  = 20000
		baseRatePerSec  = 200000
		burstRatePerSec = 1500000
		tickInterval    = time.Millisecond
		ticksPerSec     = int(time.Second / tickInterval)
		basePerTick     = baseRatePerSec / ticksPerSec
		burstPerTick    = burstRatePerSec / ticksPerSec
		numShards       = 10
	)

	phases := []phase{
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
	}

	for i := 0; i < b.N; i++ {
		b.ReportAllocs()
		p, _ := ants.NewPool(20000, ants.WithNonblocking(true))
		var submittedCount int64
		var submitWG sync.WaitGroup
		var taskWG sync.WaitGroup

		submittersPerShard := submitterCount / numShards
		for s := 0; s < numShards; s++ {
			tokenCh := make(chan struct{}, 10000)
			go dispenseTokens(b, s, tokenCh, phases, tickInterval)
			for g := 0; g < submittersPerShard; g++ {
				submitWG.Add(1)
				go func() {
					defer submitWG.Done()
					for range tokenCh {
						atomic.AddInt64(&submittedCount, 1)
						taskWG.Add(1)
						err := p.Submit(func() {
							time.Sleep(10 * time.Millisecond)
							taskWG.Done()
						})
						if err != nil {
							taskWG.Done() // compensate: task not accepted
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

func BenchmarkPondBurst(b *testing.B) {
	const (
		submitterCount  = 20000
		baseRatePerSec  = 200000
		burstRatePerSec = 1500000
		tickInterval    = time.Millisecond
		ticksPerSec     = int(time.Second / tickInterval)
		basePerTick     = baseRatePerSec / ticksPerSec
		burstPerTick    = burstRatePerSec / ticksPerSec
		numShards       = 10
	)

	phases := []phase{
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
	}

	for i := 0; i < b.N; i++ {
		b.ReportAllocs()
		pool := pond.NewPool(20000, pond.WithQueueSize(10000000))
		var submittedCount int64
		var submitWG sync.WaitGroup

		submittersPerShard := submitterCount / numShards
		for s := 0; s < numShards; s++ {
			tokenCh := make(chan struct{}, 10000)
			go dispenseTokens(b, s, tokenCh, phases, tickInterval)
			for g := 0; g < submittersPerShard; g++ {
				submitWG.Add(1)
				go func() {
					defer submitWG.Done()
					for range tokenCh {
						atomic.AddInt64(&submittedCount, 1)
						pool.Submit(func() {
							time.Sleep(10 * time.Millisecond)
						})
					}
				}()
			}
		}

		submitWG.Wait()
		pool.StopAndWait()
		b.Logf("Total submitted tasks: %d", atomic.LoadInt64(&submittedCount))
	}
}

func BenchmarkGopoolBurst(b *testing.B) {
	const (
		submitterCount  = 20000
		baseRatePerSec  = 200000
		burstRatePerSec = 1500000
		tickInterval    = time.Millisecond
		ticksPerSec     = int(time.Second / tickInterval)
		basePerTick     = baseRatePerSec / ticksPerSec
		burstPerTick    = burstRatePerSec / ticksPerSec
		numShards       = 10
	)

	phases := []phase{
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
	}

	for i := 0; i < b.N; i++ {
		b.ReportAllocs()
		pool := gopool.NewGoPool(20000, gopool.WithTaskQueueSize(10000000))
		var submittedCount int64
		var submitWG sync.WaitGroup

		submittersPerShard := submitterCount / numShards
		for s := 0; s < numShards; s++ {
			tokenCh := make(chan struct{}, 10000)
			go dispenseTokens(b, s, tokenCh, phases, tickInterval)
			for g := 0; g < submittersPerShard; g++ {
				submitWG.Add(1)
				go func() {
					defer submitWG.Done()
					for range tokenCh {
						atomic.AddInt64(&submittedCount, 1)
						pool.AddTask(func() (interface{}, error) {
							time.Sleep(10 * time.Millisecond)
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

func BenchmarkAgilePoolBurstSlice(b *testing.B) {
	const (
		submitterCount  = 20000
		baseRatePerSec  = 200000
		burstRatePerSec = 1500000
		tickInterval    = time.Millisecond
		ticksPerSec     = int(time.Second / tickInterval)
		basePerTick     = baseRatePerSec / ticksPerSec
		burstPerTick    = burstRatePerSec / ticksPerSec
		numShards       = 10
	)

	phases := []phase{
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
	}

	for i := 0; i < b.N; i++ {
		b.ReportAllocs()
		pool := agilepool.NewPool(agilepool.NewConfig(
			agilepool.WithCleanPeriod(500*time.Millisecond),
			agilepool.WithTaskQueueSize(10000),
			agilepool.WithWorkerNumCapacity(20000),
			agilepool.WithIdleContainerType(agilepool.SliceType),
		))

		submittersPerShard := submitterCount / numShards

		var submittedCount int64
		var submitWG sync.WaitGroup
		for s := 0; s < numShards; s++ {
			tokenCh := make(chan struct{}, 10000)
			go dispenseTokens(b, s, tokenCh, phases, tickInterval)
			submitTasks(pool, tokenCh, submittersPerShard, &submitWG, &submittedCount)
		}

		submitWG.Wait()
		pool.Wait()
		b.Logf("Total submitted tasks: %d", atomic.LoadInt64(&submittedCount))
		pool.Close()
	}
}

func BenchmarkAgilePoolBurstRingQueue(b *testing.B) {
	const (
		submitterCount  = 20000
		baseRatePerSec  = 200000
		burstRatePerSec = 1500000
		tickInterval    = time.Millisecond
		ticksPerSec     = int(time.Second / tickInterval)
		basePerTick     = baseRatePerSec / ticksPerSec
		burstPerTick    = burstRatePerSec / ticksPerSec
		numShards       = 10
	)

	phases := []phase{
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
	}

	for i := 0; i < b.N; i++ {
		b.ReportAllocs()
		pool := agilepool.NewPool(agilepool.NewConfig(
			agilepool.WithCleanPeriod(500*time.Millisecond),
			agilepool.WithTaskQueueSize(10000),
			agilepool.WithWorkerNumCapacity(20000),
			agilepool.WithIdleContainerType(agilepool.RingQueueType),
		))

		submittersPerShard := submitterCount / numShards

		var submittedCount int64
		var submitWG sync.WaitGroup
		for s := 0; s < numShards; s++ {
			tokenCh := make(chan struct{}, 10000)
			go dispenseTokens(b, s, tokenCh, phases, tickInterval)
			submitTasks(pool, tokenCh, submittersPerShard, &submitWG, &submittedCount)
		}

		submitWG.Wait()
		pool.Wait()
		b.Logf("Total submitted tasks: %d", atomic.LoadInt64(&submittedCount))
		pool.Close()
	}
}

func BenchmarkAgilePoolBurstMultiMinHeap(b *testing.B) {
	const (
		submitterCount  = 20000
		baseRatePerSec  = 200000
		burstRatePerSec = 1500000
		tickInterval    = time.Millisecond
		ticksPerSec     = int(time.Second / tickInterval)
		basePerTick     = baseRatePerSec / ticksPerSec
		burstPerTick    = burstRatePerSec / ticksPerSec
		numShards       = 10
		numPools        = 10
	)

	phases := []phase{
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
	}

	for i := 0; i < b.N; i++ {
		b.ReportAllocs()
		pools := make([]*agilepool.Pool, numPools)
		for p := 0; p < numPools; p++ {
			pools[p] = agilepool.NewPool(agilepool.NewConfig(
				agilepool.WithCleanPeriod(500*time.Millisecond),
				agilepool.WithTaskQueueSize(10000),
				agilepool.WithWorkerNumCapacity(20000/int64(numPools)),
				agilepool.WithIdleContainerType(agilepool.MinHeapType),
			))
		}

		submittersPerShard := submitterCount / numShards

		var submittedCount int64
		var rr uint64
		var submitWG sync.WaitGroup
		for s := 0; s < numShards; s++ {
			tokenCh := make(chan struct{}, 10000)
			go dispenseTokens(b, s, tokenCh, phases, tickInterval)
			for g := 0; g < submittersPerShard; g++ {
				submitWG.Add(1)
				go func() {
					defer submitWG.Done()
					for range tokenCh {
						atomic.AddInt64(&submittedCount, 1)
						pool := pools[int(atomic.AddUint64(&rr, 1)%uint64(numPools))]
						pool.Submit(agilepool.TaskFunc(func() error {
							time.Sleep(10 * time.Millisecond)
							return nil
						}))
					}
				}()
			}
		}

		submitWG.Wait()
		for _, p := range pools {
			p.Wait()
			p.Close()
		}
		b.Logf("Total submitted tasks: %d", atomic.LoadInt64(&submittedCount))
	}
}

func BenchmarkAgilePoolBurstMultiLinkedList(b *testing.B) {
	const (
		submitterCount  = 20000
		baseRatePerSec  = 200000
		burstRatePerSec = 1500000
		tickInterval    = time.Millisecond
		ticksPerSec     = int(time.Second / tickInterval)
		basePerTick     = baseRatePerSec / ticksPerSec
		burstPerTick    = burstRatePerSec / ticksPerSec
		numShards       = 10
		numPools        = 10
	)

	phases := []phase{
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: burstPerTick / numShards},
		{ticks: 2 * ticksPerSec, tokens: basePerTick / numShards},
	}

	for i := 0; i < b.N; i++ {
		b.ReportAllocs()
		pools := make([]*agilepool.Pool, numPools)
		for p := 0; p < numPools; p++ {
			pools[p] = agilepool.NewPool(agilepool.NewConfig(
				agilepool.WithCleanPeriod(500*time.Millisecond),
				agilepool.WithTaskQueueSize(10000),
				agilepool.WithWorkerNumCapacity(20000/int64(numPools)),
				agilepool.WithIdleContainerType(agilepool.LinkedListType),
			))
		}

		submittersPerShard := submitterCount / numShards

		var submittedCount int64
		var rr uint64
		var submitWG sync.WaitGroup
		for s := 0; s < numShards; s++ {
			tokenCh := make(chan struct{}, 10000)
			go dispenseTokens(b, s, tokenCh, phases, tickInterval)
			for g := 0; g < submittersPerShard; g++ {
				submitWG.Add(1)
				go func() {
					defer submitWG.Done()
					for range tokenCh {
						atomic.AddInt64(&submittedCount, 1)
						pool := pools[int(atomic.AddUint64(&rr, 1)%uint64(numPools))]
						pool.Submit(agilepool.TaskFunc(func() error {
							time.Sleep(10 * time.Millisecond)
							return nil
						}))
					}
				}()
			}
		}

		submitWG.Wait()
		for _, p := range pools {
			p.Wait()
			p.Close()
		}
		b.Logf("Total submitted tasks: %d", atomic.LoadInt64(&submittedCount))
	}
}
