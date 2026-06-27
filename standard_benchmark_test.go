// MIT License
//
// Copyright (c) 2018 Andy Pan
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package agilepool_test

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"

	agilepool "github.com/Yiming1997/agilePool/v2"
	"github.com/alitto/pond/v2"
	gopool "github.com/devchat-ai/gopool"
	"github.com/panjf2000/ants/v2"
)

const (
	RunTimes           = 10e6
	PoolCap            = 5e4
	BenchParam         = 10
	DefaultExpiredTime = 10 * time.Second
)

func demoFunc() {
	time.Sleep(time.Duration(BenchParam) * time.Millisecond)
}

func demoPoolFunc(args any) {
	n := args.(int)
	time.Sleep(time.Duration(n) * time.Millisecond)
}

func demoPoolFuncInt(n int) {
	time.Sleep(time.Duration(n) * time.Millisecond)
}

var stopLongRunningFunc int32

func longRunningFunc() {
	for atomic.LoadInt32(&stopLongRunningFunc) == 0 {
		runtime.Gosched()
	}
}

func longRunningPoolFunc(arg any) {
	<-arg.(chan struct{})
}

func longRunningPoolFuncCh(ch chan struct{}) {
	<-ch
}

// benchTask is a reusable agilePool task for throughput benchmarks.
var benchTask agilepool.TaskFunc = func() error {
	time.Sleep(time.Duration(BenchParam) * time.Millisecond)
	return nil
}

// ------------- Reference Baselines -------------

func BenchmarkGoroutines(b *testing.B) {
	var wg sync.WaitGroup
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		wg.Add(RunTimes)
		for j := 0; j < RunTimes; j++ {
			go func() {
				demoFunc()
				wg.Done()
			}()
		}
		wg.Wait()
	}
}

func BenchmarkChannel(b *testing.B) {
	var wg sync.WaitGroup
	sema := make(chan struct{}, PoolCap)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(RunTimes)
		for j := 0; j < RunTimes; j++ {
			sema <- struct{}{}
			go func() {
				demoFunc()
				<-sema
				wg.Done()
			}()
		}
		wg.Wait()
	}
}

func BenchmarkErrGroup(b *testing.B) {
	var wg sync.WaitGroup
	var pool errgroup.Group
	pool.SetLimit(PoolCap)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(RunTimes)
		for j := 0; j < RunTimes; j++ {
			pool.Go(func() error {
				demoFunc()
				wg.Done()
				return nil
			})
		}
		wg.Wait()
	}
}

// ------------- Pool Sequential (Submit + wg.Wait) -------------

func BenchmarkAgilePoolMinHeap(b *testing.B) {
	var wg sync.WaitGroup
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(PoolCap),
		agilepool.WithIdleContainerType(agilepool.MinHeapType),
	))
	defer pool.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(RunTimes)
		for j := 0; j < RunTimes; j++ {
			pool.Submit(agilepool.TaskFunc(func() error {
				demoFunc()
				wg.Done()
				return nil
			}))
		}
		wg.Wait()
	}
}

func BenchmarkAgilePoolLinkedList(b *testing.B) {
	var wg sync.WaitGroup
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(PoolCap),
		agilepool.WithIdleContainerType(agilepool.LinkedListType),
	))
	defer pool.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(RunTimes)
		for j := 0; j < RunTimes; j++ {
			pool.Submit(agilepool.TaskFunc(func() error {
				demoFunc()
				wg.Done()
				return nil
			}))
		}
		wg.Wait()
	}
}

func BenchmarkAgilePoolSlice(b *testing.B) {
	var wg sync.WaitGroup
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(PoolCap),
		agilepool.WithIdleContainerType(agilepool.SliceType),
	))
	defer pool.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(RunTimes)
		for j := 0; j < RunTimes; j++ {
			pool.Submit(agilepool.TaskFunc(func() error {
				demoFunc()
				wg.Done()
				return nil
			}))
		}
		wg.Wait()
	}
}

func BenchmarkAgilePoolRingQueue(b *testing.B) {
	var wg sync.WaitGroup
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(PoolCap),
		agilepool.WithIdleContainerType(agilepool.RingQueueType),
	))
	defer pool.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(RunTimes)
		for j := 0; j < RunTimes; j++ {
			pool.Submit(agilepool.TaskFunc(func() error {
				demoFunc()
				wg.Done()
				return nil
			}))
		}
		wg.Wait()
	}
}

func BenchmarkAntsPool(b *testing.B) {
	var wg sync.WaitGroup
	p, _ := ants.NewPool(PoolCap, ants.WithExpiryDuration(DefaultExpiredTime))
	defer p.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(RunTimes)
		for j := 0; j < RunTimes; j++ {
			_ = p.Submit(func() {
				demoFunc()
				wg.Done()
			})
		}
		wg.Wait()
	}
}

func BenchmarkAntsMultiPool(b *testing.B) {
	var wg sync.WaitGroup
	p, _ := ants.NewMultiPool(10, PoolCap/10, ants.RoundRobin, ants.WithExpiryDuration(DefaultExpiredTime))
	defer p.ReleaseTimeout(DefaultExpiredTime) //nolint:errcheck

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(RunTimes)
		for j := 0; j < RunTimes; j++ {
			_ = p.Submit(func() {
				demoFunc()
				wg.Done()
			})
		}
		wg.Wait()
	}
}

func BenchmarkPondPool(b *testing.B) {
	var wg sync.WaitGroup
	pool := pond.NewPool(PoolCap)
	defer pool.StopAndWait()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(RunTimes)
		for j := 0; j < RunTimes; j++ {
			pool.Submit(func() {
				demoFunc()
				wg.Done()
			})
		}
		wg.Wait()
	}
}

func BenchmarkGopool(b *testing.B) {
	var wg sync.WaitGroup
	pool := gopool.NewGoPool(PoolCap)
	defer pool.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(RunTimes)
		for j := 0; j < RunTimes; j++ {
			pool.AddTask(func() (interface{}, error) {
				demoFunc()
				wg.Done()
				return nil, nil
			})
		}
		wg.Wait()
	}
}

// ------------- Multi-Pool (RoundRobin, 10 pools) -------------

func BenchmarkAgilePoolMultiMinHeap(b *testing.B) {
	var wg sync.WaitGroup
	numPools := 10
	pools := make([]*agilepool.Pool, numPools)
	for i := 0; i < numPools; i++ {
		pools[i] = agilepool.NewPool(agilepool.NewConfig(
			agilepool.WithWorkerNumCapacity(PoolCap/int64(numPools)),
			agilepool.WithIdleContainerType(agilepool.MinHeapType),
		))
	}
	defer func() {
		for _, p := range pools {
			p.Close()
		}
	}()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(RunTimes)
		for j := 0; j < RunTimes; j++ {
			pools[j%numPools].Submit(agilepool.TaskFunc(func() error {
				demoFunc()
				wg.Done()
				return nil
			}))
		}
		wg.Wait()
	}
}

func BenchmarkAgilePoolMultiLinkedList(b *testing.B) {
	var wg sync.WaitGroup
	numPools := 10
	pools := make([]*agilepool.Pool, numPools)
	for i := 0; i < numPools; i++ {
		pools[i] = agilepool.NewPool(agilepool.NewConfig(
			agilepool.WithWorkerNumCapacity(PoolCap/int64(numPools)),
			agilepool.WithIdleContainerType(agilepool.LinkedListType),
		))
	}
	defer func() {
		for _, p := range pools {
			p.Close()
		}
	}()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wg.Add(RunTimes)
		for j := 0; j < RunTimes; j++ {
			pools[j%numPools].Submit(agilepool.TaskFunc(func() error {
				demoFunc()
				wg.Done()
				return nil
			}))
		}
		wg.Wait()
	}
}

// ------------- Throughput (no wg) -------------

func BenchmarkGoroutinesThroughput(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		for j := 0; j < RunTimes; j++ {
			go demoFunc()
		}
	}
}

func BenchmarkSemaphoreThroughput(b *testing.B) {
	b.ReportAllocs()
	sema := make(chan struct{}, PoolCap)
	for i := 0; i < b.N; i++ {
		for j := 0; j < RunTimes; j++ {
			sema <- struct{}{}
			go func() {
				demoFunc()
				<-sema
			}()
		}
	}
}

func BenchmarkAgilePoolThroughputMinHeap(b *testing.B) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(PoolCap),
		agilepool.WithIdleContainerType(agilepool.MinHeapType),
	))
	defer pool.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < RunTimes; j++ {
			pool.Submit(benchTask)
		}
	}
}

func BenchmarkAgilePoolThroughputLinkedList(b *testing.B) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(PoolCap),
		agilepool.WithIdleContainerType(agilepool.LinkedListType),
	))
	defer pool.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < RunTimes; j++ {
			pool.Submit(benchTask)
		}
	}
}

func BenchmarkAgilePoolThroughputSlice(b *testing.B) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(PoolCap),
		agilepool.WithIdleContainerType(agilepool.SliceType),
	))
	defer pool.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < RunTimes; j++ {
			pool.Submit(benchTask)
		}
	}
}

func BenchmarkAgilePoolThroughputRingQueue(b *testing.B) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(PoolCap),
		agilepool.WithIdleContainerType(agilepool.RingQueueType),
	))
	defer pool.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < RunTimes; j++ {
			pool.Submit(benchTask)
		}
	}
}

func BenchmarkAntsPoolThroughput(b *testing.B) {
	p, _ := ants.NewPool(PoolCap, ants.WithExpiryDuration(DefaultExpiredTime))
	defer p.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < RunTimes; j++ {
			_ = p.Submit(demoFunc)
		}
	}
}

func BenchmarkAntsMultiPoolThroughput(b *testing.B) {
	p, _ := ants.NewMultiPool(10, PoolCap/10, ants.RoundRobin, ants.WithExpiryDuration(DefaultExpiredTime))
	defer p.ReleaseTimeout(DefaultExpiredTime) //nolint:errcheck

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < RunTimes; j++ {
			_ = p.Submit(demoFunc)
		}
	}
}

func BenchmarkPondPoolThroughput(b *testing.B) {
	pool := pond.NewPool(PoolCap)
	defer pool.StopAndWait()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < RunTimes; j++ {
			pool.Submit(demoFunc)
		}
	}
}

func BenchmarkGopoolThroughput(b *testing.B) {
	pool := gopool.NewGoPool(PoolCap)
	defer pool.Release()

	taskFunc := func() (interface{}, error) {
		time.Sleep(time.Duration(BenchParam) * time.Millisecond)
		return nil, nil
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < RunTimes; j++ {
			pool.AddTask(taskFunc)
		}
	}
}

// ------------- Parallel (b.RunParallel) -------------

func BenchmarkAgilePoolMultiThroughputMinHeap(b *testing.B) {
	numPools := 10
	pools := make([]*agilepool.Pool, numPools)
	for i := 0; i < numPools; i++ {
		pools[i] = agilepool.NewPool(agilepool.NewConfig(
			agilepool.WithWorkerNumCapacity(PoolCap/int64(numPools)),
			agilepool.WithIdleContainerType(agilepool.MinHeapType),
		))
	}
	defer func() {
		for _, p := range pools {
			p.Close()
		}
	}()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < RunTimes; j++ {
			pools[j%numPools].Submit(benchTask)
		}
	}
}

func BenchmarkAgilePoolMultiThroughputLinkedList(b *testing.B) {
	numPools := 10
	pools := make([]*agilepool.Pool, numPools)
	for i := 0; i < numPools; i++ {
		pools[i] = agilepool.NewPool(agilepool.NewConfig(
			agilepool.WithWorkerNumCapacity(PoolCap/int64(numPools)),
			agilepool.WithIdleContainerType(agilepool.LinkedListType),
		))
	}
	defer func() {
		for _, p := range pools {
			p.Close()
		}
	}()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < RunTimes; j++ {
			pools[j%numPools].Submit(benchTask)
		}
	}
}

// ------------- Parallel (b.RunParallel) -------------

func BenchmarkParallelAgilePoolMinHeap(b *testing.B) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(PoolCap),
		agilepool.WithIdleContainerType(agilepool.MinHeapType),
	))
	defer pool.Close()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			pool.Submit(benchTask)
		}
	})
}

func BenchmarkParallelAgilePoolLinkedList(b *testing.B) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(PoolCap),
		agilepool.WithIdleContainerType(agilepool.LinkedListType),
	))
	defer pool.Close()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			pool.Submit(benchTask)
		}
	})
}

func BenchmarkParallelAgilePoolSlice(b *testing.B) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(PoolCap),
		agilepool.WithIdleContainerType(agilepool.SliceType),
	))
	defer pool.Close()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			pool.Submit(benchTask)
		}
	})
}

func BenchmarkParallelAgilePoolRingQueue(b *testing.B) {
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(PoolCap),
		agilepool.WithIdleContainerType(agilepool.RingQueueType),
	))
	defer pool.Close()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			pool.Submit(benchTask)
		}
	})
}

func BenchmarkParallelAntsPool(b *testing.B) {
	p, _ := ants.NewPool(PoolCap, ants.WithExpiryDuration(DefaultExpiredTime))
	defer p.Release()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = p.Submit(demoFunc)
		}
	})
}

func BenchmarkParallelAntsMultiPool(b *testing.B) {
	p, _ := ants.NewMultiPool(10, PoolCap/10, ants.RoundRobin, ants.WithExpiryDuration(DefaultExpiredTime))
	defer p.ReleaseTimeout(DefaultExpiredTime) //nolint:errcheck

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = p.Submit(demoFunc)
		}
	})
}

func BenchmarkParallelPondPool(b *testing.B) {
	pool := pond.NewPool(PoolCap)
	defer pool.StopAndWait()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			pool.Submit(demoFunc)
		}
	})
}

func BenchmarkParallelGopool(b *testing.B) {
	pool := gopool.NewGoPool(PoolCap)
	defer pool.Release()

	taskFunc := func() (interface{}, error) {
		time.Sleep(time.Duration(BenchParam) * time.Millisecond)
		return nil, nil
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			pool.AddTask(taskFunc)
		}
	})
}

func BenchmarkParallelAgilePoolMultiMinHeap(b *testing.B) {
	numPools := 10
	pools := make([]*agilepool.Pool, numPools)
	for i := 0; i < numPools; i++ {
		pools[i] = agilepool.NewPool(agilepool.NewConfig(
			agilepool.WithWorkerNumCapacity(PoolCap/int64(numPools)),
			agilepool.WithIdleContainerType(agilepool.MinHeapType),
		))
	}
	defer func() {
		for _, p := range pools {
			p.Close()
		}
	}()

	var rr uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			idx := int(atomic.AddUint64(&rr, 1) % uint64(numPools))
			pools[idx].Submit(benchTask)
		}
	})
}

func BenchmarkParallelAgilePoolMultiLinkedList(b *testing.B) {
	numPools := 10
	pools := make([]*agilepool.Pool, numPools)
	for i := 0; i < numPools; i++ {
		pools[i] = agilepool.NewPool(agilepool.NewConfig(
			agilepool.WithWorkerNumCapacity(PoolCap/int64(numPools)),
			agilepool.WithIdleContainerType(agilepool.LinkedListType),
		))
	}
	defer func() {
		for _, p := range pools {
			p.Close()
		}
	}()

	var rr uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			idx := int(atomic.AddUint64(&rr, 1) % uint64(numPools))
			pools[idx].Submit(benchTask)
		}
	})
}
