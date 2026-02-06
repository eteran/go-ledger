package ledger

import (
	"math"
	"runtime"
	"sync/atomic"
)

type RWSpinLock struct {
	lock atomic.Int64
}

func (sl *RWSpinLock) RLock() {
	for {

		prev := sl.lock.Load() & math.MaxInt64
		next := prev + 1

		// NOTE(eteran): if this triggers, it means we have 2^63 readers... that's a LOT
		if (next & math.MinInt64) != 0 {
			panic("too many readers...")
		}

		if sl.lock.CompareAndSwap(prev, next) {
			break
		}
	}
}

func (sl *RWSpinLock) RUnlock() {
	sl.lock.Add(-1)
}

func (sl *RWSpinLock) Lock() {
	for {
		prev := sl.lock.Load() & math.MaxInt64
		next := prev | math.MinInt64

		// grab the writing bit
		if sl.lock.CompareAndSwap(prev, next) {
			// and then wait for all the readers to leave
			for (sl.lock.Load() & math.MaxInt64) != 0 {
				runtime.Gosched()
			}
			break
		}
	}
}

func (sl *RWSpinLock) Unlock() {
	if !sl.lock.CompareAndSwap(math.MinInt64, 0) {
		panic("unlocking without locking!")
	}
}

// -------------------------------------

type SpinLock struct {
	lock atomic.Int64
}

func (sl *SpinLock) TryLock() bool {
	return sl.lock.CompareAndSwap(0, 1)
}

func (sl *SpinLock) Lock() {
	for !sl.TryLock() {
		runtime.Gosched()
	}
}

func (sl *SpinLock) Unlock() {
	sl.lock.Store(0)
}
