package pool

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitTimeout(t *testing.T, wg *sync.WaitGroup) {
	t.Helper()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for goroutines to finish")
	}
}

func TestAcquireReturnsPrefilledItems(t *testing.T) {
	p := New([]int{1, 2, 3})
	seen := map[int]bool{}
	for i := 0; i < 3; i++ {
		v, err := p.Acquire(context.Background())
		if err != nil {
			t.Fatalf("Acquire #%d: %v", i, err)
		}
		seen[v] = true
	}
	for _, want := range []int{1, 2, 3} {
		if !seen[want] {
			t.Fatalf("item %d never handed out; got %v", want, seen)
		}
	}
}

func TestAcquireBlocksThenWakesOnRelease(t *testing.T) {
	p := New([]string{"env-1"})

	v, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	got := make(chan string, 1)
	go func() {
		v2, err := p.Acquire(context.Background())
		if err != nil {
			t.Error(err)
		}
		got <- v2
	}()

	select {
	case <-got:
		t.Fatal("Acquire returned before Release")
	case <-time.After(50 * time.Millisecond):
	}

	p.Release(v)

	select {
	case v2 := <-got:
		if v2 != "env-1" {
			t.Fatalf("got %q, want env-1", v2)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked Acquire did not wake promptly after Release")
	}
}

func TestAcquireHonorsContextCancel(t *testing.T) {
	p := New[int](nil)
	ctx, cancel := context.WithCancel(context.Background())

	res := make(chan error, 1)
	vals := make(chan int, 1)
	go func() {
		v, err := p.Acquire(ctx)
		vals <- v
		res <- err
	}()

	select {
	case <-res:
		t.Fatal("Acquire returned early")
	case <-time.After(50 * time.Millisecond):
	}

	cancel()

	select {
	case err := <-res:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want context.Canceled", err)
		}
		if v := <-vals; v != 0 {
			t.Fatalf("got value %d, want zero value", v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked Acquire did not wake promptly after cancel")
	}
}

func TestAcquireHonorsDeadline(t *testing.T) {
	p := New[int](nil)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := p.Acquire(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want context.DeadlineExceeded", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("Acquire took far too long to honor the deadline")
	}
}

func TestAcquireWithAlreadyCancelledContext(t *testing.T) {
	p := New([]int{1})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := p.Acquire(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
}

func TestCloseUnblocksAllWaiters(t *testing.T) {
	p := New[int](nil)
	const n = 8

	var wg sync.WaitGroup
	errs := make(chan error, n)
	started := make(chan struct{}, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			started <- struct{}{}
			_, err := p.Acquire(context.Background())
			errs <- err
		}()
	}
	for i := 0; i < n; i++ {
		<-started
	}
	time.Sleep(20 * time.Millisecond)

	p.Close()
	waitTimeout(t, &wg)
	close(errs)
	for err := range errs {
		if !errors.Is(err, ErrPoolClosed) {
			t.Fatalf("waiter got %v, want ErrPoolClosed", err)
		}
	}
}

func TestAcquireAfterCloseFailsEvenWithIdleItems(t *testing.T) {
	p := New([]int{1, 2})
	p.Close()
	if _, err := p.Acquire(context.Background()); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("got %v, want ErrPoolClosed", err)
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	p := New([]int{1})
	p.Close()
	p.Close()
}

func TestReleaseAfterClose(t *testing.T) {
	p := New([]int{7})
	v, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	p.Close()
	p.Release(v)
}

func TestReleaseWithoutAcquirePanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic on Release without Acquire")
		}
	}()
	p := New([]int{1})
	p.Release(99)
}

func TestAtMostLenItemsLeased(t *testing.T) {
	const capacity = 4
	items := make([]int, capacity)
	for i := range items {
		items[i] = i
	}
	p := New(items)

	var cur, max atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				v, err := p.Acquire(context.Background())
				if err != nil {
					t.Error(err)
					return
				}
				c := cur.Add(1)
				for {
					m := max.Load()
					if c <= m || max.CompareAndSwap(m, c) {
						break
					}
				}
				runtime.Gosched()
				cur.Add(-1)
				p.Release(v)
			}
		}()
	}
	waitTimeout(t, &wg)
	if got := max.Load(); got > capacity {
		t.Fatalf("%d items leased at once, want at most %d", got, capacity)
	}
}

func TestNoGoroutineLeaks(t *testing.T) {
	before := runtime.NumGoroutine()

	p := New([]int{1, 2})
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = p.Acquire(ctx)
		}()
	}
	time.Sleep(20 * time.Millisecond)
	cancel()
	waitTimeout(t, &wg)
	p.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("goroutine leak: before=%d after=%d", before, runtime.NumGoroutine())
}

func TestStress(t *testing.T) {
	p := New([]int{1, 2, 3, 4, 5})
	ctx, cancel := context.WithCancel(context.Background())

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				v, err := p.Acquire(ctx)
				if err != nil {
					return
				}
				runtime.Gosched()
				p.Release(v)
			}
		}()
	}

	time.Sleep(100 * time.Millisecond)
	cancel()
	p.Close()
	waitTimeout(t, &wg)
}
