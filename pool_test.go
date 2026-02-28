package workerpool

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestHappyPath(t *testing.T) {
	p := NewPool[int](PoolOptions{Size: 3, Queue: 16})
	ctx := context.Background()
	if err := p.Start(ctx); err != nil {
		t.Fatal(err)
	}

	n := 20
	for i := 0; i < n; i++ {
		v := i
		_ = p.Submit(JobFunc[int](func(ctx context.Context, env JobEnv[int]) (int, error) {
			// simple echo
			return v, nil
		}))
	}

	seen := make(map[int]bool)
	for i := 0; i < n; i++ {
		r := <-p.Results()
		if r.Err != nil {
			t.Fatalf("unexpected err: %v", r.Err)
		}
		seen[r.Value] = true
	}

	for i := 0; i < n; i++ {
		if !seen[i] {
			t.Fatalf("missing value %d", i)
		}
	}

	// shutdown
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown error: %v", err)
	}
}

func TestJobSubmitsJob(t *testing.T) {
	p := NewPool[int](PoolOptions{Size: 2, Queue: 8})
	_ = p.Start(context.Background())

	var mu sync.Mutex
	vals := make([]int, 0)

	// job A submits job B
	_ = p.Submit(JobFunc[int](func(ctx context.Context, env JobEnv[int]) (int, error) {
		_ = env.Submit(JobFunc[int](func(ctx context.Context, env JobEnv[int]) (int, error) {
			return 42, nil
		}))
		return 1, nil
	}))

	// collect two results
	for i := 0; i < 2; i++ {
		r := <-p.Results()
		if r.Err != nil {
			t.Fatalf("err: %v", r.Err)
		}
		mu.Lock()
		vals = append(vals, r.Value)
		mu.Unlock()
	}

	// expect both 1 and 42
	found1, found42 := false, false
	for _, v := range vals {
		if v == 1 {
			found1 = true
		}
		if v == 42 {
			found42 = true
		}
	}
	if !found1 || !found42 {
		t.Fatalf("expected both results, got %v", vals)
	}

	_ = p.Shutdown(context.Background())
}

func TestContextCancellation(t *testing.T) {
	p := NewPool[int](PoolOptions{Size: 2, Queue: 4})
	parent, cancel := context.WithCancel(context.Background())
	_ = p.Start(parent)

	// long-running jobs that observe ctx.Done
	_ = p.Submit(JobFunc[int](func(ctx context.Context, env JobEnv[int]) (int, error) {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(500 * time.Millisecond):
			return 99, nil
		}
	}))

	// cancel quickly
	cancel()

	r := <-p.Results()
	if !errors.Is(r.Err, context.Canceled) && r.Err == nil {
		t.Fatalf("expected canceled error, got %v", r.Err)
	}

	// shutdown should succeed (workers will exit)
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown error: %v", err)
	}
}

func TestPanicHandling(t *testing.T) {
	p := NewPool[int](PoolOptions{Size: 1, Queue: 2})
	_ = p.Start(context.Background())

	_ = p.Submit(JobFunc[int](func(ctx context.Context, env JobEnv[int]) (int, error) {
		panic("boom")
	}))

	r := <-p.Results()
	if r.Err == nil || r.Err.Error() == "" {
		t.Fatalf("expected panic error, got nil")
	}
	fmt.Println("panic result error:", r.Err)
	_ = p.Shutdown(context.Background())
}

func TestMetricsCounts(t *testing.T) {
	p := NewPool[int](PoolOptions{Size: 2, Queue: 8})
	if err := p.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	n := 3
	_ = p.Submit(JobFunc[int](func(ctx context.Context, env JobEnv[int]) (int, error) {
		return 1, nil
	}))
	_ = p.Submit(JobFunc[int](func(ctx context.Context, env JobEnv[int]) (int, error) {
		return 0, fmt.Errorf("boom")
	}))
	_ = p.Submit(JobFunc[int](func(ctx context.Context, env JobEnv[int]) (int, error) {
		return 2, nil
	}))

	// collect results
	for i := 0; i < n; i++ {
		<-p.Results()
	}

	m := p.Metrics()
	if m.Submitted != int64(n) {
		t.Fatalf("expected submitted %d, got %d", n, m.Submitted)
	}
	if m.Completed != 2 {
		t.Fatalf("expected completed 2, got %d", m.Completed)
	}
	if m.Failed != 1 {
		t.Fatalf("expected failed 1, got %d", m.Failed)
	}

	// Shutdown should return aggregated error because one job failed
	err := p.Shutdown(context.Background())
	if err == nil {
		t.Fatalf("expected aggregated error, got nil")
	}
	if !strings.Contains(err.Error(), "1 job errors") {
		t.Fatalf("aggregated error missing count: %v", err)
	}

	// drain results
	for r := range p.Results() {
		_ = r
	}
}

func TestShutdownAggregatedError(t *testing.T) {
	p := NewPool[int](PoolOptions{Size: 2, Queue: 8})
	if err := p.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	n := 3
	for i := 0; i < n; i++ {
		msg := fmt.Sprintf("err-%d", i)
		_ = p.Submit(JobFunc[int](func(ctx context.Context, env JobEnv[int]) (int, error) {
			return 0, fmt.Errorf("%s", msg)
		}))
	}

	// Shutdown should return an aggregated error because workers will fail jobs.
	err := p.Shutdown(context.Background())
	if err == nil {
		t.Fatalf("expected aggregated error, got nil")
	}
	// error string should include the number of job errors
	if !strings.Contains(err.Error(), fmt.Sprintf("%d job errors", n)) {
		t.Fatalf("aggregated error missing count: %v", err)
	}

	// drain results
	for r := range p.Results() {
		_ = r
	}
}
