// Package workerpool provides a small, generic worker pool that executes
// jobs with context propagation, supports job submission from running jobs,
// exposes simple metrics, and offers a graceful shutdown with aggregated
// error reporting.
//
// The pool is generic over the job return type R. Jobs receive a context and
// a JobEnv which lets them submit additional jobs back into the same pool.
// The pool recovers panics from jobs and converts them to errors so a single
// job failure cannot crash the program.
package workerpool

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
)

// Pool is a generic worker pool that runs jobs of type Job[R].
//
// Typical usage:
//
//	p := workerpool.NewPool[int](workerpool.PoolOptions{Size: 4, Queue: 16})
//	p.Start(ctx)
//	p.Submit(job)
//	r := <-p.Results()
//	p.Shutdown(ctx)
//
// Concurrency & safety:
//   - Start must be called once to launch worker goroutines.
//   - Submit/SubmitWithContext/Results/Metrics/QueueLen are safe to call
//     concurrently from multiple goroutines.
//   - Shutdown will stop accepting new jobs, wait for workers to finish, and
//     close the results channel when complete.
//
// Metrics:
// The pool maintains several atomic counters (submitted/completed/failed/...).
// Use Metrics() to obtain a snapshot. QueueLen reports the current submit queue
// length (len of the buffered submit channel).
type Pool[R any] struct {
	size      int
	queue     int
	submitCh  chan Job[R]
	resultsCh chan Result[R]

	started    int32
	closed     int32
	wg         sync.WaitGroup // tracks worker goroutines
	jobCounter int64

	// metrics
	submitted int64
	completed int64
	failed    int64
	canceled  int64
	inFlight  int64
	lastErr   atomic.Value // stores error

	runCtx    context.Context
	runCancel context.CancelFunc
}

// PoolMetrics is a snapshot of pool counters.
//
// Fields are monotonic counters or instantaneous values (QueueLen). Use these
// to observe progress or export to external monitoring systems.
type PoolMetrics struct {
	Submitted int64
	Completed int64
	Failed    int64
	Canceled  int64
	InFlight  int64
	QueueLen  int
}

// PoolOptions configures the pool on creation.
//
// Size: number of worker goroutines (defaults to 1 when <= 0).
// Queue: capacity of the internal buffered submit and results channels
//
//	(defaults to Size*4 when <= 0).
type PoolOptions struct {
	Size  int // number of concurrent workers
	Queue int // size of the submit/results buffer
}

// NewPool creates a new Pool with the provided options.
//
// It constructs the buffered channels and initializes counters. The pool is
// initially stopped; call Start to begin processing.
func NewPool[R any](opts PoolOptions) *Pool[R] {
	if opts.Size <= 0 {
		opts.Size = 1
	}
	if opts.Queue <= 0 {
		opts.Queue = opts.Size * 4
	}
	return &Pool[R]{
		size:      opts.Size,
		queue:     opts.Queue,
		submitCh:  make(chan Job[R], opts.Queue),
		resultsCh: make(chan Result[R], opts.Queue),
	}
}

// Start launches worker goroutines.
//
// The provided context is used as the base context for job execution: canceling
// the provided context will be propagated to running jobs. Start must be called
// once; calling it again returns an error.
func (p *Pool[R]) Start(ctx context.Context) error {
	if !atomic.CompareAndSwapInt32(&p.started, 0, 1) {
		return fmt.Errorf("pool already started")
	}
	p.runCtx, p.runCancel = context.WithCancel(ctx)

	p.wg.Add(p.size)
	for i := 0; i < p.size; i++ {
		go p.worker(i)
	}
	return nil
}

// Submit enqueues a job to the pool.
//
// This is a fire-and-forget, non-blocking submission that writes to the pool's
// buffered submit channel. If the pool has begun shutdown, ErrPoolClosed is
// returned. A race that results in send on a closed channel is recovered and
// converted into ErrPoolClosed.
//
// Note: submission increases the Submitted counter when the job is successfully
// queued.
func (p *Pool[R]) Submit(job Job[R]) (err error) {
	if atomic.LoadInt32(&p.closed) == 1 {
		return ErrPoolClosed
	}
	// If a race causes send on a closed channel, recover and return ErrPoolClosed.
	defer func() {
		if r := recover(); r != nil {
			err = ErrPoolClosed
		}
	}()
	p.submitCh <- job
	atomic.AddInt64(&p.submitted, 1)
	return nil
}

// SubmitWithContext attempts to submit a job but respects the provided context.
//
// The call will block until the job is queued or the provided context is
// canceled/expired. Returns the provided ctx.Err() if the context is done
// before queuing, or ErrPoolClosed if the pool is closed. On success the
// Submitted counter is incremented.
func (p *Pool[R]) SubmitWithContext(ctx context.Context, job Job[R]) (err error) {
	if atomic.LoadInt32(&p.closed) == 1 {
		return ErrPoolClosed
	}
	// If a race causes send on a closed channel, recover and return ErrPoolClosed.
	defer func() {
		if r := recover(); r != nil {
			err = ErrPoolClosed
		}
	}()

	select {
	case p.submitCh <- job:
		atomic.AddInt64(&p.submitted, 1)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Results returns a read-only channel of results.
//
// The channel is closed once the pool has been shut down and all workers have
// drained. Consumers should range over this channel or read until it is closed.
func (p *Pool[R]) Results() <-chan Result[R] {
	return p.resultsCh
}

// Metrics returns a snapshot of the pool's counters including the current
// submit queue length.
//
// The returned PoolMetrics is a point-in-time snapshot; counters may change
// immediately after this call if the pool is actively processing jobs.
func (p *Pool[R]) Metrics() PoolMetrics {
	return PoolMetrics{
		Submitted: atomic.LoadInt64(&p.submitted),
		Completed: atomic.LoadInt64(&p.completed),
		Failed:    atomic.LoadInt64(&p.failed),
		Canceled:  atomic.LoadInt64(&p.canceled),
		InFlight:  atomic.LoadInt64(&p.inFlight),
		QueueLen:  len(p.submitCh),
	}
}

// QueueLen returns the current length of the submit queue (buffered items).
//
// This is a convenience over calling Metrics() when only the queue length is
// of interest. It reads len(p.submitCh) which is safe for buffered channels.
func (p *Pool[R]) QueueLen() int {
	return len(p.submitCh)
}

// Shutdown stops accepting new jobs and waits for workers to finish.
//
// Behavior:
//   - The submit channel is closed (once) so further Submit/SubmitWithContext
//     will return ErrPoolClosed.
//   - Waits for all workers to exit. If ctx is done before that, the pool's
//     run context is canceled (to cancel running jobs) and Shutdown returns
//     ctx.Err() after workers exit.
//   - When workers are finished the results channel is closed so consumers
//     can drain remaining results.
//   - If there were non-cancellation job errors during the pool's lifetime
//     (tracked by the Failed counter), Shutdown returns an aggregated error
//     summarizing the number of failures and the last observed error.
//
// Notes:
//   - A ctx deadline or cancel causes running jobs to be canceled via p.runCancel.
//   - Canceled jobs contribute to the Canceled counter and are not included in
//     the aggregated error reported by Shutdown.
func (p *Pool[R]) Shutdown(ctx context.Context) error {
	// ensure we close the submit channel exactly once
	if atomic.CompareAndSwapInt32(&p.closed, 0, 1) {
		close(p.submitCh)
	}

	// wait for workers in a goroutine so we can select on ctx
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// all workers finished; close results
		close(p.resultsCh)
		// if there were failures (not cancellations), return an aggregate error
		if n := atomic.LoadInt64(&p.failed); n > 0 {
			last := p.lastErr.Load()
			return fmt.Errorf("workerpool: %d job errors, last: %v", n, last)
		}
		return nil
	case <-ctx.Done():
		// timeout/cancel: cancel running jobs then wait for workers to exit
		if p.runCancel != nil {
			p.runCancel()
		}
		<-done
		close(p.resultsCh)
		return ctx.Err()
	}
}

// worker is the internal per-goroutine worker loop that processes jobs.
//
// Each worker pulls jobs from the submit channel, executes them with the
// pool's run context (so cancellation is propagated), captures panics and
// converts them to errors, updates metrics, and emits Result[R] values on the
// results channel.
//
// Important details:
//   - inFlight is incremented before running a job and decremented afterward.
//   - jobCounter provides a unique JobID for each run.
//   - panics inside job.Run are recovered and printed to stderr; a corresponding
//     error is set on the result.
//   - The worker updates completed/failed/canceled counters based on the
//     returned result or encountered errors.
func (p *Pool[R]) worker(id int) {
	defer p.wg.Done()
	env := &jobEnv[R]{p: p}
	for job := range p.submitCh {
		// mark in-flight
		atomic.AddInt64(&p.inFlight, 1)
		jobID := atomic.AddInt64(&p.jobCounter, 1)
		var res Result[R]
		res.JobID = jobID
		res.WorkerID = id
		func() {
			defer func() {
				if r := recover(); r != nil {
					buf := make([]byte, 4096)
					n := runtime.Stack(buf, false)
					res.Err = fmt.Errorf("job_id: %d panic: %v", res.JobID, r)
					_, _ = fmt.Fprintf(os.Stderr, "job_id: %d panic: %v stack:\n%s\n", res.JobID, r, buf[:n])
				}
			}()
			v, err := job.Run(p.runCtx, env)
			res.Value = v
			if err != nil {
				res.Err = err
			}
		}()

		// update metrics based on result
		if res.Err != nil {
			if errors.Is(res.Err, context.Canceled) || errors.Is(res.Err, context.DeadlineExceeded) {
				atomic.AddInt64(&p.canceled, 1)
			} else {
				atomic.AddInt64(&p.failed, 1)
				p.lastErr.Store(res.Err)
			}
		} else {
			atomic.AddInt64(&p.completed, 1)
		}

		// decrement in-flight
		atomic.AddInt64(&p.inFlight, -1)

		// send result (may block if consumer is slow)
		p.resultsCh <- res
	}
}
