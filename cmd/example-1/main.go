// Package main provides a minimal example demonstrating the goworkerpool API.
//
// This example shows how to:
//   - Create and start a worker pool
//   - Submit jobs using both Submit and SubmitWithContext
//   - Consume results from the pool
//   - Gracefully shutdown the pool
//
// Run with:
//
//	go run ./cmd/example-1
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/kim-groenborg-nielsen/goworkerpool"
)

// main demonstrates basic worker pool usage.
//
// It creates a small pool with 2 workers, submits two simple jobs that return
// integer values, collects their results, and then shuts down the pool cleanly.
func main() {
	// Parent context with timeout so example exits cleanly within 5 seconds.
	// In real applications, you might use context.Background() and control
	// shutdown via a signal handler or other mechanism.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Create a small pool: 2 workers, queue size 8.
	// The generic type parameter [int] specifies that jobs return int values.
	// Jobs will be of type workerpool.Job[int], and results will be
	// workerpool.Result[int].
	p := workerpool.NewPool[int](workerpool.PoolOptions{Size: 2, Queue: 8})
	if err := p.Start(ctx); err != nil {
		log.Fatalf("start: %v", err)
	}

	// Submit a simple job using the non-blocking Submit method.
	// Submit returns immediately and does not wait for queuing; it is suitable
	// when queue space is guaranteed or backpressure is not a concern.
	// This job sleeps for 200ms and returns the integer 1.
	_ = p.Submit(workerpool.JobFunc[int](func(ctx context.Context, env workerpool.JobEnv[int]) (int, error) {
		time.Sleep(200 * time.Millisecond)
		return 1, nil
	}))

	// Submit another job using SubmitWithContext, which respects the caller's
	// context and will block until the job is queued or the context is canceled.
	// This demonstrates backpressure: if the queue were full, this call would
	// block until space becomes available or ctx expires.
	// This job sleeps for 400ms and returns the integer 2.
	job := workerpool.JobFunc[int](func(ctx context.Context, env workerpool.JobEnv[int]) (int, error) {
		time.Sleep(400 * time.Millisecond)
		return 2, nil
	})
	if err := p.SubmitWithContext(ctx, job); err != nil {
		log.Printf("submit failed: %v", err)
	}

	// Collect results by reading from the pool's Results channel.
	// Each submitted job will produce exactly one Result[int] on this channel.
	// We expect 2 results (one from each submitted job).
	// In real applications, you would typically range over the Results channel
	// in a separate goroutine to avoid blocking the main submission flow.
	received := 0
	for r := range p.Results() {
		if r.Err != nil {
			// The job failed or was canceled. Inspect r.Err to determine why.
			fmt.Printf("job %d error: %v\n", r.JobID, r.Err)
		} else {
			// The job completed successfully. Use r.Value.
			fmt.Printf("job %d result: %v\n", r.JobID, r.Value)
		}
		received++
		if received >= 2 {
			break
		}
	}

	// Shutdown the pool gracefully.
	// This closes the submit channel (so no more jobs are accepted), waits for
	// all workers to finish processing their current jobs, and closes the
	// Results channel. If any jobs failed (returned a non-nil error that is not
	// a cancellation), Shutdown returns an aggregated error summarizing the
	// failures. The context here is used as a deadline; if it expires before
	// workers finish, running jobs are canceled and Shutdown returns ctx.Err().
	if err := p.Shutdown(context.Background()); err != nil {
		log.Printf("shutdown error: %v", err)
	}

	fmt.Println("simple example finished")
}
