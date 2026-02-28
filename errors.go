// Package workerpool provides a small, generic worker pool abstraction.
//
// The package exposes types and helpers for creating a pool that executes
// jobs with context propagation, supports job submission (including from
// running jobs), and provides basic metrics and graceful shutdown behavior.
package workerpool

import "errors"

var (
	// ErrPoolClosed is returned when submitting to a pool that is shut down.
	//
	// This error is returned by submission helpers such as `Pool.Submit`,
	// `Pool.SubmitWithContext`, and `JobEnv.Submit` when the pool has begun
	// shutdown and is no longer accepting new jobs. Callers should treat
	// this as a terminal error for submitting work; retries should only be
	// attempted if the caller can ensure a new/active pool will accept them.
	//
	// Example handling:
	//   if err := p.Submit(job); errors.Is(err, ErrPoolClosed) {
	//       // pool is closed — stop submitting or create a new pool
	//   }
	ErrPoolClosed = errors.New("workerpool: pool closed")
)
