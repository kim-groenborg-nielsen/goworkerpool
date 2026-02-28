package workerpool

import (
	"context"
)

// Package workerpool provides a small, generic worker pool abstraction.
// Jobs submitted to the pool implement Job[R] and can receive a JobEnv[R]
// that allows submitting additional jobs back into the pool. The pool
// propagates context cancellation to running jobs.

// Job is the interface each task must implement.
//
// A Job receives a context and a JobEnv that allows the job to submit new
// child jobs back into the pool. The generic type parameter R is the job's
// result type that will be stored in the resulting Result[R] returned via
// the pool's Results channel.
//
// Implementations should respect the provided context and return promptly
// when ctx is canceled. Errors returned by Run are captured in the pool's
// result stream; panics inside Run are recovered by the pool and converted
// to an error result.
type Job[R any] interface {
	// Run executes the job logic. It should honor ctx for cancellation and may
	// use env to submit additional jobs into the same pool.
	//
	// The returned value of type R is delivered to consumers via the pool's
	// Results() channel in a Result[R]. If the job fails, the error should be
	// returned and the Result.Err field will be set.
	Run(ctx context.Context, env JobEnv[R]) (R, error)
}

// JobFunc is an adapter to allow ordinary functions to be used as Job[R].
//
// Example:
//
//	p.Submit(JobFunc[int](func(ctx context.Context, env JobEnv[int]) (int, error) {
//	    return 42, nil
//	}))
type JobFunc[R any] func(ctx context.Context, env JobEnv[R]) (R, error)

// Run calls the underlying function to satisfy the Job[R] interface.
//
// This method simply forwards the call to the wrapped function.
func (f JobFunc[R]) Run(ctx context.Context, env JobEnv[R]) (R, error) {
	return f(ctx, env)
}

// JobEnv exposes a minimal API that is provided to running jobs.
//
// Jobs receive a JobEnv[R] when Run is called and can use it to submit new
// jobs back into the pool. The interface is intentionally small to avoid
// letting jobs manipulate pool internals directly.
type JobEnv[R any] interface {
	// Submit enqueues a new job into the pool. The call may return ErrPoolClosed
	// if the pool is shutting down and no longer accepting jobs. Implementations
	// should forward to the pool's submit mechanism and return any error that
	// may occur (e.g., ErrPoolClosed).
	Submit(job Job[R]) error
}

// jobEnv is the internal implementation of JobEnv[R] used by the pool.
//
// It embeds a pointer to the parent Pool[R] and forwards job submissions to
// the pool's Submit method. This type is not exported; callers receive it
// via the pool when their Job.Run is invoked.
type jobEnv[R any] struct {
	p *Pool[R]
}

// Submit enqueues the provided job into the parent pool.
//
// It forwards the call to p.Submit and returns whatever error that method
// returns (for example ErrPoolClosed if the pool is closed). This keeps the
// job-facing API small while reusing the pool's submission logic.
func (e *jobEnv[R]) Submit(job Job[R]) error {
	return e.p.Submit(job)
}
