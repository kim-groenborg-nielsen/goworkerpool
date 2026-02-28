# goworkerpool

A minimal, generic worker pool library for Go (Go 1.18+) designed for concurrent job execution with context propagation, built-in metrics, and graceful shutdown.

## Overview

`goworkerpool` provides a lightweight abstraction for managing concurrent work. Unlike heavier frameworks, it focuses on simplicity: define your job type using Go generics, enqueue work, and consume results from a dedicated channel. The pool automatically recovers from panics, propagates context cancellation to running jobs, and collects metrics without requiring external dependencies.

## Key Features

- **Generic over result type**: Define pools for any return type (`Pool[R any]`) using Go 1.18+ generics.
- **Context-aware execution**: Parent context is propagated to all jobs; cancellation flows through automatically.
- **Nested job submission**: Running jobs can submit new work back to the pool via a `JobEnv` interface, enabling hierarchical workflows without direct pool access.
- **Backpressure-aware submission**: `SubmitWithContext` blocks until space is available or context expires, while `Submit` is non-blocking fire-and-forget.
- **Panic safety**: Panics inside jobs are caught, converted to errors, and surfaced in results; the pool remains stable.
- **Built-in metrics**: Snapshot counters (submitted, completed, failed, canceled, in-flight) via `Metrics()` for observability without instrumentation.
- **Aggregated error shutdown**: Shutdown reports all non-cancellation errors that occurred during the pool's lifetime.
- **Simple & dependency-free**: No external dependencies; ~230 lines of core code.

## Concepts

### Job and JobFunc

A `Job[R]` is an interface your work must implement. It has a single method:
```
Run(ctx context.Context, env JobEnv[R]) (R, error)
```

- `ctx`: Inherited from the pool's parent context; respects cancellation.
- `env`: Provides `Submit(job Job[R]) error` to enqueue child jobs.
- Return value: The job's result of type `R` (or an error).

The library provides `JobFunc[R]` as an adapter so you can wrap ordinary functions:
```
JobFunc[int](func(ctx context.Context, env JobEnv[int]) (int, error) { ... })
```

### Pool Lifecycle

1. **Create**: `NewPool[R](PoolOptions{Size: N, Queue: M})` allocates channels and counters.
2. **Start**: `Start(ctx)` launches N worker goroutines. The context becomes the base for all jobs.
3. **Submit**: Add jobs via `Submit(job)` or `SubmitWithContext(ctx, job)`.
4. **Consume**: Read results from `Results()` channel; the channel closes after shutdown.
5. **Shutdown**: `Shutdown(ctx)` closes the submit queue, waits for workers, and reports errors.

### Result and Error Handling

Each job produces a `Result[R]` containing:
- `Value`: The job's returned value (if `Err == nil`).
- `Err`: Job error, panic recovery error, or context cancellation error.
- `JobID`: Monotonic counter for tracing.
- `WorkerID`: Which worker executed the job.

Jobs may return custom error types; inspect with `errors.Is()` or `errors.As()`. Context cancellation and deadline errors are tracked separately (Canceled counter) and excluded from shutdown's aggregated error.

### Metrics and Observability

`Metrics()` returns a snapshot:
- `Submitted`: Total enqueued jobs.
- `Completed`: Jobs that returned `(value, nil)`.
- `Failed`: Jobs that returned a non-nil error (excluding cancellation).
- `Canceled`: Jobs canceled due to context cancellation/deadline.
- `InFlight`: Jobs currently being executed.
- `QueueLen`: Current buffered submit queue length.

Poll these periodically in a separate goroutine to observe pool health, or export to Prometheus/other collectors.

## Usage Pattern

### Basic Pattern

1. Create and start a pool with your result type and worker count.
2. Submit jobs (optionally in background goroutines).
3. Read results in a loop until the channel closes.
4. Call Shutdown to wait for completion and check for errors.

### Hierarchical Jobs

Jobs can submit children via the provided `JobEnv`:
- Useful for discovery-then-detail workflows (fetch list → fetch details for each item).
- Jobs don't need direct pool access; limited interface prevents footguns.

### External Job Submission

Code outside running jobs can submit work using `SubmitWithContext`:
- Respects caller's context: blocks until queued or context expires.
- Enables mixed patterns: discovery job triggers fetch, main also submits additional work.

## Examples

Two runnable examples are provided in the `cmd/` directory:

- **`cmd/example-1/`**: Minimal API usage. Create a pool, submit two simple jobs, read results, shutdown.
- **`cmd/example-2/`**: Realistic HTTP workflow. Fetches posts from an API, submits child jobs to fetch comments.

Build and run any example:
```bash
go build ./cmd/example-1
./example-1
```

See the example source code for detailed inline documentation.

## Tips & Best Practices

### Type Flexibility

The pool is generic over result type `R`. For heterogeneous results, either:
- Use `R = any` and type-assert results downstream.
- Define a tagged union type that all jobs return (e.g., `type JobResult struct { Kind string; Data any }`).

### Backpressure vs. Fire-and-Forget

- **`Submit(job)`**: Non-blocking; returns immediately. Use when you trust queue space availability or don't care if submission fails.
- **`SubmitWithContext(ctx, job)`**: Blocks until queued or context expires. Use to apply backpressure: limit downstream rate, respect caller context, or integrate with request-scoped timeouts.

### Observing Pool Health

Poll `Metrics()` periodically to monitor queue depth, in-flight work, and failures:
```go
ticker := time.NewTicker(1 * time.Second)
defer ticker.Stop()
for range ticker.C {
    m := p.Metrics()
    log.Printf("queue=%d in_flight=%d failed=%d", m.QueueLen, m.InFlight, m.Failed)
}
```

### Shutdown and Error Handling

`Shutdown(ctx)` waits for all workers and reports an aggregated error if any jobs failed (non-cancellation errors). Cancellation errors are tracked separately and do not contribute to the shutdown error. If `ctx` expires during shutdown, running jobs are canceled and `Shutdown` returns `ctx.Err()`.

## Contributing & Tests

Unit tests are located in the root directory. Run:
```bash
go test ./...
```

When adding new API, update the inline GoDoc comments and this README.
