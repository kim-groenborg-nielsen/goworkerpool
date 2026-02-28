package workerpool

// Result holds the outcome of a Job execution.
//
// The generic type parameter R is the concrete result type produced by the
// job. Each job run produces a Result[R] that is emitted on the pool's
// Results() channel. Consumers should inspect Result.Err to determine whether
// the job completed successfully; on success the Value field holds the job's
// returned value.
type Result[R any] struct {
	// Value is the job's returned value when Err is nil.
	// If the job failed or was canceled, Value may be the zero value of R.
	Value R

	// Err is the error returned by the job, or an error produced by the pool
	// (for example when a panic is recovered and converted into an error).
	// Use errors.Is/As to inspect wrapped errors like context.Canceled or
	// context.DeadlineExceeded.
	Err error

	// WorkerID is the numeric identifier of the worker goroutine that executed
	// the job. It is useful for logging or correlating which worker handled
	// which job.
	WorkerID int

	// JobID is a monotonically-increasing identifier assigned by the pool for
	// each job run. It can be used to correlate results with submission order
	// or for tracing/logging purposes.
	JobID int64
}
