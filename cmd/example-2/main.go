// Package main provides a realistic example of the goworkerpool in action.
//
// The example demonstrates:
//   - Fetching initial data from an API (discovery job)
//   - Submitting child jobs via JobEnv (jobs enqueuing other jobs)
//   - Submitting child jobs via SubmitWithContext (external code enqueueing jobs)
//   - Consuming heterogeneous results using a tagged union type (JobResult)
//   - Polling and printing metrics while the pool runs
//   - Graceful shutdown with error aggregation
//
// The example fetches a list of posts from JSONPlaceholder, then fetches comments
// for each post. It supports three modes (-mode flag):
//   - env:    jobs submit child jobs via JobEnv (default)
//   - direct: main submits child jobs via SubmitWithContext after seeing initial result
//   - both:   both approaches are used (each post yields two child jobs)
//
// Build and run:
//
//	go build ./cmd/example
//	./example [-mode=env] [-metrics=true]
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/kim-groenborg-nielsen/goworkerpool"
)

// Post models a JSONPlaceholder post object (subset of fields).
type Post struct {
	ID    int    `json:"id"`
	Title string `json:"title"`
}

// Comment models a JSONPlaceholder comment object (subset of fields).
type Comment struct {
	ID     int    `json:"id"`
	PostID int    `json:"postId"`
	Name   string `json:"name"`
}

// JobResult is a tagged union type allowing jobs to return different result shapes.
//
// Since the pool is generic over a single return type R, we use JobResult to
// hold multiple possible result types. The Kind field identifies which job
// produced the result, and callers can switch on Kind to access the appropriate
// fields (Summary, Post, Comments, or Posts).
//
// Kind values:
//   - "initial": the discovery job; includes Summary and Posts
//   - "comments": a child job fetching comments for a post; includes Post and Comments
type JobResult struct {
	// Kind identifies the result type: "initial" or "comments".
	Kind string

	// Summary provides a human-readable description of the result.
	Summary string

	// Post is the post object associated with a "comments" result.
	Post *Post

	// Comments is the list of comments for a post (populated on "comments" results).
	Comments []Comment

	// Posts is the list of posts from the initial discovery job (populated on "initial" results).
	Posts []Post
}

// submitCommentsViaEnv submits a comment-fetching job to the pool via the provided JobEnv.
//
// This demonstrates how a running job (or a helper called from a job) can enqueue
// additional work back into the pool without access to the pool itself. The JobEnv
// interface provides a limited submission API that the pool grants to jobs.
//
// The submitted job fetches comments for the given post from the JSONPlaceholder API
// and returns them in a JobResult with Kind="comments".
func submitCommentsViaEnv(env workerpool.JobEnv[JobResult], client *http.Client, post Post) error {
	return env.Submit(workerpool.JobFunc[JobResult](func(ctx context.Context, env workerpool.JobEnv[JobResult]) (JobResult, error) {
		// Fetch comments for the post using the provided context (which allows cancellation).
		req, _ := http.NewRequestWithContext(ctx, "GET", fmt.Sprintf("https://jsonplaceholder.typicode.com/posts/%d/comments", post.ID), nil)
		resp, err := client.Do(req)
		if err != nil {
			return JobResult{}, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return JobResult{}, fmt.Errorf("comments: status %d", resp.StatusCode)
		}
		var comments []Comment
		if err := json.NewDecoder(resp.Body).Decode(&comments); err != nil {
			return JobResult{}, err
		}
		return JobResult{
			Kind:     "comments",
			Summary:  fmt.Sprintf("post %d -> %d comments", post.ID, len(comments)),
			Post:     &post,
			Comments: comments,
		}, nil
	}))
}

// submitCommentsDirect submits a comment-fetching job directly to the pool using SubmitWithContext.
//
// This demonstrates how code outside a running job (e.g., the main goroutine) can
// submit work to the pool in a context-aware manner. The ctx parameter is respected:
// if the context is done before the job is queued, SubmitWithContext returns ctx.Err().
//
// The submitted job fetches comments for the given post and returns them in a JobResult
// with Kind="comments". The function includes a small sleep to simulate processing delay.
func submitCommentsDirect(p *workerpool.Pool[JobResult], client *http.Client, post Post, ctx context.Context) error {
	job := workerpool.JobFunc[JobResult](func(ctx context.Context, env workerpool.JobEnv[JobResult]) (JobResult, error) {
		// Fetch comments for the post using the provided context.
		req, _ := http.NewRequestWithContext(ctx, "GET", fmt.Sprintf("https://jsonplaceholder.typicode.com/posts/%d/comments", post.ID), nil)
		resp, err := client.Do(req)
		if err != nil {
			return JobResult{}, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return JobResult{}, fmt.Errorf("comments: status %d", resp.StatusCode)
		}
		var comments []Comment
		if err := json.NewDecoder(resp.Body).Decode(&comments); err != nil {
			return JobResult{}, err
		}
		time.Sleep(500 * time.Millisecond) // simulate some processing delay
		return JobResult{
			Kind:     "comments",
			Summary:  fmt.Sprintf("post %d -> %d comments", post.ID, len(comments)),
			Post:     &post,
			Comments: comments,
		}, nil
	})
	// Use SubmitWithContext to respect the caller's context (backpressure).
	return p.SubmitWithContext(ctx, job)
}

// main orchestrates the example workflow:
//  1. Create and start a pool with 4 workers
//  2. Submit an initial discovery job that fetches posts from the API
//  3. Depending on the mode, jobs submit child jobs (via JobEnv) or main submits
//     child jobs (via SubmitWithContext)
//  4. Optionally poll and print metrics every second
//  5. Consume results, tracking completion
//  6. Shutdown the pool gracefully
//
// Flags:
//
//	-mode: submission mode (env|direct|both, default: env)
//	-metrics: enable periodic metrics polling (default: true)
//
// The example uses a 20-second timeout context to prevent hanging indefinitely.
func main() {
	mode := flag.String("mode", "env", "submission mode: env|direct|both (env: jobs submit children via JobEnv; direct: main submits children via SubmitWithContext; both: do both)")
	metricsFlag := flag.Bool("metrics", true, "enable periodic metrics polling and printing")
	flag.Parse()

	// Use a parent context with a timeout so the example doesn't hang forever.
	// In production, you might use context.Background() and control shutdown
	// via signal handlers (e.g., SIGINT, SIGTERM).
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Create a pool with 4 workers and a queue of 32.
	p := workerpool.NewPool[JobResult](workerpool.PoolOptions{Size: 4, Queue: 32})
	if err := p.Start(ctx); err != nil {
		log.Fatalf("start: %v", err)
	}

	// Start a metrics poller goroutine if requested.
	// This demonstrates how to observe pool counters while jobs are running.
	doneMetrics := make(chan struct{})
	if *metricsFlag {
		go func() {
			ticker := time.NewTicker(1 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					// Metrics() returns a point-in-time snapshot of counters.
					m := p.Metrics()
					fmt.Printf("METRICS: submitted=%d completed=%d failed=%d canceled=%d in_flight=%d queue=%d\n",
						m.Submitted, m.Completed, m.Failed, m.Canceled, m.InFlight, m.QueueLen)
				case <-doneMetrics:
					return
				}
			}
		}()
	}

	client := &http.Client{Timeout: 5 * time.Second}

	// Submit the initial discovery job: fetch posts and optionally submit child jobs.
	_ = p.Submit(workerpool.JobFunc[JobResult](func(ctx context.Context, env workerpool.JobEnv[JobResult]) (JobResult, error) {
		// Fetch a small list of posts from the API (limited to 3 for brevity).
		req, _ := http.NewRequestWithContext(ctx, "GET", "https://jsonplaceholder.typicode.com/posts?_limit=3", nil)
		resp, err := client.Do(req)
		if err != nil {
			return JobResult{}, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return JobResult{}, fmt.Errorf("posts: status %d", resp.StatusCode)
		}
		var posts []Post
		if err := json.NewDecoder(resp.Body).Decode(&posts); err != nil {
			return JobResult{}, err
		}

		// For each post, conditionally submit a child job that fetches comments.
		// This happens via JobEnv if mode is "env" or "both".
		if *mode == "env" || *mode == "both" {
			for _, post := range posts {
				post := post // capture in closure
				if err := submitCommentsViaEnv(env, client, post); err != nil {
					log.Printf("failed to submit child job for post %d: %v", post.ID, err)
				}
			}
		}

		time.Sleep(500 * time.Millisecond) // simulate some processing delay

		// Return the initial result with the posts so main can submit direct jobs if needed.
		return JobResult{Kind: "initial", Summary: fmt.Sprintf("fetched %d posts", len(posts)), Posts: posts}, nil
	}))

	// If mode is direct or both, we will submit child jobs from main after observing
	// the initial result. This code reads from p.Results() and uses the Posts payload
	// to determine which jobs to submit.

	expectedChildren := -1
	collectedChildren := 0
	initialReceived := false

	for {
		select {
		case r, ok := <-p.Results():
			if !ok {
				fmt.Println("results channel closed")
				goto shutdown
			}
			if r.Err != nil {
				fmt.Printf("job error: %v\n", r.Err)
				continue
			}
			res := r.Value
			switch res.Kind {
			case "initial":
				// The discovery job completed. Parse the summary to determine expected child count.
				initialReceived = true
				fmt.Printf("initial: %s\n", res.Summary)
				var n int
				if _, err := fmt.Sscanf(res.Summary, "fetched %d posts", &n); err == nil {
					expectedChildren = n
				}
				// If direct or both modes, submit direct jobs from main using the Posts returned.
				// This shows how external code can submit work respecting the pool's context.
				if *mode == "direct" || *mode == "both" {
					for _, post := range res.Posts {
						if err := submitCommentsDirect(p, client, post, ctx); err != nil {
							log.Printf("direct submit failed for post %d: %v", post.ID, err)
						}
						if *mode == "both" {
							// When both modes are enabled, each post will have two child jobs.
							expectedChildren++
						}
					}
				}
			case "comments":
				// A child job completed and returned comments for a post.
				collectedChildren++
				if res.Post != nil {
					fmt.Printf("comments for post %d (%q): %d comments\n", res.Post.ID, res.Post.Title, len(res.Comments))
				} else {
					fmt.Printf("comments: %s\n", res.Summary)
				}
			default:
				fmt.Printf("unknown result kind: %v\n", res)
			}

			// Exit the result loop once we've collected all expected children.
			if initialReceived && expectedChildren >= 0 && collectedChildren >= expectedChildren {
				goto shutdown
			}

		case <-ctx.Done():
			// The parent context expired (timeout or cancellation).
			fmt.Printf("context done while waiting for results: %v\n", ctx.Err())
			goto shutdown
		}
	}

shutdown:
	// Stop the metrics poller goroutine.
	close(doneMetrics)
	// Shutdown the pool: close submit channel, wait for workers, and report errors.
	if err := p.Shutdown(context.Background()); err != nil {
		log.Printf("shutdown: %v", err)
	}
	fmt.Println("example finished")
}
