package queue

import (
	"context"

	"github.com/vldmoraru/job-runner-go/internal/domain"
)

type Queue struct {
	ch chan string
}

// New creates a queue. Panics if size <= 0.
func New(size int) *Queue {
	if size <= 0 {
		panic("queue: size must be > 0")
	}
	return &Queue{ch: make(chan string, size)}
}

// Enqueue is non-blocking. Returns ErrQueueFull if at capacity.
func (q *Queue) Enqueue(id string) error {
	select {
	case q.ch <- id:
		return nil
	default:
		return domain.ErrQueueFull
	}
}

// Dequeue blocks until a job is available, ctx is cancelled, or the channel is closed.
func (q *Queue) Dequeue(ctx context.Context) (string, error) {
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case id, ok := <-q.ch:
		if !ok {
			return "", nil
		}
		return id, nil
	}
}

// Close signals workers to drain remaining items and stop.
func (q *Queue) Close() {
	close(q.ch)
}
