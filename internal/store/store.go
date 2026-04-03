package store

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// Store defines the data access interface for job persistence.
type Store interface {
	// Enqueue creates a new job. If an idempotency key is provided and
	// already exists, the existing job is returned without error.
	Enqueue(ctx context.Context, params EnqueueParams) (Job, error)

	// GetByID retrieves a job by its ID. Returns ErrJobNotFound if
	// the job does not exist.
	GetByID(ctx context.Context, id uuid.UUID) (Job, error)

	// List returns jobs matching the given filters with pagination.
	List(ctx context.Context, params ListParams) ([]Job, error)

	// Delete removes a pending job. Returns ErrJobNotFound if the job
	// does not exist, or ErrJobNotPending if it is not in pending status.
	Delete(ctx context.Context, id uuid.UUID) error

	// FetchNext atomically selects and locks the highest-priority pending
	// job for the given queue using SELECT ... FOR UPDATE SKIP LOCKED,
	// marks it as running, and returns it. Returns nil if no job is available.
	FetchNext(ctx context.Context, queue string) (*Job, error)

	// MarkCompleted transitions a running job to completed status.
	MarkCompleted(ctx context.Context, id uuid.UUID) error

	// MarkFailed transitions a running job to failed status with an error message.
	MarkFailed(ctx context.Context, id uuid.UUID, errMsg string) error

	// MarkDead transitions a job to dead status (final failure).
	MarkDead(ctx context.Context, id uuid.UUID, errMsg string) error

	// Retry resets a failed or dead job back to pending status so it
	// can be picked up again. Returns ErrJobNotFound if the job does
	// not exist.
	Retry(ctx context.Context, id uuid.UUID) error

	// ScheduleRetry moves a failed job back to pending with a future
	// scheduled_at time (for automatic retry with backoff).
	ScheduleRetry(ctx context.Context, id uuid.UUID, scheduledAt time.Time) error

	// QueueStats returns aggregate job counts grouped by queue.
	QueueStats(ctx context.Context) ([]QueueStat, error)
}
