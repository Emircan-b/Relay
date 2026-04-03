package store

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

// JobStatus represents the lifecycle state of a job.
type JobStatus string

const (
	StatusPending   JobStatus = "pending"
	StatusRunning   JobStatus = "running"
	StatusCompleted JobStatus = "completed"
	StatusFailed    JobStatus = "failed"
	StatusDead      JobStatus = "dead"
)

// Sentinel errors returned by Store methods.
var (
	ErrJobNotFound  = errors.New("job not found")
	ErrJobNotPending = errors.New("job is not in pending status")
)

// Job represents a unit of work in the queue.
type Job struct {
	ID             uuid.UUID       `db:"id"              json:"id"`
	Queue          string          `db:"queue"           json:"queue"`
	Type           string          `db:"type"            json:"type"`
	Payload        json.RawMessage `db:"payload"         json:"payload"`
	Status         JobStatus       `db:"status"          json:"status"`
	Priority       int             `db:"priority"        json:"priority"`
	Attempt        int             `db:"attempt"         json:"attempt"`
	MaxAttempts    int             `db:"max_attempts"    json:"max_attempts"`
	LastError      *string         `db:"last_error"      json:"last_error,omitempty"`
	IdempotencyKey *string         `db:"idempotency_key" json:"idempotency_key,omitempty"`
	CreatedAt      time.Time       `db:"created_at"      json:"created_at"`
	ScheduledAt    time.Time       `db:"scheduled_at"    json:"scheduled_at"`
	StartedAt      *time.Time      `db:"started_at"      json:"started_at,omitempty"`
	CompletedAt    *time.Time      `db:"completed_at"    json:"completed_at,omitempty"`
}

// EnqueueParams holds the parameters for creating a new job.
type EnqueueParams struct {
	Queue          string          `json:"queue"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	Priority       int             `json:"priority"`
	MaxAttempts    int             `json:"max_attempts"`
	ScheduledAt    *time.Time      `json:"scheduled_at,omitempty"`
	IdempotencyKey *string         `json:"idempotency_key,omitempty"`
}

// ListParams holds filtering and pagination options for listing jobs.
type ListParams struct {
	Queue  string
	Status string
	Limit  int
	Offset int
}

// QueueStat holds aggregate counts for a single queue.
type QueueStat struct {
	Queue     string `db:"queue"     json:"queue"`
	Pending   int    `db:"pending"   json:"pending"`
	Running   int    `db:"running"   json:"running"`
	Completed int    `db:"completed" json:"completed"`
	Failed    int    `db:"failed"    json:"failed"`
	Dead      int    `db:"dead"      json:"dead"`
}
