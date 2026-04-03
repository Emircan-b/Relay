package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresStore implements Store using PostgreSQL with pgx.
type PostgresStore struct {
	pool *pgxpool.Pool
}

// NewPostgresStore creates a new PostgresStore backed by the given connection pool.
func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{pool: pool}
}

func (s *PostgresStore) Enqueue(ctx context.Context, params EnqueueParams) (Job, error) {
	maxAttempts := params.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 3
	}

	payload := params.Payload
	if payload == nil {
		payload = json.RawMessage(`{}`)
	}

	query := `
		INSERT INTO jobs (queue, type, payload, priority, max_attempts, scheduled_at, idempotency_key)
		VALUES ($1, $2, $3, $4, $5, COALESCE($6::timestamptz, now()), $7)
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING id, queue, type, payload, status, priority, attempt,
		          max_attempts, last_error, idempotency_key,
		          created_at, scheduled_at, started_at, completed_at`

	rows, err := s.pool.Query(ctx, query,
		params.Queue, params.Type, payload,
		params.Priority, maxAttempts, params.ScheduledAt, params.IdempotencyKey,
	)
	if err != nil {
		return Job{}, fmt.Errorf("store.Enqueue: %w", err)
	}

	job, err := pgx.CollectOneRow(rows, pgx.RowToStructByName[Job])
	if err != nil {
		// INSERT returned no rows — idempotency key conflict.
		// Fetch the existing job instead.
		if errors.Is(err, pgx.ErrNoRows) && params.IdempotencyKey != nil {
			return s.getByIdempotencyKey(ctx, *params.IdempotencyKey)
		}
		return Job{}, fmt.Errorf("store.Enqueue: %w", err)
	}

	return job, nil
}

func (s *PostgresStore) getByIdempotencyKey(ctx context.Context, key string) (Job, error) {
	query := `
		SELECT id, queue, type, payload, status, priority, attempt,
		       max_attempts, last_error, idempotency_key,
		       created_at, scheduled_at, started_at, completed_at
		FROM jobs
		WHERE idempotency_key = $1`

	rows, err := s.pool.Query(ctx, query, key)
	if err != nil {
		return Job{}, fmt.Errorf("store.getByIdempotencyKey: %w", err)
	}

	job, err := pgx.CollectOneRow(rows, pgx.RowToStructByName[Job])
	if err != nil {
		return Job{}, fmt.Errorf("store.getByIdempotencyKey: %w", err)
	}
	return job, nil
}

func (s *PostgresStore) GetByID(ctx context.Context, id uuid.UUID) (Job, error) {
	query := `
		SELECT id, queue, type, payload, status, priority, attempt,
		       max_attempts, last_error, idempotency_key,
		       created_at, scheduled_at, started_at, completed_at
		FROM jobs
		WHERE id = $1`

	rows, err := s.pool.Query(ctx, query, id)
	if err != nil {
		return Job{}, fmt.Errorf("store.GetByID: %w", err)
	}

	job, err := pgx.CollectOneRow(rows, pgx.RowToStructByName[Job])
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Job{}, ErrJobNotFound
		}
		return Job{}, fmt.Errorf("store.GetByID: %w", err)
	}
	return job, nil
}

func (s *PostgresStore) List(ctx context.Context, params ListParams) ([]Job, error) {
	query := `
		SELECT id, queue, type, payload, status, priority, attempt,
		       max_attempts, last_error, idempotency_key,
		       created_at, scheduled_at, started_at, completed_at
		FROM jobs
		WHERE 1=1`

	args := []any{}
	argIdx := 1

	if params.Queue != "" {
		query += fmt.Sprintf(" AND queue = $%d", argIdx)
		args = append(args, params.Queue)
		argIdx++
	}
	if params.Status != "" {
		query += fmt.Sprintf(" AND status = $%d", argIdx)
		args = append(args, params.Status)
		argIdx++
	}

	query += " ORDER BY created_at DESC"

	limit := params.Limit
	if limit <= 0 {
		limit = 50
	}
	query += fmt.Sprintf(" LIMIT $%d", argIdx)
	args = append(args, limit)
	argIdx++

	if params.Offset > 0 {
		query += fmt.Sprintf(" OFFSET $%d", argIdx)
		args = append(args, params.Offset)
	}

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("store.List: %w", err)
	}

	jobs, err := pgx.CollectRows(rows, pgx.RowToStructByName[Job])
	if err != nil {
		return nil, fmt.Errorf("store.List: %w", err)
	}
	return jobs, nil
}

func (s *PostgresStore) Delete(ctx context.Context, id uuid.UUID) error {
	// First check if the job exists and its status.
	var status JobStatus
	err := s.pool.QueryRow(ctx, "SELECT status FROM jobs WHERE id = $1", id).Scan(&status)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrJobNotFound
		}
		return fmt.Errorf("store.Delete: %w", err)
	}

	if status != StatusPending {
		return ErrJobNotPending
	}

	_, err = s.pool.Exec(ctx, "DELETE FROM jobs WHERE id = $1 AND status = 'pending'", id)
	if err != nil {
		return fmt.Errorf("store.Delete: %w", err)
	}
	return nil
}

func (s *PostgresStore) FetchNext(ctx context.Context, queue string) (*Job, error) {
	query := `
		WITH next AS (
			SELECT id
			FROM jobs
			WHERE queue = $1
			  AND status = 'pending'
			  AND scheduled_at <= now()
			ORDER BY priority DESC, created_at ASC
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs
		SET status = 'running',
		    started_at = now(),
		    attempt = attempt + 1
		FROM next
		WHERE jobs.id = next.id
		RETURNING jobs.id, jobs.queue, jobs.type, jobs.payload, jobs.status,
		          jobs.priority, jobs.attempt, jobs.max_attempts, jobs.last_error,
		          jobs.idempotency_key, jobs.created_at, jobs.scheduled_at,
		          jobs.started_at, jobs.completed_at`

	rows, err := s.pool.Query(ctx, query, queue)
	if err != nil {
		return nil, fmt.Errorf("store.FetchNext: %w", err)
	}

	job, err := pgx.CollectOneRow(rows, pgx.RowToStructByName[Job])
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("store.FetchNext: %w", err)
	}
	return &job, nil
}

func (s *PostgresStore) MarkCompleted(ctx context.Context, id uuid.UUID) error {
	tag, err := s.pool.Exec(ctx,
		"UPDATE jobs SET status = 'completed', completed_at = now() WHERE id = $1 AND status = 'running'",
		id,
	)
	if err != nil {
		return fmt.Errorf("store.MarkCompleted: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrJobNotFound
	}
	return nil
}

func (s *PostgresStore) MarkFailed(ctx context.Context, id uuid.UUID, errMsg string) error {
	tag, err := s.pool.Exec(ctx,
		"UPDATE jobs SET status = 'failed', last_error = $2 WHERE id = $1 AND status = 'running'",
		id, errMsg,
	)
	if err != nil {
		return fmt.Errorf("store.MarkFailed: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrJobNotFound
	}
	return nil
}

func (s *PostgresStore) MarkDead(ctx context.Context, id uuid.UUID, errMsg string) error {
	tag, err := s.pool.Exec(ctx,
		"UPDATE jobs SET status = 'dead', last_error = $2 WHERE id = $1",
		id, errMsg,
	)
	if err != nil {
		return fmt.Errorf("store.MarkDead: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrJobNotFound
	}
	return nil
}

func (s *PostgresStore) Retry(ctx context.Context, id uuid.UUID) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE jobs
		 SET status = 'pending',
		     attempt = 0,
		     last_error = NULL,
		     started_at = NULL,
		     completed_at = NULL,
		     scheduled_at = now()
		 WHERE id = $1 AND status IN ('failed', 'dead')`,
		id,
	)
	if err != nil {
		return fmt.Errorf("store.Retry: %w", err)
	}
	if tag.RowsAffected() == 0 {
		// Check if job exists at all.
		var exists bool
		err := s.pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM jobs WHERE id = $1)", id).Scan(&exists)
		if err != nil {
			return fmt.Errorf("store.Retry: %w", err)
		}
		if !exists {
			return ErrJobNotFound
		}
		return fmt.Errorf("store.Retry: job %s is not in failed or dead status", id)
	}
	return nil
}

func (s *PostgresStore) ScheduleRetry(ctx context.Context, id uuid.UUID, scheduledAt time.Time) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE jobs
		 SET status = 'pending',
		     last_error = NULL,
		     started_at = NULL,
		     completed_at = NULL,
		     scheduled_at = $2
		 WHERE id = $1 AND status = 'failed'`,
		id, scheduledAt,
	)
	if err != nil {
		return fmt.Errorf("store.ScheduleRetry: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrJobNotFound
	}
	return nil
}

func (s *PostgresStore) QueueStats(ctx context.Context) ([]QueueStat, error) {
	query := `
		SELECT queue,
		       COUNT(*) FILTER (WHERE status = 'pending')   AS pending,
		       COUNT(*) FILTER (WHERE status = 'running')   AS running,
		       COUNT(*) FILTER (WHERE status = 'completed') AS completed,
		       COUNT(*) FILTER (WHERE status = 'failed')    AS failed,
		       COUNT(*) FILTER (WHERE status = 'dead')      AS dead
		FROM jobs
		GROUP BY queue
		ORDER BY queue`

	rows, err := s.pool.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("store.QueueStats: %w", err)
	}

	stats, err := pgx.CollectRows(rows, pgx.RowToStructByName[QueueStat])
	if err != nil {
		return nil, fmt.Errorf("store.QueueStats: %w", err)
	}
	return stats, nil
}
