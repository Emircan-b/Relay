package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/Emircan-b/relay/internal/handler"
	"github.com/Emircan-b/relay/internal/metrics"
	"github.com/Emircan-b/relay/internal/store"
	"golang.org/x/sync/errgroup"
)

type queueConfig struct {
	concurrency  int
	pollInterval time.Duration
}

// Pool manages worker goroutines that poll queues and execute job handlers.
type Pool struct {
	store    store.Store
	registry *handler.Registry
	logger   *slog.Logger
	metrics  *metrics.Metrics
	queues   map[string]queueConfig
}

// NewPool creates a worker pool with the given dependencies.
// The metrics parameter is optional (can be nil).
func NewPool(s store.Store, registry *handler.Registry, logger *slog.Logger, m *metrics.Metrics) *Pool {
	return &Pool{
		store:    s,
		registry: registry,
		logger:   logger,
		metrics:  m,
		queues:   make(map[string]queueConfig),
	}
}

// AddQueue registers a queue to be polled with the given concurrency and interval.
func (p *Pool) AddQueue(queue string, concurrency int, pollInterval time.Duration) {
	p.queues[queue] = queueConfig{
		concurrency:  concurrency,
		pollInterval: pollInterval,
	}
}

// Start launches worker goroutines for all registered queues. It blocks
// until the context is cancelled, then waits for in-flight jobs to finish.
func (p *Pool) Start(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)

	for queue, cfg := range p.queues {
		for i := 0; i < cfg.concurrency; i++ {
			g.Go(p.workerLoop(ctx, queue, cfg.pollInterval))
		}
		p.logger.Info("workers started",
			"queue", queue,
			"concurrency", cfg.concurrency,
			"poll_interval", cfg.pollInterval,
		)
	}

	return g.Wait()
}

func (p *Pool) workerLoop(ctx context.Context, queue string, pollInterval time.Duration) func() error {
	return func() error {
		for {
			select {
			case <-ctx.Done():
				return nil
			default:
			}

			if err := p.processNext(ctx, queue); err != nil {
				p.logger.Error("processing error",
					"queue", queue,
					"error", err,
				)
			}

			select {
			case <-ctx.Done():
				return nil
			case <-time.After(pollInterval):
			}
		}
	}
}

func (p *Pool) processNext(ctx context.Context, queue string) error {
	job, err := p.store.FetchNext(ctx, queue)
	if err != nil {
		return fmt.Errorf("fetching next job: %w", err)
	}
	if job == nil {
		return nil
	}

	logger := p.logger.With(
		"job_id", job.ID,
		"queue", job.Queue,
		"type", job.Type,
		"attempt", job.Attempt,
	)

	logger.Info("job picked up")

	h, ok := p.registry.Get(job.Type)
	if !ok {
		errMsg := fmt.Sprintf("unknown handler: %s", job.Type)
		logger.Error(errMsg)
		return p.store.MarkDead(ctx, job.ID, errMsg)
	}

	start := time.Now()
	execErr := h.Execute(ctx, *job)
	duration := time.Since(start)

	if execErr == nil {
		logger.Info("job completed", "duration", duration)
		if p.metrics != nil {
			p.metrics.RecordCompleted(job.Queue, duration)
		}
		return p.store.MarkCompleted(ctx, job.ID)
	}

	logger.Warn("job failed",
		"error", execErr,
		"duration", duration,
	)

	if p.metrics != nil {
		p.metrics.RecordFailed(job.Queue)
	}

	// If attempts exhausted, mark as dead.
	if job.Attempt >= job.MaxAttempts {
		logger.Error("job dead-lettered",
			"max_attempts", job.MaxAttempts,
		)
		return p.store.MarkDead(ctx, job.ID, execErr.Error())
	}

	// Mark failed and schedule retry with backoff.
	if err := p.store.MarkFailed(ctx, job.ID, execErr.Error()); err != nil {
		return fmt.Errorf("marking job failed: %w", err)
	}

	retryAt := time.Now().Add(CalculateBackoff(job.Attempt))
	if err := p.store.ScheduleRetry(ctx, job.ID, retryAt); err != nil {
		return fmt.Errorf("scheduling retry: %w", err)
	}

	logger.Info("job scheduled for retry",
		"retry_at", retryAt,
		"next_attempt", job.Attempt+1,
	)

	return nil
}
