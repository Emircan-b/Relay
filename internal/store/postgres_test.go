package store_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/Emircan-b/relay/internal/store"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

var (
	testPool  *pgxpool.Pool
	testStore *store.PostgresStore
)

func TestMain(m *testing.M) {
	ctx := context.Background()

	pgContainer, err := postgres.Run(ctx,
		"postgres:16-alpine",
		postgres.WithDatabase("relay_test"),
		postgres.WithUsername("relay"),
		postgres.WithPassword("relay"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(30*time.Second),
		),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to start postgres container: %v\n", err)
		os.Exit(1)
	}

	connStr, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to get connection string: %v\n", err)
		os.Exit(1)
	}

	// Run migrations.
	mig, err := migrate.New("file://../../migrations", connStr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to create migrator: %v\n", err)
		os.Exit(1)
	}
	if err := mig.Up(); err != nil && err != migrate.ErrNoChange {
		fmt.Fprintf(os.Stderr, "failed to run migrations: %v\n", err)
		os.Exit(1)
	}
	mig.Close()

	testPool, err = pgxpool.New(ctx, connStr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to create pool: %v\n", err)
		os.Exit(1)
	}

	testStore = store.NewPostgresStore(testPool)

	code := m.Run()

	testPool.Close()
	_ = pgContainer.Terminate(ctx)

	os.Exit(code)
}

func truncateJobs(t *testing.T) {
	t.Helper()
	_, err := testPool.Exec(context.Background(), "TRUNCATE TABLE jobs")
	if err != nil {
		t.Fatalf("failed to truncate jobs: %v", err)
	}
}

func mustEnqueue(t *testing.T, params store.EnqueueParams) store.Job {
	t.Helper()
	job, err := testStore.Enqueue(context.Background(), params)
	if err != nil {
		t.Fatalf("failed to enqueue: %v", err)
	}
	return job
}

func ptrStr(s string) *string { return &s }

func TestEnqueueAndGetByID(t *testing.T) {
	truncateJobs(t)
	ctx := context.Background()

	payload := json.RawMessage(`{"to":"test@example.com"}`)
	job := mustEnqueue(t, store.EnqueueParams{
		Queue:       "email",
		Type:        "send_email",
		Payload:     payload,
		Priority:    5,
		MaxAttempts: 3,
	})

	if job.ID == uuid.Nil {
		t.Fatal("expected non-nil job ID")
	}
	if job.Queue != "email" {
		t.Errorf("expected queue 'email', got %q", job.Queue)
	}
	if job.Type != "send_email" {
		t.Errorf("expected type 'send_email', got %q", job.Type)
	}
	if job.Status != store.StatusPending {
		t.Errorf("expected status pending, got %q", job.Status)
	}
	if job.Priority != 5 {
		t.Errorf("expected priority 5, got %d", job.Priority)
	}
	if job.Attempt != 0 {
		t.Errorf("expected attempt 0, got %d", job.Attempt)
	}
	if job.MaxAttempts != 3 {
		t.Errorf("expected max_attempts 3, got %d", job.MaxAttempts)
	}

	// Fetch by ID and compare.
	fetched, err := testStore.GetByID(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetByID failed: %v", err)
	}
	if fetched.ID != job.ID {
		t.Errorf("expected ID %s, got %s", job.ID, fetched.ID)
	}
	if fetched.Queue != job.Queue {
		t.Errorf("expected queue %q, got %q", job.Queue, fetched.Queue)
	}
}

func TestEnqueueIdempotency(t *testing.T) {
	truncateJobs(t)

	key := "unique-key-1"
	params := store.EnqueueParams{
		Queue:          "email",
		Type:           "send_email",
		Payload:        json.RawMessage(`{"to":"a@b.com"}`),
		IdempotencyKey: &key,
	}

	job1, err := testStore.Enqueue(context.Background(), params)
	if err != nil {
		t.Fatalf("first enqueue failed: %v", err)
	}

	// Second enqueue with same key should return the same job.
	params.Payload = json.RawMessage(`{"to":"different@b.com"}`)
	job2, err := testStore.Enqueue(context.Background(), params)
	if err != nil {
		t.Fatalf("second enqueue failed: %v", err)
	}

	if job1.ID != job2.ID {
		t.Errorf("expected same job ID, got %s and %s", job1.ID, job2.ID)
	}
}

func TestGetByID_NotFound(t *testing.T) {
	truncateJobs(t)

	_, err := testStore.GetByID(context.Background(), uuid.New())
	if err != store.ErrJobNotFound {
		t.Errorf("expected ErrJobNotFound, got %v", err)
	}
}

func TestFetchNext_PriorityOrder(t *testing.T) {
	truncateJobs(t)
	ctx := context.Background()

	// Enqueue low-priority first, then high-priority.
	mustEnqueue(t, store.EnqueueParams{Queue: "work", Type: "low", Priority: 1})
	high := mustEnqueue(t, store.EnqueueParams{Queue: "work", Type: "high", Priority: 10})

	job, err := testStore.FetchNext(ctx, "work")
	if err != nil {
		t.Fatalf("FetchNext failed: %v", err)
	}
	if job == nil {
		t.Fatal("expected a job, got nil")
	}
	if job.ID != high.ID {
		t.Errorf("expected high-priority job %s, got %s", high.ID, job.ID)
	}
	if job.Status != store.StatusRunning {
		t.Errorf("expected status running, got %q", job.Status)
	}
	if job.Attempt != 1 {
		t.Errorf("expected attempt 1, got %d", job.Attempt)
	}
	if job.StartedAt == nil {
		t.Error("expected started_at to be set")
	}
}

func TestFetchNext_SkipLocked(t *testing.T) {
	truncateJobs(t)
	ctx := context.Background()

	mustEnqueue(t, store.EnqueueParams{Queue: "work", Type: "task"})

	// First fetch should get the job.
	job1, err := testStore.FetchNext(ctx, "work")
	if err != nil {
		t.Fatalf("first FetchNext failed: %v", err)
	}
	if job1 == nil {
		t.Fatal("expected a job from first fetch")
	}

	// Second fetch should get nothing (job is locked/running).
	job2, err := testStore.FetchNext(ctx, "work")
	if err != nil {
		t.Fatalf("second FetchNext failed: %v", err)
	}
	if job2 != nil {
		t.Error("expected nil from second fetch, but got a job")
	}
}

func TestFetchNext_SkipLocked_Concurrent(t *testing.T) {
	truncateJobs(t)
	ctx := context.Background()

	// Enqueue exactly one job.
	mustEnqueue(t, store.EnqueueParams{Queue: "work", Type: "task"})

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		fetched  []*store.Job
		fetchErr []error
	)

	// Launch 5 concurrent fetchers.
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			job, err := testStore.FetchNext(ctx, "work")
			mu.Lock()
			fetched = append(fetched, job)
			fetchErr = append(fetchErr, err)
			mu.Unlock()
		}()
	}
	wg.Wait()

	for i, err := range fetchErr {
		if err != nil {
			t.Errorf("fetcher %d error: %v", i, err)
		}
	}

	gotCount := 0
	for _, job := range fetched {
		if job != nil {
			gotCount++
		}
	}
	if gotCount != 1 {
		t.Errorf("expected exactly 1 fetcher to get the job, got %d", gotCount)
	}
}

func TestFetchNext_RespectsScheduledAt(t *testing.T) {
	truncateJobs(t)
	ctx := context.Background()

	futureTime := time.Now().Add(1 * time.Hour)
	mustEnqueue(t, store.EnqueueParams{
		Queue:       "work",
		Type:        "task",
		ScheduledAt: &futureTime,
	})

	job, err := testStore.FetchNext(ctx, "work")
	if err != nil {
		t.Fatalf("FetchNext failed: %v", err)
	}
	if job != nil {
		t.Error("expected nil for future-scheduled job, but got a job")
	}
}

func TestFetchNext_EmptyQueue(t *testing.T) {
	truncateJobs(t)

	job, err := testStore.FetchNext(context.Background(), "nonexistent")
	if err != nil {
		t.Fatalf("FetchNext failed: %v", err)
	}
	if job != nil {
		t.Error("expected nil for empty queue")
	}
}

func TestDelete_Pending(t *testing.T) {
	truncateJobs(t)
	ctx := context.Background()

	job := mustEnqueue(t, store.EnqueueParams{Queue: "work", Type: "task"})

	if err := testStore.Delete(ctx, job.ID); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	// Verify the job is gone.
	_, err := testStore.GetByID(ctx, job.ID)
	if err != store.ErrJobNotFound {
		t.Errorf("expected ErrJobNotFound after delete, got %v", err)
	}
}

func TestDelete_NonPending(t *testing.T) {
	truncateJobs(t)
	ctx := context.Background()

	job := mustEnqueue(t, store.EnqueueParams{Queue: "work", Type: "task"})

	// Move to running.
	runningJob, err := testStore.FetchNext(ctx, "work")
	if err != nil {
		t.Fatalf("FetchNext failed: %v", err)
	}
	if runningJob == nil {
		t.Fatal("expected a job from FetchNext, got nil")
	}

	err = testStore.Delete(ctx, job.ID)
	if err != store.ErrJobNotPending {
		t.Errorf("expected ErrJobNotPending, got %v", err)
	}
}

func TestDelete_NotFound(t *testing.T) {
	truncateJobs(t)

	err := testStore.Delete(context.Background(), uuid.New())
	if err != store.ErrJobNotFound {
		t.Errorf("expected ErrJobNotFound, got %v", err)
	}
}

func TestMarkCompleted(t *testing.T) {
	truncateJobs(t)
	ctx := context.Background()

	mustEnqueue(t, store.EnqueueParams{Queue: "work", Type: "task"})
	job, err := testStore.FetchNext(ctx, "work")
	if err != nil {
		t.Fatalf("FetchNext failed: %v", err)
	}
	if job == nil {
		t.Fatal("expected a job from FetchNext, got nil")
	}

	if err := testStore.MarkCompleted(ctx, job.ID); err != nil {
		t.Fatalf("MarkCompleted failed: %v", err)
	}

	updated, _ := testStore.GetByID(ctx, job.ID)
	if updated.Status != store.StatusCompleted {
		t.Errorf("expected completed, got %q", updated.Status)
	}
	if updated.CompletedAt == nil {
		t.Error("expected completed_at to be set")
	}
}

func TestMarkFailed(t *testing.T) {
	truncateJobs(t)
	ctx := context.Background()

	mustEnqueue(t, store.EnqueueParams{Queue: "work", Type: "task"})
	job, err := testStore.FetchNext(ctx, "work")
	if err != nil {
		t.Fatalf("FetchNext failed: %v", err)
	}
	if job == nil {
		t.Fatal("expected a job from FetchNext, got nil")
	}

	if err := testStore.MarkFailed(ctx, job.ID, "something broke"); err != nil {
		t.Fatalf("MarkFailed failed: %v", err)
	}

	updated, _ := testStore.GetByID(ctx, job.ID)
	if updated.Status != store.StatusFailed {
		t.Errorf("expected failed, got %q", updated.Status)
	}
	if updated.LastError == nil || *updated.LastError != "something broke" {
		t.Errorf("expected last_error 'something broke', got %v", updated.LastError)
	}
}

func TestMarkDead(t *testing.T) {
	truncateJobs(t)
	ctx := context.Background()

	mustEnqueue(t, store.EnqueueParams{Queue: "work", Type: "task"})
	job, err := testStore.FetchNext(ctx, "work")
	if err != nil {
		t.Fatalf("FetchNext failed: %v", err)
	}
	if job == nil {
		t.Fatal("expected a job from FetchNext, got nil")
	}

	if err := testStore.MarkDead(ctx, job.ID, "gave up"); err != nil {
		t.Fatalf("MarkDead failed: %v", err)
	}

	updated, _ := testStore.GetByID(ctx, job.ID)
	if updated.Status != store.StatusDead {
		t.Errorf("expected dead, got %q", updated.Status)
	}
}

func TestRetryFromFailed(t *testing.T) {
	truncateJobs(t)
	ctx := context.Background()

	mustEnqueue(t, store.EnqueueParams{Queue: "work", Type: "task"})
	job, err := testStore.FetchNext(ctx, "work")
	if err != nil {
		t.Fatalf("FetchNext failed: %v", err)
	}
	if job == nil {
		t.Fatal("expected a job from FetchNext, got nil")
	}
	testStore.MarkFailed(ctx, job.ID, "err")

	if err := testStore.Retry(ctx, job.ID); err != nil {
		t.Fatalf("Retry failed: %v", err)
	}

	updated, _ := testStore.GetByID(ctx, job.ID)
	if updated.Status != store.StatusPending {
		t.Errorf("expected pending, got %q", updated.Status)
	}
	if updated.Attempt != 0 {
		t.Errorf("expected attempt reset to 0, got %d", updated.Attempt)
	}
	if updated.LastError != nil {
		t.Errorf("expected last_error nil, got %v", updated.LastError)
	}
}

func TestRetryFromDead(t *testing.T) {
	truncateJobs(t)
	ctx := context.Background()

	mustEnqueue(t, store.EnqueueParams{Queue: "work", Type: "task"})
	job, err := testStore.FetchNext(ctx, "work")
	if err != nil {
		t.Fatalf("FetchNext failed: %v", err)
	}
	if job == nil {
		t.Fatal("expected a job from FetchNext, got nil")
	}
	testStore.MarkDead(ctx, job.ID, "dead")

	if err := testStore.Retry(ctx, job.ID); err != nil {
		t.Fatalf("Retry failed: %v", err)
	}

	updated, _ := testStore.GetByID(ctx, job.ID)
	if updated.Status != store.StatusPending {
		t.Errorf("expected pending, got %q", updated.Status)
	}
}

func TestRetry_NotFound(t *testing.T) {
	truncateJobs(t)

	err := testStore.Retry(context.Background(), uuid.New())
	if err != store.ErrJobNotFound {
		t.Errorf("expected ErrJobNotFound, got %v", err)
	}
}

func TestRetry_PendingJob(t *testing.T) {
	truncateJobs(t)

	job := mustEnqueue(t, store.EnqueueParams{Queue: "work", Type: "task"})

	err := testStore.Retry(context.Background(), job.ID)
	if err == nil {
		t.Error("expected error when retrying a pending job")
	}
}

func TestScheduleRetry(t *testing.T) {
	truncateJobs(t)
	ctx := context.Background()

	mustEnqueue(t, store.EnqueueParams{Queue: "work", Type: "task"})
	job, err := testStore.FetchNext(ctx, "work")
	if err != nil {
		t.Fatalf("FetchNext failed: %v", err)
	}
	if job == nil {
		t.Fatal("expected a job from FetchNext, got nil")
	}
	testStore.MarkFailed(ctx, job.ID, "transient")

	retryAt := time.Now().Add(30 * time.Second)
	if err := testStore.ScheduleRetry(ctx, job.ID, retryAt); err != nil {
		t.Fatalf("ScheduleRetry failed: %v", err)
	}

	updated, _ := testStore.GetByID(ctx, job.ID)
	if updated.Status != store.StatusPending {
		t.Errorf("expected pending, got %q", updated.Status)
	}
	if updated.ScheduledAt.Before(time.Now()) {
		t.Error("expected scheduled_at to be in the future")
	}
}

func TestList_FilterByQueue(t *testing.T) {
	truncateJobs(t)

	mustEnqueue(t, store.EnqueueParams{Queue: "email", Type: "task"})
	mustEnqueue(t, store.EnqueueParams{Queue: "email", Type: "task"})
	mustEnqueue(t, store.EnqueueParams{Queue: "reports", Type: "task"})

	jobs, err := testStore.List(context.Background(), store.ListParams{Queue: "email"})
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(jobs) != 2 {
		t.Errorf("expected 2 jobs, got %d", len(jobs))
	}
}

func TestList_FilterByStatus(t *testing.T) {
	truncateJobs(t)
	ctx := context.Background()

	mustEnqueue(t, store.EnqueueParams{Queue: "work", Type: "task"})
	mustEnqueue(t, store.EnqueueParams{Queue: "work", Type: "task"})
	testStore.FetchNext(ctx, "work") // one becomes running

	jobs, err := testStore.List(ctx, store.ListParams{Status: "pending"})
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(jobs) != 1 {
		t.Errorf("expected 1 pending job, got %d", len(jobs))
	}
}

func TestList_Pagination(t *testing.T) {
	truncateJobs(t)

	for i := 0; i < 5; i++ {
		mustEnqueue(t, store.EnqueueParams{Queue: "work", Type: "task"})
	}

	page1, err := testStore.List(context.Background(), store.ListParams{Limit: 2, Offset: 0})
	if err != nil {
		t.Fatalf("List page 1 failed: %v", err)
	}
	if len(page1) != 2 {
		t.Errorf("expected 2 jobs in page 1, got %d", len(page1))
	}

	page2, err := testStore.List(context.Background(), store.ListParams{Limit: 2, Offset: 2})
	if err != nil {
		t.Fatalf("List page 2 failed: %v", err)
	}
	if len(page2) != 2 {
		t.Errorf("expected 2 jobs in page 2, got %d", len(page2))
	}

	// Verify no overlap.
	if page1[0].ID == page2[0].ID {
		t.Error("pages should not overlap")
	}
}

func TestQueueStats(t *testing.T) {
	truncateJobs(t)
	ctx := context.Background()

	mustEnqueue(t, store.EnqueueParams{Queue: "email", Type: "task"})
	mustEnqueue(t, store.EnqueueParams{Queue: "email", Type: "task"})
	mustEnqueue(t, store.EnqueueParams{Queue: "reports", Type: "task"})

	// Move one email job to running.
	testStore.FetchNext(ctx, "email")

	stats, err := testStore.QueueStats(ctx)
	if err != nil {
		t.Fatalf("QueueStats failed: %v", err)
	}
	if len(stats) != 2 {
		t.Fatalf("expected 2 queues, got %d", len(stats))
	}

	var emailStats, reportStats store.QueueStat
	for _, s := range stats {
		switch s.Queue {
		case "email":
			emailStats = s
		case "reports":
			reportStats = s
		}
	}

	if emailStats.Pending != 1 {
		t.Errorf("email: expected 1 pending, got %d", emailStats.Pending)
	}
	if emailStats.Running != 1 {
		t.Errorf("email: expected 1 running, got %d", emailStats.Running)
	}
	if reportStats.Pending != 1 {
		t.Errorf("reports: expected 1 pending, got %d", reportStats.Pending)
	}
}
