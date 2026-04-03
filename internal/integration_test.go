//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/Emircan-b/relay/internal/api"
	"github.com/Emircan-b/relay/internal/handler"
	"github.com/Emircan-b/relay/internal/store"
	"github.com/Emircan-b/relay/internal/worker"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

var (
	testPool  *pgxpool.Pool
	testStore *store.PostgresStore
	logger    *slog.Logger
)

func TestMain(m *testing.M) {
	ctx := context.Background()
	logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	pgContainer, err := postgres.Run(ctx,
		"postgres:16-alpine",
		postgres.WithDatabase("relay_integration"),
		postgres.WithUsername("relay"),
		postgres.WithPassword("relay"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(30*time.Second),
		),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to start postgres: %v\n", err)
		os.Exit(1)
	}

	connStr, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		fmt.Fprintf(os.Stderr, "connection string: %v\n", err)
		os.Exit(1)
	}

	mig, err := migrate.New("file://../migrations", connStr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "migrator: %v\n", err)
		os.Exit(1)
	}
	if err := mig.Up(); err != nil && err != migrate.ErrNoChange {
		fmt.Fprintf(os.Stderr, "migrations: %v\n", err)
		os.Exit(1)
	}
	mig.Close()

	testPool, err = pgxpool.New(ctx, connStr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "pool: %v\n", err)
		os.Exit(1)
	}
	testStore = store.NewPostgresStore(testPool)

	code := m.Run()
	testPool.Close()
	os.Exit(code)
}

// TestEndToEnd_EnqueueProcessComplete enqueues a job via HTTP, lets a
// worker process it, then verifies it moves to "completed" status.
func TestEndToEnd_EnqueueProcessComplete(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Set up a simple handler that always succeeds.
	registry := handler.NewRegistry()
	registry.Register("e2e_success", handler.HandlerFunc(func(ctx context.Context, job store.Job) error {
		return nil
	}))

	// Start worker pool.
	pool := worker.NewPool(testStore, registry, logger, nil)
	pool.AddQueue("e2e", 1, 200*time.Millisecond)

	workerCtx, workerCancel := context.WithCancel(ctx)
	defer workerCancel()

	go pool.Start(workerCtx)

	// Create HTTP server.
	router := api.NewRouter(testStore, logger, nil)
	srv := httptest.NewServer(router)
	defer srv.Close()

	// Enqueue a job via HTTP.
	payload := `{"queue":"e2e","type":"e2e_success","payload":{"msg":"hello"}}`
	resp, err := http.Post(srv.URL+"/jobs", "application/json", bytes.NewBufferString(payload))
	if err != nil {
		t.Fatalf("enqueue request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 201, got %d: %s", resp.StatusCode, body)
	}

	var job store.Job
	json.NewDecoder(resp.Body).Decode(&job)

	// Poll until the job is completed.
	deadline := time.After(10 * time.Second)
	for {
		select {
		case <-deadline:
			t.Fatal("timed out waiting for job to complete")
		default:
		}

		got, err := testStore.GetByID(ctx, job.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if got.Status == store.StatusCompleted {
			t.Logf("job %s completed successfully", job.ID)
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// TestEndToEnd_FailRetryDeadLetter enqueues a job with max_attempts=2
// and a handler that always fails. Verifies the job moves through
// failed → retry → dead status.
func TestEndToEnd_FailRetryDeadLetter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	registry := handler.NewRegistry()
	registry.Register("e2e_fail", handler.HandlerFunc(func(ctx context.Context, job store.Job) error {
		return fmt.Errorf("intentional failure")
	}))

	pool := worker.NewPool(testStore, registry, logger, nil)
	pool.AddQueue("e2e_fail", 1, 200*time.Millisecond)

	workerCtx, workerCancel := context.WithCancel(ctx)
	defer workerCancel()

	go pool.Start(workerCtx)

	// Enqueue a job with max_attempts=2.
	job, err := testStore.Enqueue(ctx, store.EnqueueParams{
		Queue:       "e2e_fail",
		Type:        "e2e_fail",
		MaxAttempts: 2,
		Payload:     json.RawMessage(`{"test":true}`),
	})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	// Wait for the job to be dead-lettered.
	deadline := time.After(20 * time.Second)
	for {
		select {
		case <-deadline:
			got, _ := testStore.GetByID(ctx, job.ID)
			t.Fatalf("timed out; job status=%s, attempt=%d", got.Status, got.Attempt)
		default:
		}

		got, err := testStore.GetByID(ctx, job.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if got.Status == store.StatusDead {
			t.Logf("job %s dead-lettered after %d attempts", job.ID, got.Attempt)
			if got.LastError == nil || *got.LastError == "" {
				t.Error("expected last_error to be set")
			}
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// TestEndToEnd_ListAndQueueStats verifies the HTTP list and queue stats
// endpoints return accurate data.
func TestEndToEnd_ListAndQueueStats(t *testing.T) {
	ctx := context.Background()

	router := api.NewRouter(testStore, logger, nil)
	srv := httptest.NewServer(router)
	defer srv.Close()

	// Enqueue a couple of jobs.
	for i := 0; i < 3; i++ {
		payload := fmt.Sprintf(`{"queue":"stats_test","type":"e2e_success","payload":{"i":%d}}`, i)
		resp, err := http.Post(srv.URL+"/jobs", "application/json", bytes.NewBufferString(payload))
		if err != nil {
			t.Fatalf("enqueue: %v", err)
		}
		resp.Body.Close()
	}

	// Verify list endpoint.
	resp, err := http.Get(srv.URL + "/jobs?queue=stats_test")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	defer resp.Body.Close()

	var jobs []store.Job
	json.NewDecoder(resp.Body).Decode(&jobs)
	if len(jobs) < 3 {
		t.Errorf("expected at least 3 jobs, got %d", len(jobs))
	}

	// Verify queue stats endpoint.
	resp2, err := http.Get(srv.URL + "/queues")
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	defer resp2.Body.Close()

	var stats []store.QueueStat
	json.NewDecoder(resp2.Body).Decode(&stats)

	found := false
	for _, s := range stats {
		if s.Queue == "stats_test" {
			found = true
			if s.Pending < 3 {
				t.Errorf("expected at least 3 pending, got %d", s.Pending)
			}
		}
	}
	if !found {
		_ = ctx // keep import
		t.Error("stats_test queue not found in stats")
	}
}
