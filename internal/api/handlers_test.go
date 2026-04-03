package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Emircan-b/relay/internal/api"
	"github.com/Emircan-b/relay/internal/store"
	"github.com/google/uuid"
)

// mockStore implements store.Store for API handler tests.
type mockStore struct {
	jobs map[uuid.UUID]store.Job
}

func newMockStore() *mockStore {
	return &mockStore{jobs: make(map[uuid.UUID]store.Job)}
}

func (m *mockStore) Enqueue(_ context.Context, params store.EnqueueParams) (store.Job, error) {
	job := store.Job{
		ID:          uuid.New(),
		Queue:       params.Queue,
		Type:        params.Type,
		Payload:     params.Payload,
		Status:      store.StatusPending,
		Priority:    params.Priority,
		MaxAttempts: params.MaxAttempts,
		CreatedAt:   time.Now(),
		ScheduledAt: time.Now(),
	}
	if job.Payload == nil {
		job.Payload = json.RawMessage(`{}`)
	}
	if job.MaxAttempts <= 0 {
		job.MaxAttempts = 3
	}
	m.jobs[job.ID] = job
	return job, nil
}

func (m *mockStore) GetByID(_ context.Context, id uuid.UUID) (store.Job, error) {
	job, ok := m.jobs[id]
	if !ok {
		return store.Job{}, store.ErrJobNotFound
	}
	return job, nil
}

func (m *mockStore) List(_ context.Context, params store.ListParams) ([]store.Job, error) {
	var result []store.Job
	for _, j := range m.jobs {
		if params.Queue != "" && j.Queue != params.Queue {
			continue
		}
		if params.Status != "" && string(j.Status) != params.Status {
			continue
		}
		result = append(result, j)
	}
	return result, nil
}

func (m *mockStore) Delete(_ context.Context, id uuid.UUID) error {
	job, ok := m.jobs[id]
	if !ok {
		return store.ErrJobNotFound
	}
	if job.Status != store.StatusPending {
		return store.ErrJobNotPending
	}
	delete(m.jobs, id)
	return nil
}

func (m *mockStore) FetchNext(_ context.Context, _ string) (*store.Job, error) {
	return nil, nil
}

func (m *mockStore) MarkCompleted(_ context.Context, id uuid.UUID) error {
	job, ok := m.jobs[id]
	if !ok {
		return store.ErrJobNotFound
	}
	job.Status = store.StatusCompleted
	m.jobs[id] = job
	return nil
}

func (m *mockStore) MarkFailed(_ context.Context, id uuid.UUID, errMsg string) error {
	job, ok := m.jobs[id]
	if !ok {
		return store.ErrJobNotFound
	}
	job.Status = store.StatusFailed
	job.LastError = &errMsg
	m.jobs[id] = job
	return nil
}

func (m *mockStore) MarkDead(_ context.Context, id uuid.UUID, errMsg string) error {
	job, ok := m.jobs[id]
	if !ok {
		return store.ErrJobNotFound
	}
	job.Status = store.StatusDead
	job.LastError = &errMsg
	m.jobs[id] = job
	return nil
}

func (m *mockStore) Retry(_ context.Context, id uuid.UUID) error {
	job, ok := m.jobs[id]
	if !ok {
		return store.ErrJobNotFound
	}
	if job.Status != store.StatusFailed && job.Status != store.StatusDead {
		return store.ErrJobNotPending
	}
	job.Status = store.StatusPending
	job.Attempt = 0
	job.LastError = nil
	m.jobs[id] = job
	return nil
}

func (m *mockStore) ScheduleRetry(_ context.Context, id uuid.UUID, scheduledAt time.Time) error {
	job, ok := m.jobs[id]
	if !ok {
		return store.ErrJobNotFound
	}
	job.Status = store.StatusPending
	job.ScheduledAt = scheduledAt
	m.jobs[id] = job
	return nil
}

func (m *mockStore) QueueStats(_ context.Context) ([]store.QueueStat, error) {
	counts := make(map[string]*store.QueueStat)
	for _, j := range m.jobs {
		s, ok := counts[j.Queue]
		if !ok {
			s = &store.QueueStat{Queue: j.Queue}
			counts[j.Queue] = s
		}
		switch j.Status {
		case store.StatusPending:
			s.Pending++
		case store.StatusRunning:
			s.Running++
		case store.StatusCompleted:
			s.Completed++
		case store.StatusFailed:
			s.Failed++
		case store.StatusDead:
			s.Dead++
		}
	}
	var result []store.QueueStat
	for _, s := range counts {
		result = append(result, *s)
	}
	return result, nil
}

func newTestRouter(s store.Store) http.Handler {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return api.NewRouter(s, logger, nil)
}

func TestHealthz(t *testing.T) {
	router := newTestRouter(newMockStore())
	req := httptest.NewRequest("GET", "/healthz", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}

	var body map[string]string
	json.NewDecoder(w.Body).Decode(&body)
	if body["status"] != "ok" {
		t.Errorf("expected status ok, got %q", body["status"])
	}
}

func TestEnqueue_Valid(t *testing.T) {
	router := newTestRouter(newMockStore())
	payload := `{"queue":"email","type":"send_email","payload":{"to":"a@b.com"}}`
	req := httptest.NewRequest("POST", "/jobs", bytes.NewBufferString(payload))
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusCreated {
		t.Errorf("expected 201, got %d: %s", w.Code, w.Body.String())
	}

	var job store.Job
	json.NewDecoder(w.Body).Decode(&job)
	if job.Queue != "email" {
		t.Errorf("expected queue 'email', got %q", job.Queue)
	}
	if job.Type != "send_email" {
		t.Errorf("expected type 'send_email', got %q", job.Type)
	}
}

func TestEnqueue_MissingQueue(t *testing.T) {
	router := newTestRouter(newMockStore())
	payload := `{"type":"send_email"}`
	req := httptest.NewRequest("POST", "/jobs", bytes.NewBufferString(payload))
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestEnqueue_MissingType(t *testing.T) {
	router := newTestRouter(newMockStore())
	payload := `{"queue":"email"}`
	req := httptest.NewRequest("POST", "/jobs", bytes.NewBufferString(payload))
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestEnqueue_InvalidJSON(t *testing.T) {
	router := newTestRouter(newMockStore())
	req := httptest.NewRequest("POST", "/jobs", bytes.NewBufferString("not json"))
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestGetJob_Found(t *testing.T) {
	ms := newMockStore()
	router := newTestRouter(ms)

	job, _ := ms.Enqueue(context.Background(), store.EnqueueParams{
		Queue: "email", Type: "send_email",
	})

	req := httptest.NewRequest("GET", "/jobs/"+job.ID.String(), nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
}

func TestGetJob_NotFound(t *testing.T) {
	router := newTestRouter(newMockStore())
	req := httptest.NewRequest("GET", "/jobs/"+uuid.New().String(), nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("expected 404, got %d", w.Code)
	}
}

func TestGetJob_InvalidID(t *testing.T) {
	router := newTestRouter(newMockStore())
	req := httptest.NewRequest("GET", "/jobs/not-a-uuid", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestDeleteJob_Pending(t *testing.T) {
	ms := newMockStore()
	router := newTestRouter(ms)

	job, _ := ms.Enqueue(context.Background(), store.EnqueueParams{
		Queue: "email", Type: "send_email",
	})

	req := httptest.NewRequest("DELETE", "/jobs/"+job.ID.String(), nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusNoContent {
		t.Errorf("expected 204, got %d", w.Code)
	}
}

func TestDeleteJob_NotFound(t *testing.T) {
	router := newTestRouter(newMockStore())
	req := httptest.NewRequest("DELETE", "/jobs/"+uuid.New().String(), nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("expected 404, got %d", w.Code)
	}
}

func TestDeleteJob_NonPending(t *testing.T) {
	ms := newMockStore()
	router := newTestRouter(ms)

	job, _ := ms.Enqueue(context.Background(), store.EnqueueParams{
		Queue: "email", Type: "send_email",
	})

	// Simulate running status.
	j := ms.jobs[job.ID]
	j.Status = store.StatusRunning
	ms.jobs[job.ID] = j

	req := httptest.NewRequest("DELETE", "/jobs/"+job.ID.String(), nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusConflict {
		t.Errorf("expected 409, got %d", w.Code)
	}
}

func TestRetryJob_Failed(t *testing.T) {
	ms := newMockStore()
	router := newTestRouter(ms)

	job, _ := ms.Enqueue(context.Background(), store.EnqueueParams{
		Queue: "email", Type: "send_email",
	})

	j := ms.jobs[job.ID]
	j.Status = store.StatusFailed
	ms.jobs[job.ID] = j

	req := httptest.NewRequest("POST", "/jobs/"+job.ID.String()+"/retry", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d: %s", w.Code, w.Body.String())
	}

	var retried store.Job
	json.NewDecoder(w.Body).Decode(&retried)
	if retried.Status != store.StatusPending {
		t.Errorf("expected pending, got %q", retried.Status)
	}
}

func TestRetryJob_NotFound(t *testing.T) {
	router := newTestRouter(newMockStore())
	req := httptest.NewRequest("POST", "/jobs/"+uuid.New().String()+"/retry", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("expected 404, got %d", w.Code)
	}
}

func TestListJobs(t *testing.T) {
	ms := newMockStore()
	router := newTestRouter(ms)

	ms.Enqueue(context.Background(), store.EnqueueParams{Queue: "email", Type: "send_email"})
	ms.Enqueue(context.Background(), store.EnqueueParams{Queue: "reports", Type: "generate_report"})

	req := httptest.NewRequest("GET", "/jobs?queue=email", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}

	var jobs []store.Job
	json.NewDecoder(w.Body).Decode(&jobs)
	if len(jobs) != 1 {
		t.Errorf("expected 1 job, got %d", len(jobs))
	}
}

func TestQueueStats(t *testing.T) {
	ms := newMockStore()
	router := newTestRouter(ms)

	ms.Enqueue(context.Background(), store.EnqueueParams{Queue: "email", Type: "send_email"})

	req := httptest.NewRequest("GET", "/queues", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}

	var stats []store.QueueStat
	json.NewDecoder(w.Body).Decode(&stats)
	if len(stats) != 1 {
		t.Errorf("expected 1 queue stat, got %d", len(stats))
	}
}
