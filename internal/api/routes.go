package api

import (
	"log/slog"
	"net/http"

	"github.com/Emircan-b/relay/internal/metrics"
	"github.com/Emircan-b/relay/internal/store"
)

// NewRouter creates the HTTP handler with all API routes registered.
// The metrics parameter is optional (can be nil).
func NewRouter(s store.Store, logger *slog.Logger, m *metrics.Metrics) http.Handler {
	mux := http.NewServeMux()
	h := &server{store: s, logger: logger, metrics: m}

	mux.HandleFunc("POST /jobs", h.handleEnqueue)
	mux.HandleFunc("GET /jobs/{id}", h.handleGetJob)
	mux.HandleFunc("GET /jobs", h.handleListJobs)
	mux.HandleFunc("DELETE /jobs/{id}", h.handleDeleteJob)
	mux.HandleFunc("POST /jobs/{id}/retry", h.handleRetryJob)
	mux.HandleFunc("GET /queues", h.handleQueueStats)
	mux.HandleFunc("GET /healthz", h.handleHealthz)

	var handler http.Handler = mux
	handler = RecoverMiddleware(logger)(handler)
	handler = LoggingMiddleware(logger)(handler)

	return handler
}

type server struct {
	store   store.Store
	logger  *slog.Logger
	metrics *metrics.Metrics
}
