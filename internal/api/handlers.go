package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/Emircan-b/relay/internal/store"
	"github.com/google/uuid"
)

func (s *server) handleEnqueue(w http.ResponseWriter, r *http.Request) {
	var params store.EnqueueParams
	if err := json.NewDecoder(r.Body).Decode(&params); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	if params.Queue == "" {
		writeError(w, http.StatusBadRequest, "queue is required")
		return
	}
	if params.Type == "" {
		writeError(w, http.StatusBadRequest, "type is required")
		return
	}

	job, err := s.store.Enqueue(r.Context(), params)
	if err != nil {
		s.logger.Error("enqueue failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to enqueue job")
		return
	}

	if s.metrics != nil {
		s.metrics.RecordEnqueue(job.Queue)
	}

	writeJSON(w, http.StatusCreated, job)
}

func (s *server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid job ID")
		return
	}

	job, err := s.store.GetByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrJobNotFound) {
			writeError(w, http.StatusNotFound, "job not found")
			return
		}
		s.logger.Error("get job failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to get job")
		return
	}

	writeJSON(w, http.StatusOK, job)
}

func (s *server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()

	limit, _ := strconv.Atoi(q.Get("limit"))
	offset, _ := strconv.Atoi(q.Get("offset"))

	params := store.ListParams{
		Queue:  q.Get("queue"),
		Status: q.Get("status"),
		Limit:  limit,
		Offset: offset,
	}

	jobs, err := s.store.List(r.Context(), params)
	if err != nil {
		s.logger.Error("list jobs failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to list jobs")
		return
	}

	writeJSON(w, http.StatusOK, jobs)
}

func (s *server) handleDeleteJob(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid job ID")
		return
	}

	if err := s.store.Delete(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrJobNotFound) {
			writeError(w, http.StatusNotFound, "job not found")
			return
		}
		if errors.Is(err, store.ErrJobNotPending) {
			writeError(w, http.StatusConflict, "only pending jobs can be deleted")
			return
		}
		s.logger.Error("delete job failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to delete job")
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (s *server) handleRetryJob(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid job ID")
		return
	}

	if err := s.store.Retry(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrJobNotFound) {
			writeError(w, http.StatusNotFound, "job not found")
			return
		}
		s.logger.Error("retry job failed", "error", err)
		writeError(w, http.StatusConflict, "job cannot be retried in its current state")
		return
	}

	// Return the updated job.
	job, err := s.store.GetByID(r.Context(), id)
	if err != nil {
		s.logger.Error("get job after retry failed", "error", err)
		writeError(w, http.StatusInternalServerError, "retry succeeded but failed to fetch updated job")
		return
	}

	writeJSON(w, http.StatusOK, job)
}

func (s *server) handleQueueStats(w http.ResponseWriter, r *http.Request) {
	stats, err := s.store.QueueStats(r.Context())
	if err != nil {
		s.logger.Error("queue stats failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to get queue stats")
		return
	}

	writeJSON(w, http.StatusOK, stats)
}

func (s *server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
