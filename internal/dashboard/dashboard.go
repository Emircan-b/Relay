package dashboard

import (
	"embed"
	"fmt"
	"html/template"
	"log/slog"
	"net/http"
	"time"

	"github.com/Emircan-b/relay/internal/store"
)

//go:embed templates/*.html
var templateFS embed.FS

var tmpl = template.Must(template.New("dashboard").Funcs(template.FuncMap{
	"statusClass": func(status store.JobStatus) string {
		switch status {
		case store.StatusCompleted:
			return "completed"
		case store.StatusFailed:
			return "failed"
		case store.StatusDead:
			return "dead"
		case store.StatusRunning:
			return "running"
		default:
			return "pending"
		}
	},
	"timeAgo": func(t time.Time) string {
		d := time.Since(t)
		switch {
		case d < time.Minute:
			return "just now"
		case d < time.Hour:
			return fmt.Sprintf("%dm ago", int(d.Minutes()))
		case d < 24*time.Hour:
			return fmt.Sprintf("%dh ago", int(d.Hours()))
		default:
			return t.Format("2006-01-02 15:04:05")
		}
	},
	"shortID": func(id string) string {
		if len(id) > 8 {
			return id[:8]
		}
		return id
	},
}).ParseFS(templateFS, "templates/*.html"))

type dashboardData struct {
	Stats      []store.QueueStat
	RecentJobs []store.Job
	UpdatedAt  time.Time
}

// NewHandler creates an HTTP handler for the dashboard page.
func NewHandler(s store.Store, logger *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()

		stats, err := s.QueueStats(ctx)
		if err != nil {
			logger.Error("dashboard: queue stats failed", "error", err)
			http.Error(w, "failed to load dashboard", http.StatusInternalServerError)
			return
		}

		jobs, err := s.List(ctx, store.ListParams{Limit: 20})
		if err != nil {
			logger.Error("dashboard: list jobs failed", "error", err)
			http.Error(w, "failed to load dashboard", http.StatusInternalServerError)
			return
		}

		data := dashboardData{
			Stats:      stats,
			RecentJobs: jobs,
			UpdatedAt:  time.Now(),
		}

		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := tmpl.ExecuteTemplate(w, "dashboard.html", data); err != nil {
			logger.Error("dashboard: template render failed", "error", err)
		}
	})
}
