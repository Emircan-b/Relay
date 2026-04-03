package handler

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/Emircan-b/relay/internal/store"
)

// SendEmailHandler simulates sending an email.
type SendEmailHandler struct {
	Logger *slog.Logger
}

func (h *SendEmailHandler) Execute(ctx context.Context, job store.Job) error {
	var payload struct {
		To      string `json:"to"`
		Subject string `json:"subject"`
	}
	if err := json.Unmarshal(job.Payload, &payload); err != nil {
		return err
	}

	h.Logger.InfoContext(ctx, "sending email",
		"job_id", job.ID,
		"to", payload.To,
		"subject", payload.Subject,
	)

	select {
	case <-time.After(100 * time.Millisecond):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// GenerateReportHandler simulates generating a report.
type GenerateReportHandler struct {
	Logger *slog.Logger
}

func (h *GenerateReportHandler) Execute(ctx context.Context, job store.Job) error {
	var payload struct {
		ReportType string `json:"report_type"`
	}
	_ = json.Unmarshal(job.Payload, &payload)

	h.Logger.InfoContext(ctx, "generating report",
		"job_id", job.ID,
		"report_type", payload.ReportType,
	)

	select {
	case <-time.After(200 * time.Millisecond):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ResizeImageHandler simulates resizing an image.
type ResizeImageHandler struct {
	Logger *slog.Logger
}

func (h *ResizeImageHandler) Execute(ctx context.Context, job store.Job) error {
	var payload struct {
		URL    string `json:"url"`
		Width  int    `json:"width"`
		Height int    `json:"height"`
	}
	_ = json.Unmarshal(job.Payload, &payload)

	h.Logger.InfoContext(ctx, "resizing image",
		"job_id", job.ID,
		"url", payload.URL,
		"width", payload.Width,
		"height", payload.Height,
	)

	select {
	case <-time.After(150 * time.Millisecond):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
