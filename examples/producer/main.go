// Command producer enqueues sample jobs via the relay HTTP API.
// Usage: go run ./examples/producer [base-url]
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"
)

func main() {
	base := "http://localhost:8080"
	if len(os.Args) > 1 {
		base = os.Args[1]
	}

	jobs := []map[string]any{
		{
			"queue":    "email",
			"type":     "send_email",
			"priority": 10,
			"payload":  map[string]string{"to": "alice@example.com", "subject": "Welcome!"},
		},
		{
			"queue":    "email",
			"type":     "send_email",
			"priority": 5,
			"payload":  map[string]string{"to": "bob@example.com", "subject": "Hello Bob"},
		},
		{
			"queue":           "email",
			"type":            "send_email",
			"priority":        1,
			"idempotency_key": "welcome-charlie",
			"payload":         map[string]string{"to": "charlie@example.com", "subject": "Idempotent email"},
		},
		{
			"queue":   "reports",
			"type":    "generate_report",
			"payload": map[string]string{"report_type": "monthly_sales"},
		},
		{
			"queue":   "reports",
			"type":    "generate_report",
			"payload": map[string]string{"report_type": "user_activity"},
		},
		{
			"queue":        "media",
			"type":         "resize_image",
			"scheduled_at": time.Now().Add(30 * time.Second).Format(time.RFC3339),
			"payload":      map[string]any{"url": "https://example.com/photo.jpg", "width": 800, "height": 600},
		},
	}

	for _, job := range jobs {
		body, _ := json.Marshal(job)
		resp, err := http.Post(base+"/jobs", "application/json", bytes.NewReader(body))
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}

		var result map[string]any
		json.NewDecoder(resp.Body).Decode(&result)
		resp.Body.Close()

		fmt.Printf("[%d] %s/%s → id=%s\n", resp.StatusCode, job["queue"], job["type"], result["id"])
	}

	fmt.Println("\ndone — enqueued 6 sample jobs")
}
