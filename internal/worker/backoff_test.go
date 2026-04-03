package worker

import (
	"testing"
	"time"
)

func TestCalculateBackoff_Exponential(t *testing.T) {
	// Verify approximate doubling pattern (ignore jitter).
	prev := time.Duration(0)
	for attempt := 1; attempt <= 5; attempt++ {
		d := CalculateBackoff(attempt)
		if d <= 0 {
			t.Errorf("attempt %d: expected positive duration, got %v", attempt, d)
		}
		if attempt > 1 && d < prev/2 {
			t.Errorf("attempt %d: expected roughly double of previous (%v), got %v", attempt, prev, d)
		}
		prev = d
	}
}

func TestCalculateBackoff_MaxCap(t *testing.T) {
	d := CalculateBackoff(100)
	maxWithJitter := 5*time.Minute + 5*time.Minute/4 // 5m + 25% jitter
	if d > maxWithJitter {
		t.Errorf("expected backoff capped near 5m, got %v", d)
	}
}

func TestCalculateBackoff_HasJitter(t *testing.T) {
	seen := make(map[time.Duration]bool)
	for i := 0; i < 20; i++ {
		seen[CalculateBackoff(3)] = true
	}
	if len(seen) < 2 {
		t.Error("expected jitter to produce different values, got all identical")
	}
}

func TestCalculateBackoff_ZeroAttempt(t *testing.T) {
	d := CalculateBackoff(0)
	if d <= 0 {
		t.Errorf("expected positive duration for attempt 0, got %v", d)
	}
}
