package worker

import (
	"math"
	"math/rand"
	"time"
)

const (
	backoffBase = 1 * time.Second
	backoffMax  = 5 * time.Minute
	jitterFrac  = 0.25
)

// CalculateBackoff returns exponential backoff with jitter for the
// given attempt number (1-indexed). The result is capped at 5 minutes.
//
//	attempt 1 → ~1s, attempt 2 → ~2s, attempt 3 → ~4s, ...
func CalculateBackoff(attempt int) time.Duration {
	if attempt <= 0 {
		attempt = 1
	}

	expSeconds := float64(backoffBase) * math.Pow(2, float64(attempt-1))
	if expSeconds > float64(backoffMax) {
		expSeconds = float64(backoffMax)
	}

	// Apply ±25% jitter.
	jitter := expSeconds * jitterFrac * (2*rand.Float64() - 1)
	result := time.Duration(expSeconds + jitter)

	if result < 0 {
		result = backoffBase
	}
	return result
}
