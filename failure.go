package gotasks

import (
	"math"
	"math/rand"
	"time"
)

// FailurePolicy is a function that decides what to do when a task handler fails.
type FailurePolicy func(FailureContext) FailureDecision

// FailureContext contains the information available when deciding how to handle a failure.
type FailureContext struct {
	Task Task
	Err  error
	Now  time.Time
}

// FailureAction indicates the action to take after a task failure.
type FailureAction string

const (
	// FailureActionError marks the task as permanently failed.
	FailureActionError FailureAction = "error"

	// FailureActionRetryAt reschedules the task for a later retry.
	FailureActionRetryAt FailureAction = "retry_at"

	// FailureActionCancel marks the task as cancelled.
	FailureActionCancel FailureAction = "cancel"
)

// FailureDecision contains the decision made by a FailurePolicy.
type FailureDecision struct {
	Action       FailureAction
	RetryAt      *time.Time
	ErrorMessage string
	ErrorType    string
	ErrorDetails string
}

// StopOnError returns a FailurePolicy that always marks tasks as errored.
func StopOnError() FailurePolicy {
	return func(fc FailureContext) FailureDecision {
		return FailureDecision{
			Action:       FailureActionError,
			ErrorMessage: fc.Err.Error(),
		}
	}
}

// RetryFixedDelay returns a FailurePolicy that retries with a fixed delay
// up to maxAttempts total attempts.
func RetryFixedDelay(delay time.Duration, maxAttempts int) FailurePolicy {
	return func(fc FailureContext) FailureDecision {
		if maxAttempts > 0 && fc.Task.Attempts >= maxAttempts {
			return FailureDecision{
				Action:       FailureActionError,
				ErrorMessage: fc.Err.Error(),
				ErrorDetails: "max attempts reached",
			}
		}
		retryAt := fc.Now.Add(delay)
		return FailureDecision{
			Action:       FailureActionRetryAt,
			RetryAt:      &retryAt,
			ErrorMessage: fc.Err.Error(),
		}
	}
}

// RetryExponentialBackoff returns a FailurePolicy that retries with exponential
// backoff starting at base delay, capped at maxDelay, up to maxAttempts total attempts.
func RetryExponentialBackoff(base time.Duration, maxDelay time.Duration, maxAttempts int) FailurePolicy {
	return func(fc FailureContext) FailureDecision {
		if maxAttempts > 0 && fc.Task.Attempts >= maxAttempts {
			return FailureDecision{
				Action:       FailureActionError,
				ErrorMessage: fc.Err.Error(),
				ErrorDetails: "max attempts reached",
			}
		}
		delay := time.Duration(float64(base) * math.Pow(2, float64(fc.Task.Attempts-1)))
		if delay > maxDelay {
			delay = maxDelay
		}
		retryAt := fc.Now.Add(delay)
		return FailureDecision{
			Action:       FailureActionRetryAt,
			RetryAt:      &retryAt,
			ErrorMessage: fc.Err.Error(),
		}
	}
}

// RetryWithJitter returns a FailurePolicy that retries with exponential backoff
// plus random jitter. jitterFraction controls the jitter range as a fraction of the
// computed delay (e.g. 0.5 means ±50%).
func RetryWithJitter(base time.Duration, maxDelay time.Duration, maxAttempts int, jitterFraction float64) FailurePolicy {
	return func(fc FailureContext) FailureDecision {
		if maxAttempts > 0 && fc.Task.Attempts >= maxAttempts {
			return FailureDecision{
				Action:       FailureActionError,
				ErrorMessage: fc.Err.Error(),
				ErrorDetails: "max attempts reached",
			}
		}
		delay := time.Duration(float64(base) * math.Pow(2, float64(fc.Task.Attempts-1)))
		if delay > maxDelay {
			delay = maxDelay
		}
		// Apply jitter: delay ± (delay * jitterFraction)
		jitter := time.Duration(float64(delay) * jitterFraction * (2*rand.Float64() - 1))
		delay += jitter
		if delay < 0 {
			delay = 0
		}
		retryAt := fc.Now.Add(delay)
		return FailureDecision{
			Action:       FailureActionRetryAt,
			RetryAt:      &retryAt,
			ErrorMessage: fc.Err.Error(),
		}
	}
}
