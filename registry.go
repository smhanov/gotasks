package gotasks

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// HandlerFunc is a typed task handler function.
type HandlerFunc[T any] func(ctx context.Context, payload T) error

// HandlerOptions configures a registered task handler.
type HandlerOptions struct {
	// MaxConcurrent is the maximum number of concurrent executions for this task type.
	// Defaults to 1 if <= 0.
	MaxConcurrent int

	// DefaultPriority is the default priority for tasks of this type.
	// Higher values are executed first. Defaults to 0.
	DefaultPriority int

	// FailurePolicy determines what happens when the handler returns an error.
	// Defaults to StopOnError().
	FailurePolicy FailurePolicy

	// Timeout is the per-task execution timeout.
	// Zero means no timeout beyond the parent context.
	Timeout time.Duration
}

// registeredHandler is an internal representation of a registered handler.
type registeredHandler struct {
	taskType string
	decode   func([]byte) (any, error)
	invoke   func(context.Context, any) error
	opts     HandlerOptions
}

// registry holds all registered task handlers.
type registry struct {
	handlers map[string]*registeredHandler
}

func newRegistry() *registry {
	return &registry{
		handlers: make(map[string]*registeredHandler),
	}
}

func (r *registry) get(taskType string) (*registeredHandler, bool) {
	h, ok := r.handlers[taskType]
	return h, ok
}

func (r *registry) register(h *registeredHandler) error {
	if _, exists := r.handlers[h.taskType]; exists {
		return fmt.Errorf("%w: %q", ErrDuplicateTaskType, h.taskType)
	}
	r.handlers[h.taskType] = h
	return nil
}

func (r *registry) registeredTypes() []string {
	types := make([]string, 0, len(r.handlers))
	for t := range r.handlers {
		types = append(types, t)
	}
	return types
}

// Register registers a typed task handler with the manager.
// The task type must be unique within the manager.
func Register[T any](m *Manager, taskType string, handler HandlerFunc[T], opts HandlerOptions) error {
	if opts.MaxConcurrent <= 0 {
		opts.MaxConcurrent = 1
	}
	if opts.FailurePolicy == nil {
		opts.FailurePolicy = StopOnError()
	}

	h := &registeredHandler{
		taskType: taskType,
		decode: func(data []byte) (any, error) {
			var payload T
			if err := json.Unmarshal(data, &payload); err != nil {
				return nil, fmt.Errorf("failed to decode payload for task type %q: %w", taskType, err)
			}
			return payload, nil
		},
		invoke: func(ctx context.Context, payload any) error {
			return handler(ctx, payload.(T))
		},
		opts: opts,
	}

	return m.registry.register(h)
}

// MustRegister is like Register but panics on error.
func MustRegister[T any](m *Manager, taskType string, handler HandlerFunc[T], opts HandlerOptions) {
	if err := Register(m, taskType, handler, opts); err != nil {
		panic(err)
	}
}
