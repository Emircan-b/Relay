package handler

import (
	"context"
	"fmt"

	"github.com/Emircan-b/relay/internal/store"
)

// Handler processes a job of a specific type.
type Handler interface {
	Execute(ctx context.Context, job store.Job) error
}

// HandlerFunc adapts a plain function to the Handler interface.
type HandlerFunc func(ctx context.Context, job store.Job) error

func (f HandlerFunc) Execute(ctx context.Context, job store.Job) error {
	return f(ctx, job)
}

// Registry maps job types to their handlers.
type Registry struct {
	handlers map[string]Handler
}

// NewRegistry creates an empty handler registry.
func NewRegistry() *Registry {
	return &Registry{handlers: make(map[string]Handler)}
}

// Register associates a job type with a handler. Panics if the type
// is already registered to catch misconfiguration at startup.
func (r *Registry) Register(jobType string, h Handler) {
	if _, exists := r.handlers[jobType]; exists {
		panic(fmt.Sprintf("handler already registered for type %q", jobType))
	}
	r.handlers[jobType] = h
}

// Get returns the handler for the given job type.
func (r *Registry) Get(jobType string) (Handler, bool) {
	h, ok := r.handlers[jobType]
	return h, ok
}
