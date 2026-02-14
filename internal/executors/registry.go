package executors

import (
	"context"
	"encoding/json"

	"github.com/vldmoraru/job-runner-go/internal/domain"
)

type Executor func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error)

type Registry struct {
	executors map[string]Executor
}

func NewRegistry() *Registry {
	return &Registry{executors: make(map[string]Executor)}
}

func (r *Registry) Register(name string, exec Executor) {
	r.executors[name] = exec
}

func (r *Registry) Get(name string) (Executor, error) {
	exec, ok := r.executors[name]
	if !ok {
		return nil, domain.ErrUnknownJobType
	}
	return exec, nil
}
