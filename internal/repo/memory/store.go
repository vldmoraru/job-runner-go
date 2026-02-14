package memory

import (
	"sync"
	"time"

	"github.com/vldmoraru/job-runner-go/internal/domain"
)

type Store struct {
	mu   sync.RWMutex
	jobs map[string]*domain.Job
}

func NewStore() *Store {
	return &Store{
		jobs: make(map[string]*domain.Job),
	}
}

// Save stores a copy of the job.
func (s *Store) Save(job *domain.Job) {
	cp := *job
	s.mu.Lock()
	s.jobs[cp.ID] = &cp
	s.mu.Unlock()
}

// Get returns a copy of the job, or ErrJobNotFound.
func (s *Store) Get(id string) (*domain.Job, error) {
	s.mu.RLock()
	j, ok := s.jobs[id]
	if !ok {
		s.mu.RUnlock()
		return nil, domain.ErrJobNotFound
	}
	cp := *j
	s.mu.RUnlock()
	return &cp, nil
}

// Update replaces the stored job with a full copy.
func (s *Store) Update(job *domain.Job) error {
	cp := *job
	cp.UpdatedAt = time.Now()
	s.mu.Lock()
	if _, ok := s.jobs[cp.ID]; !ok {
		s.mu.Unlock()
		return domain.ErrJobNotFound
	}
	s.jobs[cp.ID] = &cp
	s.mu.Unlock()
	return nil
}
