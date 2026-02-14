package service

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/vldmoraru/job-runner-go/internal/domain"
	"github.com/vldmoraru/job-runner-go/internal/executors"
	"github.com/vldmoraru/job-runner-go/internal/queue"
	"github.com/vldmoraru/job-runner-go/internal/repo/memory"
)

type Config struct {
	WorkerCount   int
	QueueSize     int
	JobTimeout    time.Duration
	ShutdownGrace time.Duration
}

type JobService struct {
	cfg      Config
	store    *memory.Store
	queue    *queue.Queue
	registry *executors.Registry
	logger   *slog.Logger

	// cancels holds cancel functions for running jobs, protected by mu.
	mu      sync.Mutex
	cancels map[string]context.CancelFunc

	wg sync.WaitGroup

	// ready is closed when shutting down to reject new jobs.
	ready    chan struct{}
	shutdown chan struct{}
}

func New(cfg Config, store *memory.Store, q *queue.Queue, reg *executors.Registry, logger *slog.Logger) *JobService {
	return &JobService{
		cfg:      cfg,
		store:    store,
		queue:    q,
		registry: reg,
		logger:   logger,
		cancels:  make(map[string]context.CancelFunc),
		ready:    make(chan struct{}),
		shutdown: make(chan struct{}),
	}
}

// Start launches the worker pool.
func (s *JobService) Start(ctx context.Context) {
	for i := range s.cfg.WorkerCount {
		s.wg.Add(1)
		go s.worker(ctx, i)
	}
}

func (s *JobService) Ready() bool {
	select {
	case <-s.ready:
		return false
	default:
		return true
	}
}

func (s *JobService) Submit(req domain.CreateJobRequest) (*domain.Job, error) {
	if !s.Ready() {
		return nil, domain.ErrQueueFull
	}

	if _, err := s.registry.Get(req.Type); err != nil {
		return nil, err
	}

	now := time.Now()
	job := &domain.Job{
		ID:        domain.NewID(),
		Type:      req.Type,
		Payload:   req.Payload,
		Status:    domain.StatusPending,
		CreatedAt: now,
		UpdatedAt: now,
	}

	s.store.Save(job)

	if err := s.queue.Enqueue(job.ID); err != nil {
		// Mark job as failed to provide consistent view if caller polls by ID.
		job.Status = domain.StatusFailed
		job.Error = "queue full"
		_ = s.store.Update(job)
		return nil, domain.ErrQueueFull
	}

	s.logger.Info("job submitted", "job_id", job.ID, "type", job.Type)
	return job, nil
}

func (s *JobService) GetJob(id string) (*domain.Job, error) {
	return s.store.Get(id)
}

func (s *JobService) CancelJob(id string) error {
	job, err := s.store.Get(id)
	if err != nil {
		return err
	}

	if job.Status.IsTerminal() {
		return domain.ErrJobNotCancellable
	}

	if job.Status == domain.StatusPending {
		job.Status = domain.StatusCancelled
		_ = s.store.Update(job)
		s.logger.Info("job cancelled (was pending)", "job_id", id)
		return nil
	}

	// For running jobs, call cancel to interrupt execution.
	s.mu.Lock()
	cancel, ok := s.cancels[id]
	s.mu.Unlock()
	if ok {
		cancel()
		s.logger.Info("job cancellation requested", "job_id", id)
	}

	return nil
}

// Stop initiates graceful shutdown.
func (s *JobService) Stop() {
	close(s.ready)
	s.queue.Close()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		s.logger.Info("all workers stopped cleanly")
	case <-time.After(s.cfg.ShutdownGrace):
		s.logger.Warn("shutdown grace period expired, cancelling in-flight jobs")
		s.cancelAll()
		// Give workers a moment to react to cancellation.
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			s.logger.Error("workers did not exit after cancellation")
		}
	}
}

func (s *JobService) worker(ctx context.Context, id int) {
	defer s.wg.Done()
	s.logger.Info("worker started", "worker_id", id)

	for {
		jobID, err := s.queue.Dequeue(ctx)
		if err != nil {
			s.logger.Info("worker stopping (context done)", "worker_id", id)
			return
		}
		if jobID == "" {
			s.logger.Info("worker stopping (queue closed)", "worker_id", id)
			return
		}

		s.executeJob(ctx, jobID)
	}
}

func (s *JobService) executeJob(parentCtx context.Context, jobID string) {
	job, err := s.store.Get(jobID)
	if err != nil {
		s.logger.Error("worker: job not found in store", "job_id", jobID)
		return
	}

	if job.Status != domain.StatusPending {
		return
	}

	exec, err := s.registry.Get(job.Type)
	if err != nil {
		job.Status = domain.StatusFailed
		job.Error = err.Error()
		_ = s.store.Update(job)
		return
	}

	jobCtx, cancel := context.WithTimeout(parentCtx, s.cfg.JobTimeout)

	s.mu.Lock()
	s.cancels[jobID] = cancel
	s.mu.Unlock()

	job.Status = domain.StatusRunning
	_ = s.store.Update(job)
	s.logger.Info("job started", "job_id", jobID, "type", job.Type)

	result, execErr := exec(jobCtx, job.Payload)

	cancel()
	s.mu.Lock()
	delete(s.cancels, jobID)
	s.mu.Unlock()

	// Re-fetch to avoid overwriting concurrent cancel.
	job, err = s.store.Get(jobID)
	if err != nil {
		return
	}

	if job.Status == domain.StatusCancelled {
		return
	}

	if execErr != nil {
		job.Status = domain.StatusFailed
		job.Error = execErr.Error()
		s.logger.Warn("job failed", "job_id", jobID, "error", execErr)
	} else {
		job.Status = domain.StatusCompleted
		job.Result = result
		s.logger.Info("job completed", "job_id", jobID)
	}

	_ = s.store.Update(job)
}

func (s *JobService) cancelAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, cancel := range s.cancels {
		cancel()
		s.logger.Info("force-cancelled job", "job_id", id)
	}
}
