package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/vldmoraru/job-runner-go/internal/domain"
	"github.com/vldmoraru/job-runner-go/internal/service"
)

type Handler struct {
	svc *service.JobService
}

func NewHandler(svc *service.JobService) *Handler {
	return &Handler{svc: svc}
}

func (h *Handler) CreateJob(w http.ResponseWriter, r *http.Request) {
	var req domain.CreateJobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "invalid JSON body"})
		return
	}

	if req.Type == "" {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "type is required"})
		return
	}

	job, err := h.svc.Submit(req)
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrQueueFull):
			writeJSON(w, http.StatusTooManyRequests, errorResponse{Error: "queue is full, try again later"})
		case errors.Is(err, domain.ErrUnknownJobType):
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "unknown job type: " + req.Type})
		default:
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "internal error"})
		}
		return
	}

	writeJSON(w, http.StatusCreated, createJobResponse{ID: job.ID})
}

func (h *Handler) GetJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "job id is required"})
		return
	}

	job, err := h.svc.GetJob(id)
	if err != nil {
		if errors.Is(err, domain.ErrJobNotFound) {
			writeJSON(w, http.StatusNotFound, errorResponse{Error: "job not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "internal error"})
		return
	}

	writeJSON(w, http.StatusOK, job)
}

func (h *Handler) CancelJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "job id is required"})
		return
	}

	err := h.svc.CancelJob(id)
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrJobNotFound):
			writeJSON(w, http.StatusNotFound, errorResponse{Error: "job not found"})
		case errors.Is(err, domain.ErrJobNotCancellable):
			writeJSON(w, http.StatusConflict, errorResponse{Error: "job is not cancellable"})
		default:
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "internal error"})
		}
		return
	}

	writeJSON(w, http.StatusOK, statusResponse{Status: "cancelled"})
}

func (h *Handler) Healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, statusResponse{Status: "ok"})
}

func (h *Handler) Readyz(w http.ResponseWriter, _ *http.Request) {
	if !h.svc.Ready() {
		writeJSON(w, http.StatusServiceUnavailable, statusResponse{Status: "shutting down"})
		return
	}
	writeJSON(w, http.StatusOK, statusResponse{Status: "ok"})
}

type createJobResponse struct {
	ID string `json:"id"`
}

type errorResponse struct {
	Error string `json:"error"`
}

type statusResponse struct {
	Status string `json:"status"`
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
