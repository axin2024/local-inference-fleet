package api

import (
	"errors"
	"net/http"

	"github.com/axin2024/local-inference-fleet/internal/fleet"
)

func (s *Server) applicationRoutes(mux *http.ServeMux) {
	s.classificationRoutes(mux)
	// A 4 MiB JSONL string can use six wire bytes per escaped character.
	const uploadLimit = (4<<20)*6 + (64 << 10)
	mux.HandleFunc("POST /v1/batch-jobs/preview", s.authenticate(mutateLimit(uploadLimit, func(r *http.Request, i fleet.Identity, input fleet.ClassificationInput) (fleet.ClassificationJob, error) {
		return s.store.SubmitClassification(r.Context(), i, "", input, false)
	}), s.store.IdentifyInference))
	mux.HandleFunc("POST /v1/batch-jobs", s.authenticate(mutateLimit(uploadLimit, func(r *http.Request, i fleet.Identity, input struct {
		fleet.ClassificationInput
		AcceptValid bool `json:"submit_valid_rows"`
	}) (fleet.ClassificationJob, error) {
		key := r.Header.Get("X-Request-ID")
		if key == "" {
			return fleet.ClassificationJob{}, fleet.ErrInvalid
		}
		return s.store.SubmitClassification(r.Context(), i, key, input.ClassificationInput, input.AcceptValid)
	}), s.store.IdentifyInference))
	mux.HandleFunc("GET /api/applications", s.auth(read(s.store.Applications)))
	mux.HandleFunc("POST /api/applications", s.auth(mutate(func(r *http.Request, i fleet.Identity, app fleet.Application) (fleet.Application, error) {
		return s.store.SaveApplication(r.Context(), i, app)
	})))
	mux.HandleFunc("GET /api/applications/{app}", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		value, err := s.store.Application(r.Context(), i, r.PathValue("app"))
		respond(w, value, err)
	}))
	mux.HandleFunc("GET /api/applications/{app}/keys", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		value, err := s.store.ApplicationKeys(r.Context(), i, r.PathValue("app"))
		respond(w, value, err)
	}))
	mux.HandleFunc("POST /api/applications/{app}/keys", s.auth(mutate(func(r *http.Request, i fleet.Identity, input fleet.ApplicationKeyInput) (fleet.ApplicationGrant, error) {
		return s.store.IssueApplicationKey(r.Context(), i, r.PathValue("app"), input)
	})))
	mux.HandleFunc("DELETE /api/applications/{app}/keys/{id}", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		err := s.store.RevokeApplicationKey(r.Context(), i, r.PathValue("app"), r.PathValue("id"))
		respond(w, state{"revoked"}, err)
	}))
	mux.HandleFunc("GET /api/applications/{app}/budget", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		value, err := s.store.ApplicationBudget(r.Context(), i, r.PathValue("app"), r.URL.Query().Get("period"))
		respond(w, value, err)
	}))
	mux.HandleFunc("GET /api/applications/{app}/requests", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		filter, err := requestFilter(r)
		if err != nil {
			problem(w, err)
			return
		}
		value, err := s.store.ApplicationRequests(r.Context(), i, r.PathValue("app"), r.URL.Query().Get("id"), filter)
		respond(w, value, err)
	}))
}

func applicationProblem(w http.ResponseWriter, err error) {
	var rejection *fleet.ApplicationRejection
	if !errors.As(err, &rejection) {
		problem(w, err)
		return
	}
	status := http.StatusTooManyRequests
	switch rejection.Reason {
	case "application-model-not-allowed":
		status = http.StatusForbidden
	case "service-class-model-or-context":
		status = http.StatusUnprocessableEntity
	case "service-class-unavailable":
		status = http.StatusServiceUnavailable
	case "application-rate-limit":
		w.Header().Set("Retry-After", "60")
	}
	writeError(w, status, rejection.Reason, "The request was rejected before dispatch. Consult the application request record.")
}
