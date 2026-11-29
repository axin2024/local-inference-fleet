package api

import (
	"net/http"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/fleet"
)

func (s *Server) capacityRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /inference/reservations", s.auth(s.reserve))
	mux.HandleFunc("GET /inference/reservations/{reservation}", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		value, err := s.store.Reservation(r.Context(), i, r.PathValue("reservation"))
		respond(w, value, err)
	}))
	mux.HandleFunc("POST /inference/reservations/{reservation}/cancel", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		value, err := s.store.CancelReservation(r.Context(), i, r.PathValue("reservation"))
		respond(w, value, err)
	}))
	mux.HandleFunc("POST /api/capacity/profiles", s.auth(mutate(func(r *http.Request, i fleet.Identity, p fleet.CapacityProfile) (fleet.CapacityProfile, error) {
		return s.store.RecordProfile(r.Context(), i, p)
	})))
	mux.HandleFunc("POST /api/capacity/pools/{pool}", s.auth(mutate(func(r *http.Request, i fleet.Identity, p fleet.CapacityPool) (fleet.CapacityPool, error) {
		p.Name = r.PathValue("pool")
		return s.store.PutPool(r.Context(), i, p)
	})))
	mux.HandleFunc("POST /api/capacity/classes/{class}", s.auth(mutate(func(r *http.Request, i fleet.Identity, c fleet.ServiceClass) (fleet.ServiceClass, error) {
		c.Name = r.PathValue("class")
		return s.store.PutServiceClass(r.Context(), i, c)
	})))
	mux.HandleFunc("POST /api/capacity/evaluations", s.auth(mutate(func(r *http.Request, i fleet.Identity, e fleet.Evaluation) (fleet.Evaluation, error) {
		return s.store.ApproveSubstitution(r.Context(), i, e)
	})))
	mux.HandleFunc("POST /api/capacity/evaluations/{evaluation}/revoke", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		value, err := s.store.RevokeSubstitution(r.Context(), i, r.PathValue("evaluation"))
		respond(w, value, err)
	}))
	mux.HandleFunc("GET /api/capacity/fair-windows", s.auth(read(s.store.FairWindows)))
	mux.HandleFunc("GET /api/capacity/usage", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		filter, err := requestFilter(r)
		if err != nil {
			problem(w, fleet.ErrInvalid)
			return
		}
		query := r.URL.Query()
		value, err := s.store.UsageLedger(r.Context(), i, fleet.UsageLedgerFilter{
			RequestFilter: filter, Pool: query.Get("pool"), Object: query.Get("object"),
		})
		respond(w, value, err)
	}))
	mux.HandleFunc("GET /api/capacity/windows", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		query := r.URL.Query()
		from, startErr := time.Parse(time.RFC3339Nano, query.Get("from"))
		until, endErr := time.Parse(time.RFC3339Nano, query.Get("until"))
		if startErr != nil || endErr != nil {
			problem(w, fleet.ErrInvalid)
			return
		}
		value, err := s.store.CapacityWindows(r.Context(), i, query.Get("pool"), from, until)
		respond(w, value, err)
	}))
	mux.HandleFunc("POST /api/capacity/plan", s.auth(mutate(func(r *http.Request, i fleet.Identity, input fleet.PlanInput) (fleet.CapacityPlan, error) {
		return s.store.PlanCapacity(r.Context(), i, input)
	})))
	mux.HandleFunc("POST /api/capacity/legacy-routes/{model}", s.auth(mutate(func(r *http.Request, i fleet.Identity, input fleet.RoutePoolInput) (fleet.RoutePoolPreview, error) {
		return s.store.RoutePools(r.Context(), i, r.PathValue("model"), input)
	})))
	mux.HandleFunc("GET /api/capacity", s.auth(read(s.store.CapacityOverview)))
}

func (s *Server) reserve(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
	var input fleet.ReservationInput
	if err := readJSON(w, r, &input); err != nil {
		problem(w, err)
		return
	}
	value, err := s.store.Reserve(r.Context(), i, r.Header.Get("Idempotency-Key"), input)
	if err != nil {
		problem(w, err)
		return
	}
	w.Header().Set("Location", "/inference/reservations/"+value.ID)
	switch {
	case value.State == "rejected":
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusTooManyRequests, value)
	case value.Replayed:
		writeJSON(w, http.StatusOK, value)
	default:
		writeJSON(w, http.StatusAccepted, value)
	}
}
