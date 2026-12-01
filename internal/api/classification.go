package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/fleet"
)

func (s *Server) classificationRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/applications/{app}/traffic/{pool}", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		out, err := s.store.ClassificationTraffic(r.Context(), i, r.PathValue("app"), r.PathValue("pool"))
		respond(w, out, err)
	}))
	mux.HandleFunc("PUT /api/pools/{pool}/batch-policy", s.auth(mutate(func(r *http.Request, i fleet.Identity, p fleet.BatchPolicy) (fleet.BatchPolicy, error) {
		return s.store.SetBatchPolicy(r.Context(), i, r.PathValue("pool"), p)
	})))
	for _, action := range []string{"", "results", "pause", "resume", "retry"} {
		pattern := "GET /v1/batch-jobs/{job}"
		if action != "" {
			if action == "results" {
				pattern += "/results"
			} else {
				pattern = "POST /v1/batch-jobs/{job}/" + action
			}
		}
		mux.HandleFunc(pattern, s.authenticate(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
			command := action
			if command == "results" {
				command = ""
			}
			out, err := s.store.ClassificationStatus(r.Context(), i, r.PathValue("job"), command, action == "results")
			respond(w, out, err)
		}, s.store.IdentifyInference))
	}
	mux.HandleFunc("POST /v1/batch-jobs/{job}/next", s.authenticate(s.nextClassification, s.store.IdentifyInference))
	mux.HandleFunc("POST /v1/batch-jobs/{job}/sample", s.authenticate(mutate(func(r *http.Request, i fleet.Identity, input struct {
		Size int `json:"size"`
	}) (fleet.ClassificationQuality, error) {
		if input.Size < 1 {
			return fleet.ClassificationQuality{}, fleet.ErrInvalid
		}
		return s.store.ClassificationQuality(r.Context(), i, r.PathValue("job"), input.Size)
	}), s.store.IdentifyInference))
	mux.HandleFunc("GET /v1/batch-jobs/{job}/sample", s.authenticate(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		out, err := s.store.ClassificationQuality(r.Context(), i, r.PathValue("job"), 0)
		respond(w, out, err)
	}, s.store.IdentifyInference))
}

type classificationResponse struct {
	bytes.Buffer
	headers http.Header
	status  int
}

func (w *classificationResponse) Header() http.Header  { return w.headers }
func (w *classificationResponse) WriteHeader(code int) { w.status = code }

func classificationLabel(raw []byte) string {
	var response struct {
		Choices []struct {
			Message Message `json:"message"`
		} `json:"choices"`
	}
	if json.Unmarshal(raw, &response) != nil || len(response.Choices) != 1 {
		return ""
	}
	// Read each token so a duplicate label field cannot silently override its predecessor.
	d := json.NewDecoder(bytes.NewBufferString(response.Choices[0].Message.Content))
	start, err := d.Token()
	if err != nil || start != json.Delim('{') {
		return ""
	}
	key, err := d.Token()
	if err != nil || key != "label" {
		return ""
	}
	var label string
	if d.Decode(&label) != nil {
		return ""
	}
	end, err := d.Token()
	if err != nil || end != json.Delim('}') {
		return ""
	}
	if _, err = d.Token(); err != io.EOF {
		return ""
	}
	return label
}

func (s *Server) nextClassification(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
	job := r.PathValue("job")
	c, err := s.store.ClaimClassification(r.Context(), i, job)
	if err != nil {
		problem(w, err)
		return
	}
	chat := Chat{Model: c.Pool.Model, MaxTokens: c.MaxTokens, Messages: []Message{{Role: "system", Content: c.Instruction}, {Role: "user", Content: c.Input}}, ResponseFormat: &ResponseFormat{Type: "json_object"}}
	body, err := json.Marshal(chat)
	if err != nil {
		problem(w, err)
		return
	}
	req := r.Clone(r.Context())
	req.Header = make(http.Header)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-ID", c.RequestKey())
	req.Body = io.NopCloser(bytes.NewReader(body))
	req.ContentLength = int64(len(body))
	output := classificationResponse{headers: make(http.Header)}
	s.inferChat(&output, req, i, &c)
	label := ""
	if output.status == http.StatusOK {
		label = classificationLabel(output.Bytes())
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)
	defer cancel()
	_, err = s.store.FinishClassification(ctx, i, c, label)
	if err != nil {
		problem(w, err)
		return
	}
	// Reading status performs a fresh authorization check even if revoked during the engine call.
	out, err := s.store.ClassificationStatus(r.Context(), i, job, "", false)
	respond(w, out, err)
}
