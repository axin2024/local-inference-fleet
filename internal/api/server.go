package api

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/axin2024/local-inference-fleet/internal/engine"
	"github.com/axin2024/local-inference-fleet/internal/fleet"
	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

const bodyLimit = 256 << 10

//go:embed ui/*
var workbench embed.FS

type Server struct {
	store    *fleet.Store
	registry *warehouse.Store
	client   *http.Client
	key      []byte
}

func New(store *fleet.Store, registry *warehouse.Store, master []byte) *Server {
	return &Server{store: store, registry: registry, client: engine.HTTPClient(), key: master}
}

type handler func(http.ResponseWriter, *http.Request, fleet.Identity)

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", asset("index.html", "text/html; charset=utf-8"))
	mux.HandleFunc("GET /fleet.css", asset("fleet.css", "text/css; charset=utf-8"))
	mux.HandleFunc("GET /fleet.js", asset("fleet.js", "text/javascript; charset=utf-8"))
	mux.HandleFunc("GET /applications.js", asset("applications.js", "text/javascript; charset=utf-8"))
	mux.HandleFunc("GET /classification.js", asset("classification.js", "text/javascript; charset=utf-8"))
	mux.HandleFunc("GET /api/health", func(w http.ResponseWriter, r *http.Request) {
		if err := s.store.Ready(r.Context()); err != nil {
			writeError(w, http.StatusServiceUnavailable, "database-unavailable", "Database and schema are required.")
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	mux.HandleFunc("GET /api/identity", s.auth(func(w http.ResponseWriter, _ *http.Request, i fleet.Identity) {
		writeJSON(w, http.StatusOK, i)
	}))
	mux.HandleFunc("GET /api/nodes", s.auth(read(s.store.Nodes)))
	mux.HandleFunc("POST /api/nodes/{node}", s.auth(mutate(func(r *http.Request, i fleet.Identity, in configureNode) (fleet.Node, error) {
		return s.store.ConfigureNode(r.Context(), i, r.PathValue("node"), in.Endpoint, in.Expected)
	})))
	mux.HandleFunc("POST /api/nodes/{node}/retire", s.auth(mutate(func(r *http.Request, i fleet.Identity, in epochInput) (state, error) {
		return state{"retired"}, s.store.RetireNode(r.Context(), i, r.PathValue("node"), in.Epoch)
	})))
	mux.HandleFunc("GET /api/packs", s.auth(read(s.store.Packs)))
	mux.HandleFunc("GET /api/model-imports", s.auth(read(s.store.ModelImports)))
	mux.HandleFunc("GET /api/instances", s.auth(read(s.store.Instances)))
	mux.HandleFunc("POST /api/instances", s.auth(mutate(func(r *http.Request, i fleet.Identity, in fleet.Deployment) (fleet.Instance, error) {
		return s.store.Deploy(r.Context(), i, in)
	})))
	mux.HandleFunc("GET /api/instances/{instance}", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		result, err := s.store.Instance(r.Context(), i, r.PathValue("instance"))
		respond(w, result, err)
	}))
	mux.HandleFunc("POST /api/deployment-batches", s.auth(mutate(func(r *http.Request, i fleet.Identity, in fleet.BatchInput) (fleet.Batch, error) {
		return s.store.DeployBatch(r.Context(), i, in)
	})))
	mux.HandleFunc("GET /api/deployment-batches/{batch}", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		result, err := s.store.DeploymentBatch(r.Context(), i, r.PathValue("batch"))
		respond(w, result, err)
	}))
	mux.HandleFunc("POST /api/instances/{instance}/drain", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		result, err := s.store.Drain(r.Context(), i, r.PathValue("instance"))
		respond(w, result, err)
	}))
	mux.HandleFunc("GET /api/routes/{model}", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		var num uint64
		if raw := r.URL.Query().Get("revision"); raw != "" {
			var err error
			num, err = strconv.ParseUint(raw, 10, 62)
			if err != nil || num == 0 {
				problem(w, fleet.ErrInvalid)
				return
			}
		}
		result, err := s.store.Route(r.Context(), i, r.PathValue("model"), num)
		respond(w, result, err)
	}))
	mux.HandleFunc("POST /api/routes/{model}", s.auth(mutate(func(r *http.Request, i fleet.Identity, in fleet.Rollout) (fleet.Route, error) {
		return s.store.PublishRoute(r.Context(), i, r.PathValue("model"), in)
	})))
	mux.HandleFunc("GET /api/requests/{request}", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		result, err := s.store.Request(r.Context(), i, r.PathValue("request"))
		respond(w, result, err)
	}))
	mux.HandleFunc("GET /api/requests", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		filter, err := requestFilter(r)
		if err != nil {
			problem(w, err)
			return
		}
		value, err := s.store.Requests(r.Context(), i, filter)
		respond(w, value, err)
	}))
	mux.HandleFunc("GET /api/usage", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		filter, err := requestFilter(r)
		if err != nil || filter.State != "" || filter.Before != "" {
			problem(w, fleet.ErrInvalid)
			return
		}
		value, err := s.store.Usage(r.Context(), i, filter)
		respond(w, value, err)
	}))
	mux.HandleFunc("POST /api/limits", s.auth(mutate(func(r *http.Request, i fleet.Identity, in fleet.Limits) (fleet.Limits, error) {
		return s.store.SetLimits(r.Context(), i, in)
	})))
	mux.HandleFunc("GET /api/metrics", s.auth(read(s.store.Metrics)))
	mux.HandleFunc("GET /api/metrics/export", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		value, err := s.store.Metrics(r.Context(), i)
		if err == nil {
			w.Header().Set("Content-Disposition", `attachment; filename="fleet-metrics.json"`)
		}
		respond(w, value, err)
	}))
	mux.HandleFunc("GET /api/timeline/{object}", s.auth(func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		var before uint64
		if raw := r.URL.Query().Get("before"); raw != "" {
			var err error
			before, err = strconv.ParseUint(raw, 10, 53)
			if err != nil || before == 0 {
				problem(w, fleet.ErrInvalid)
				return
			}
		}
		value, err := s.store.Timeline(r.Context(), i, r.PathValue("object"), before)
		respond(w, value, err)
	}))
	mux.HandleFunc("POST /api/benchmarks", s.auth(mutate(func(r *http.Request, i fleet.Identity, in fleet.Benchmark) (fleet.Benchmark, error) {
		return s.store.RecordBenchmark(r.Context(), i, in)
	})))
	mux.HandleFunc("POST /api/node/heartbeat", s.auth(mutate(func(r *http.Request, i fleet.Identity, in heartbeat) (state, error) {
		return state{"online"}, s.store.Heartbeat(r.Context(), i, in.Epoch, in.Session, in.Hardware)
	})))
	mux.HandleFunc("POST /api/node/actions", s.auth(mutate(func(r *http.Request, i fleet.Identity, in agentInput) (fleet.Instance, error) {
		return s.store.NextNodeAction(r.Context(), i, in.Epoch, in.Session)
	})))
	mux.HandleFunc("POST /api/node/instances/{instance}", s.auth(mutate(func(r *http.Request, i fleet.Identity, in fleet.PhaseReport) (state, error) {
		return state{in.To}, s.store.Report(r.Context(), i, r.PathValue("instance"), in)
	})))
	mux.HandleFunc("GET /api/node/packs/{pack}", s.auth(s.nodePack))
	mux.HandleFunc("GET /api/node/packs/{pack}/files/{file}", s.auth(s.nodeFile))
	s.capacityRoutes(mux)
	s.applicationRoutes(mux)
	mux.HandleFunc("POST /v1/chat/completions", s.authenticate(s.infer, s.store.IdentifyInference))
	return secureHeaders(mux)
}

func requestFilter(r *http.Request) (fleet.RequestFilter, error) {
	q := r.URL.Query()
	filter := fleet.RequestFilter{Model: q.Get("model"), State: q.Get("state"), Before: q.Get("before")}
	for _, bound := range []struct {
		key   string
		value *time.Time
	}{{"from", &filter.From}, {"until", &filter.Until}} {
		if raw := q.Get(bound.key); raw != "" {
			stamp, err := time.Parse(time.RFC3339Nano, raw)
			if err != nil || stamp.Year() < 1000 || stamp.Year() > 9999 {
				return fleet.RequestFilter{}, fleet.ErrInvalid
			}
			*bound.value = stamp
		}
	}
	return filter, nil
}

func asset(name, media string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		data, err := workbench.ReadFile("ui/" + name)
		if err != nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", media)
		_, _ = w.Write(data)
	}
}

func secureHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
		next.ServeHTTP(w, r)
	})
}

type configureNode struct {
	Endpoint string `json:"endpoint"`
	Expected uint64 `json:"expected_epoch"`
}

type epochInput struct {
	Epoch uint64 `json:"epoch"`
}

type agentInput struct {
	Epoch   uint64 `json:"epoch"`
	Session string `json:"session"`
}

type heartbeat struct {
	agentInput
	Hardware fleet.Hardware `json:"hardware"`
}

type state struct {
	State string `json:"state"`
}

func (s *Server) auth(next handler) http.HandlerFunc {
	return s.authenticate(next, s.store.Identify)
}

func (s *Server) authenticate(next handler, identify func(context.Context, string) (fleet.Identity, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "credential-required", "Supply a scoped bearer credential.")
			return
		}
		i, err := identify(r.Context(), token)
		if errors.Is(err, fleet.ErrDenied) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "credential-invalid", "The credential is unknown, revoked or expired.")
			return
		}
		if err != nil {
			problem(w, err)
			return
		}
		next(w, r, i)
	}
}

func read[T any](call func(context.Context, fleet.Identity) (T, error)) handler {
	return func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		value, err := call(r.Context(), i)
		respond(w, value, err)
	}
}

func mutate[T any, R any](call func(*http.Request, fleet.Identity, T) (R, error)) handler {
	return mutateLimit(bodyLimit, call)
}
func mutateLimit[T any, R any](limit int64, call func(*http.Request, fleet.Identity, T) (R, error)) handler {
	return func(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
		var input T
		if err := readLimitedJSON(w, r, &input, limit); err != nil {
			problem(w, err)
			return
		}
		value, err := call(r, i, input)
		respond(w, value, err)
	}
}

func readJSON(w http.ResponseWriter, r *http.Request, to any) error {
	return readLimitedJSON(w, r, to, bodyLimit)
}
func readLimitedJSON(w http.ResponseWriter, r *http.Request, to any, limit int64) error {
	media, _, _ := strings.Cut(r.Header.Get("Content-Type"), ";")
	if !strings.EqualFold(strings.TrimSpace(media), "application/json") {
		return fmt.Errorf("%w: use application/json", fleet.ErrInvalid)
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil || !utf8.Valid(data) {
		return fmt.Errorf("%w: body exceeds limit or is not UTF-8", fleet.ErrInvalid)
	}
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(to); err != nil || !errors.Is(decoder.Decode(new(any)), io.EOF) {
		return fmt.Errorf("%w: JSON does not match the operation contract", fleet.ErrInvalid)
	}
	return nil
}

func respond(w http.ResponseWriter, value any, err error) {
	if err != nil {
		problem(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, kind, message string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"type": kind, "message": message}})
}

func problem(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, fleet.ErrDenied):
		writeError(w, http.StatusForbidden, "permission-denied", err.Error())
	case errors.Is(err, fleet.ErrMissing), errors.Is(err, fs.ErrNotExist):
		writeError(w, http.StatusNotFound, "not-found", "The object is unavailable to this identity.")
	case errors.Is(err, fleet.ErrInvalid), errors.Is(err, fleet.ErrContext):
		writeError(w, http.StatusUnprocessableEntity, "invalid-input", err.Error())
	case errors.Is(err, fleet.ErrConflict):
		writeError(w, http.StatusConflict, "state-changed", err.Error())
	case errors.Is(err, fleet.ErrCapacity), errors.Is(err, fleet.ErrAdmissionDeadline):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "capacity", err.Error())
	case errors.Is(err, fleet.ErrUnavailable):
		writeError(w, http.StatusServiceUnavailable, "unavailable", err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "operation-failed", "The operation could not be completed.")
	}
}

func (s *Server) nodePack(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
	epoch, _ := strconv.ParseUint(r.Header.Get("X-Fleet-Epoch"), 10, 62)
	value, err := s.store.NodePack(r.Context(), i, epoch, r.Header.Get("X-Fleet-Session"), r.PathValue("pack"))
	respond(w, value, err)
}

func (s *Server) nodeFile(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
	epoch, _ := strconv.ParseUint(r.Header.Get("X-Fleet-Epoch"), 10, 62)
	pack, err := s.store.NodePack(r.Context(), i, epoch, r.Header.Get("X-Fleet-Session"), r.PathValue("pack"))
	if err != nil {
		problem(w, err)
		return
	}
	file, artifact, err := s.registry.File(pack.Digest, r.PathValue("file"))
	if err != nil {
		problem(w, err)
		return
	}
	defer file.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("ETag", `"`+artifact.SHA256+`"`)
	http.ServeContent(w, r, artifact.Name, time.Time{}, file)
}
