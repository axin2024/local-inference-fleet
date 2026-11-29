// Package agent verifies model artifacts, runs the engine, and accepts scoped assignments.
package agent

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/engine"
	"github.com/axin2024/local-inference-fleet/internal/fleet"
	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type Config struct {
	Tenant      string
	ID          string
	Epoch       uint64
	Authority   string
	Token       string
	DispatchKey []byte
	CachePath   string
	Binary      string
	Threads     int
	Hardware    fleet.Hardware
	DiskLimit   int64
	DiskReserve int64
}

type Agent struct {
	config   Config
	cache    *warehouse.Store
	pool     *engine.Pool
	logger   *slog.Logger
	client   *http.Client
	session  string
	lastBeat atomic.Int64
	staging  atomic.Pointer[string]
	permitMu sync.Mutex
	used     map[string]time.Time
}

func New(ctx context.Context, config Config, logger *slog.Logger) (*Agent, error) {
	origin, err := fleet.ValidateEndpoint(config.Authority)
	if err != nil || !warehouse.ValidDigest(config.Token) || !warehouse.ValidID(config.Tenant) || !warehouse.ValidID(config.ID) ||
		config.Epoch == 0 || len(config.DispatchKey) != 32 || config.DiskLimit < 0 || config.DiskReserve < 0 || config.CachePath == "" {
		return nil, errors.New("configure scoped node credentials, authority and cache")
	}
	config.Authority = origin.String()
	config.CachePath, err = filepath.Abs(config.CachePath)
	if err != nil {
		return nil, err
	}
	pool, err := engine.NewPool(ctx, config.Binary, config.Threads)
	if err != nil {
		return nil, err
	}
	store, err := warehouse.OpenStore(config.CachePath)
	if err != nil {
		return nil, err
	}
	random := make([]byte, 16)
	rand.Read(random)
	if logger == nil {
		logger = slog.Default()
	}
	return &Agent{config: config, cache: store, pool: pool, logger: logger, client: engine.HTTPClient(),
		session: hex.EncodeToString(random), used: make(map[string]time.Time)}, nil
}

func (a *Agent) Close() error { return a.cache.Close() }

type session struct {
	Epoch uint64 `json:"epoch"`
	ID    string `json:"session"`
}

func (a *Agent) Run(ctx context.Context) error {
	var identity fleet.Identity
	if err := a.call(ctx, "GET", "/api/identity", nil, &identity); err != nil {
		return err
	}
	if identity.Tenant != a.config.Tenant || identity.Actor != a.config.ID || identity.Role != "node" {
		return errors.New("the node credential does not match tenant and node")
	}
	if err := a.beat(ctx); err != nil {
		return err
	}
	beats, stopBeats := context.WithCancel(ctx)
	defer stopBeats()
	go a.heartbeatLoop(beats)
	queue := time.NewTicker(700 * time.Millisecond)
	defer queue.Stop()
	for {
		a.processExited(ctx)
		var work fleet.Instance
		if err := a.call(ctx, "POST", "/api/node/actions", session{a.config.Epoch, a.session}, &work); err == nil && work.ID != "" {
			a.execute(ctx, work)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-queue.C:
		}
	}
}

func (a *Agent) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = a.beat(ctx)
		}
	}
}

func (a *Agent) space() (free, budget int64, err error) {
	free, err = diskFree(a.config.CachePath)
	if err != nil {
		return 0, 0, err
	}
	budget = max(0, free-a.config.DiskReserve)
	if a.config.DiskLimit > 0 {
		budget = min(budget, a.config.DiskLimit)
	}
	return free, budget, nil
}

func (a *Agent) beat(ctx context.Context) error {
	hardware := a.config.Hardware
	free, budget, err := a.space()
	if err != nil {
		return err
	}
	hardware.Disk, hardware.DiskBudget = free, &budget
	protected := a.protectedPacks(a.staging.Load())
	digests := slices.AppendSeq(make([]string, 0, len(protected)), maps.Keys(protected))
	slices.Sort(digests)
	hardware.ProtectedPacks = &digests
	input := struct {
		session
		Hardware fleet.Hardware `json:"hardware"`
	}{session{a.config.Epoch, a.session}, hardware}
	if err := a.call(ctx, "POST", "/api/node/heartbeat", input, nil); err != nil {
		return err
	}
	a.lastBeat.Store(time.Now().UnixNano())
	return nil
}

func (a *Agent) processExited(ctx context.Context) {
	for _, id := range a.pool.Exited() {
		if err := a.report(ctx, id, fleet.PhaseReport{From: "ready", To: "draining", Failure: "engine-exited"}); err == nil {
			a.logger.Warn("engine stopped", "instance", id)
		}
	}
}

func (a *Agent) execute(parent context.Context, work fleet.Instance) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Minute)
	defer cancel()
	if work.State == "evicting" {
		if a.pool.Unload(work.ID) {
			_ = a.report(ctx, work.ID, fleet.PhaseReport{From: "evicting", To: "evicted"})
		}
		return
	}
	if work.Engine != "" && work.Engine != a.config.Hardware.Engine {
		if a.pool.Unload(work.ID) {
			a.fail(parent, work, fleet.PhaseReport{Failure: "engine-requirement-mismatch"})
		}
		return
	}
	var pack fleet.Pack
	if err := a.call(ctx, "GET", "/api/node/packs/"+work.Pack, nil, &pack); err != nil {
		a.fail(parent, work, fleet.PhaseReport{Failure: "manifest-unavailable"})
		return
	}
	digest, _, err := pack.Manifest.Digest()
	if err != nil || digest != work.Pack || pack.Digest != work.Pack {
		a.fail(parent, work, fleet.PhaseReport{Failure: "manifest-digest-mismatch"})
		return
	}
	if work.State == "fetching" {
		// A lease recovery can return a previously prepared, idle instance to this phase.
		// Discard its old process so readiness is proved against the reverified files.
		if !a.pool.Unload(work.ID) {
			return
		}
		progress, err := a.stage(ctx, pack.Manifest, work.Pack)
		if err != nil {
			report := fleet.PhaseReport{Reused: progress.Reused, Fetched: progress.Fetched, Failure: "artifact-transfer-failed"}
			var short *warehouse.DiskShortfall
			if errors.As(err, &short) {
				report.Failure, report.DiskShortfall = "disk-shortfall", &short.Missing
			}
			a.fail(parent, work, report)
			return
		}
		if err := a.report(ctx, work.ID, fleet.PhaseReport{From: "fetching", To: "loading", Reused: progress.Reused, Fetched: progress.Fetched}); err != nil {
			return
		}
		work.State = "loading"
	}
	millis, started := a.pool.Prepared(work.ID)
	if !started {
		entry, err := a.cache.Entry(ctx, pack.Manifest)
		if err != nil {
			a.fail(parent, work, fleet.PhaseReport{Failure: "artifact-verification-failed"})
			return
		}
		millis, err = a.pool.Load(ctx, work.ID, entry, work.Execution, pack.Manifest)
		if err != nil {
			a.logger.Warn("engine startup probe failed", "instance", work.ID, "error", err)
			a.fail(parent, work, fleet.PhaseReport{Failure: "engine-probe-failed"})
			return
		}
	}
	// Keep a successfully started instance until the authority confirms its state or requests a drain.
	for retry := 0; retry < 3; retry++ {
		err := a.report(ctx, work.ID, fleet.PhaseReport{From: "loading", To: "ready", ProbeMS: &millis, Engine: a.config.Hardware.Engine})
		if err == nil || ctx.Err() != nil {
			break
		}
	}
}

func (a *Agent) protectedPacks(staging *string) map[string]bool {
	protected := a.pool.LoadedPacks()
	if staging != nil {
		protected[*staging] = true
	}
	return protected
}

func (a *Agent) stage(ctx context.Context, manifest warehouse.Manifest, digest string) (warehouse.Progress, error) {
	a.staging.Store(&digest)
	defer a.staging.Store(nil)
	protected := a.protectedPacks(&digest)
	for {
		_, free, err := a.space()
		if err != nil {
			return warehouse.Progress{}, err
		}
		progress, err := a.cache.Stage(ctx, manifest, free, a.fetch(digest))
		var short *warehouse.DiskShortfall
		if !errors.As(err, &short) || (a.config.DiskLimit > 0 && free == a.config.DiskLimit) {
			return progress, err
		}
		removed, reclaimErr := a.cache.Reclaim(protected)
		if reclaimErr != nil {
			return progress, reclaimErr
		}
		if removed == "" {
			return progress, err
		}
		a.logger.Info("reclaimed inactive model cache", "digest", removed)
	}
}

func (a *Agent) fail(ctx context.Context, work fleet.Instance, report fleet.PhaseReport) {
	a.logger.Warn("deployment failed", "instance", work.ID, "reason", report.Failure)
	report.From, report.To = work.State, "failed"
	_ = a.report(ctx, work.ID, report)
}

func (a *Agent) report(ctx context.Context, id string, input fleet.PhaseReport) error {
	input.Epoch, input.Session = a.config.Epoch, a.session
	return a.call(ctx, "POST", "/api/node/instances/"+id, input, nil)
}

func (a *Agent) fetch(pack string) warehouse.Fetch {
	return func(ctx context.Context, file warehouse.Artifact, offset int64, into []byte) error {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		end := offset + int64(len(into)) - 1
		req, err := a.request(ctx, "GET", "/api/node/packs/"+pack+"/files/"+file.Name, nil)
		if err != nil {
			return err
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, end))
		res, err := a.client.Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusPartialContent || res.ContentLength != int64(len(into)) ||
			res.Header.Get("Content-Range") != fmt.Sprintf("bytes %d-%d/%d", offset, end, file.Bytes) || res.Header.Get("ETag") != `"`+file.SHA256+`"` {
			return errors.New("registry did not return the requested artifact range")
		}
		_, err = io.ReadFull(res.Body, into)
		return err
	}
}

func (a *Agent) call(ctx context.Context, method, path string, payload, output any) error {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	req, err := a.request(ctx, method, path, payload)
	if err != nil {
		return err
	}
	res, err := a.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("authority returned HTTP %d", res.StatusCode)
	}
	maximum := int64(warehouse.MaxManifestSize + 8192)
	data, err := io.ReadAll(io.LimitReader(res.Body, maximum+1))
	if err != nil || int64(len(data)) > maximum {
		return errors.New("invalid authority response size")
	}
	if output != nil {
		return json.Unmarshal(data, output)
	}
	return nil
}

func (a *Agent) request(ctx context.Context, method, path string, payload any) (*http.Request, error) {
	var data []byte
	if payload != nil {
		var err error
		if data, err = json.Marshal(payload); err != nil {
			return nil, err
		}
	}
	request, err := http.NewRequestWithContext(ctx, method, a.config.Authority+path, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+a.config.Token)
	request.Header.Set("X-Fleet-Epoch", strconv.FormatUint(a.config.Epoch, 10))
	request.Header.Set("X-Fleet-Session", a.session)
	request.Header.Set("Content-Type", "application/json")
	return request, nil
}

func (a *Agent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /dispatch", a.dispatch)
	return mux
}

func (a *Agent) dispatch(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	if now.Sub(time.Unix(0, a.lastBeat.Load())) >= fleet.HeartbeatTTL {
		http.Error(w, "node lease is offline", http.StatusServiceUnavailable)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 256<<10))
	if err != nil {
		http.Error(w, "invalid dispatch body", http.StatusBadRequest)
		return
	}
	permit, err := engine.VerifyPermit(a.config.DispatchKey, r.Header.Get("X-Fleet-Permit"),
		a.config.Tenant, a.config.ID, a.config.Epoch, now, body)
	if err != nil {
		http.Error(w, "dispatch not permitted", http.StatusForbidden)
		return
	}
	if !a.consumePermit(permit, now) {
		http.Error(w, "dispatch identity already used", http.StatusConflict)
		return
	}
	ctx, cancel := context.WithDeadline(r.Context(), permit.Deadline)
	defer cancel()
	call, err := a.pool.Invoke(ctx, permit.Instance, body)
	if err != nil {
		http.Error(w, "bound engine unavailable", http.StatusBadGateway)
		return
	}
	defer call.Close()
	response := call.Response
	w.Header().Set("Content-Type", response.Header.Get("Content-Type"))
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(response.StatusCode)
	controller := http.NewResponseController(w)
	var buffer [16 << 10]byte
	for {
		n, err := response.Body.Read(buffer[:])
		if n > 0 {
			if _, err := w.Write(buffer[:n]); err != nil || controller.Flush() != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (a *Agent) consumePermit(p engine.Permit, now time.Time) bool {
	a.permitMu.Lock()
	defer a.permitMu.Unlock()
	for id, until := range a.used {
		if !now.Before(until) {
			delete(a.used, id)
		}
	}
	if _, found := a.used[p.Request]; found || len(a.used) >= 8192 {
		return false
	}
	a.used[p.Request] = p.Deadline
	return true
}
