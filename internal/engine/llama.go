// Package engine manages private llama-server processes and their chat transport.
package engine

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type Pool struct {
	service context.Context
	binary  string
	threads int
	client  *http.Client
	mu      sync.RWMutex
	active  map[string]*process
}

type process struct {
	url      string
	key      string
	exited   chan struct{}
	cancel   context.CancelFunc
	model    string
	pack     string
	maxSlots int
	inUse    int
	probeMS  int
}

func NewPool(ctx context.Context, binary string, threads int) (*Pool, error) {
	path, err := exec.LookPath(binary)
	if err != nil || threads < 1 || threads > 32 {
		return nil, errors.New("configure the llama-server executable and between 1 and 32 CPU threads")
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	return &Pool{service: ctx, binary: path, threads: threads, active: make(map[string]*process), client: HTTPClient()}, nil
}

func HTTPClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{Proxy: nil,
			DialContext:       (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 20 * time.Second}).DialContext,
			ForceAttemptHTTP2: true, MaxIdleConns: 80, MaxIdleConnsPerHost: 16, IdleConnTimeout: 45 * time.Second,
			TLSHandshakeTimeout: 5 * time.Second, MaxResponseHeaderBytes: 128 << 10, DisableCompression: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func (p *Pool) Load(ctx context.Context, instance, file, execution string, manifest warehouse.Manifest) (int, error) {
	if !filepath.IsAbs(file) {
		return 0, errors.New("verified GGUF path must be absolute")
	}
	info, err := os.Stat(file)
	if err != nil || !info.Mode().IsRegular() {
		return 0, errors.New("verified GGUF is not available")
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	ctxSize := manifest.MaxContext * manifest.Resources.Slots
	if ctxSize > 1<<20 {
		return 0, errors.New("requested context and parallel slots exceed the engine limit")
	}
	args := []string{"--host", "127.0.0.1", "--port", strconv.Itoa(port), "--model", file, "--alias", manifest.Model,
		"--ctx-size", strconv.Itoa(ctxSize), "--parallel", strconv.Itoa(manifest.Resources.Slots),
		"--threads", strconv.Itoa(p.threads), "--threads-batch", strconv.Itoa(p.threads), "--no-webui", "--log-disable"}
	keyBytes := make([]byte, 32)
	rand.Read(keyBytes)
	key := hex.EncodeToString(keyBytes)
	args = append(args, "--api-key", key)
	digest, _, err := manifest.Digest()
	if err != nil {
		return 0, err
	}
	switch execution {
	case "cpu":
		args = append(args, "--n-gpu-layers", "0")
	case "cuda":
		args = append(args, "--n-gpu-layers", "999")
	default:
		return 0, errors.New("unknown engine execution device")
	}
	lifecycle, cancel := context.WithCancel(p.service)
	cmd := exec.CommandContext(lifecycle, p.binary, args...)
	cmd.Dir = filepath.Dir(p.binary)
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	hideProcess(cmd)
	instanceProcess := &process{url: "http://127.0.0.1:" + strconv.Itoa(port), key: key, exited: make(chan struct{}),
		cancel: cancel, model: manifest.Model, pack: digest, maxSlots: manifest.Resources.Slots}
	if err := cmd.Start(); err != nil {
		cancel()
		return 0, err
	}
	go func() {
		_ = cmd.Wait()
		close(instanceProcess.exited)
	}()
	if err := p.waitForServer(ctx, instanceProcess); err != nil {
		cancel()
		return 0, err
	}
	millis, err := p.probe(ctx, instanceProcess, manifest.Health)
	if err != nil {
		cancel()
		return millis, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, exists := p.active[instance]; exists {
		cancel()
		return 0, errors.New("engine instance already loaded")
	}
	p.active[instance] = instanceProcess
	instanceProcess.probeMS = millis
	return millis, nil
}

func (p *Pool) Prepared(instance string) (int, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	child, exists := p.active[instance]
	if !exists {
		return 0, false
	}
	select {
	case <-child.exited:
		return 0, false
	default:
		return child.probeMS, true
	}
}

func (p *Pool) LoadedPacks() map[string]bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	protected := make(map[string]bool, len(p.active))
	for _, child := range p.active {
		protected[child.pack] = true
	}
	return protected
}

func (p *Pool) waitForServer(ctx context.Context, child *process) error {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		if p.healthy(ctx, child) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-child.exited:
			return errors.New("llama-server exited before readiness")
		case <-ticker.C:
		}
	}
}

func (p *Pool) healthy(ctx context.Context, child *process) bool {
	ctx, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	req, err := http.NewRequestWithContext(ctx, "GET", child.url+"/health", nil)
	if err != nil {
		return false
	}
	res, err := p.client.Do(req)
	if err != nil {
		return false
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	return res.StatusCode == http.StatusOK
}

func (p *Pool) probe(ctx context.Context, child *process, spec warehouse.Probe) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Duration(spec.TimeoutMS)*time.Millisecond)
	defer cancel()
	data, err := json.Marshal(map[string]any{"model": child.model, "temperature": 0, "max_tokens": 48,
		"messages": []map[string]string{{"role": "user", "content": spec.Prompt}}})
	if err != nil {
		return 0, err
	}
	start := time.Now()
	res, err := p.chat(ctx, child, data)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("readiness probe returned HTTP %d", res.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, 32769))
	if err != nil || len(body) > 32768 {
		return 0, errors.New("invalid readiness probe response size")
	}
	ms := int(time.Since(start).Milliseconds())
	var output struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(body, &output); err != nil || len(output.Choices) != 1 ||
		!strings.Contains(strings.ToLower(output.Choices[0].Message.Content), strings.ToLower(spec.Contains)) || ms > spec.TimeoutMS {
		return ms, errors.New("readiness probe did not meet its expected output and latency")
	}
	return ms, nil
}

func (p *Pool) Unload(instance string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	child, exists := p.active[instance]
	if !exists {
		return true
	}
	if child.inUse > 0 {
		return false
	}
	child.cancel()
	<-child.exited
	delete(p.active, instance)
	return true
}

func (p *Pool) Exited() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var ids []string
	for id, child := range p.active {
		select {
		case <-child.exited:
			ids = append(ids, id)
		default:
		}
	}
	return ids
}

type Invocation struct {
	Response *http.Response
	release  func()
}

func (i Invocation) Close() error {
	defer i.release()
	return i.Response.Body.Close()
}

func (p *Pool) Invoke(ctx context.Context, instance string, body []byte) (Invocation, error) {
	p.mu.Lock()
	child, exists := p.active[instance]
	if !exists || child.inUse >= child.maxSlots {
		p.mu.Unlock()
		return Invocation{}, errors.New("engine is unavailable or no slot remains")
	}
	child.inUse++
	p.mu.Unlock()
	release := sync.OnceFunc(func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		child.inUse--
	})
	res, err := p.chat(ctx, child, body)
	if err != nil {
		release()
		return Invocation{}, err
	}
	return Invocation{Response: res, release: release}, nil
}

func (p *Pool) chat(ctx context.Context, child *process, payload []byte) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, "POST", child.url+"/v1/chat/completions", bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+child.key)
	return p.client.Do(req)
}
