package api

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/axin2024/local-inference-fleet/internal/engine"
	"github.com/axin2024/local-inference-fleet/internal/fleet"
	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type Chat struct {
	Model          string          `json:"model"`
	Messages       []Message       `json:"messages"`
	MaxTokens      int             `json:"max_tokens,omitempty"`
	Stream         bool            `json:"stream"`
	Temperature    float64         `json:"temperature"`
	ResponseFormat *ResponseFormat `json:"response_format,omitempty"`
	StreamOptions  *StreamOptions  `json:"stream_options,omitempty"`
}

type ResponseFormat struct {
	Type string `json:"type"`
}

type StreamOptions struct {
	Usage bool `json:"include_usage"`
}

func chatEstimate(c Chat) (int, error) {
	if !warehouse.ValidID(c.Model) || c.MaxTokens < 1 || c.MaxTokens > 8192 || len(c.Messages) == 0 || len(c.Messages) > 64 ||
		c.Temperature < 0 || c.Temperature > 2 || (!c.Stream && c.StreamOptions != nil) ||
		(c.ResponseFormat != nil && c.ResponseFormat.Type != "text" && c.ResponseFormat.Type != "json_object") {
		return 0, fleet.ErrInvalid
	}
	tokens := 32
	for _, m := range c.Messages {
		if (m.Role != "system" && m.Role != "user" && m.Role != "assistant") || !utf8.ValidString(m.Content) || m.Content == "" || len(m.Content) > 128<<10 {
			return 0, fleet.ErrInvalid
		}
		// Byte count bounds the prompt data before the engine tokenizes it. Reserve extra for the template.
		tokens += len(m.Content) + 16
	}
	return tokens, nil
}

func (s *Server) infer(w http.ResponseWriter, r *http.Request, i fleet.Identity) {
	var chat Chat
	if err := readJSON(w, r, &chat); err != nil {
		problem(w, err)
		return
	}
	if chat.MaxTokens == 0 {
		chat.MaxTokens = 128
	}
	estimate, err := chatEstimate(chat)
	if err != nil {
		problem(w, err)
		return
	}
	version := r.Header.Get("X-Fleet-Version")
	limit := 30000
	if millis := r.Header.Get("X-Fleet-Timeout-Ms"); millis != "" {
		limit, err = strconv.Atoi(millis)
		if err != nil || limit < 2000 || limit > 180000 {
			problem(w, fleet.ErrInvalid)
			return
		}
	}
	key := r.Header.Get("X-Request-ID")
	if key == "" {
		random := make([]byte, 16)
		rand.Read(random)
		key = hex.EncodeToString(random)
	}
	if chat.Stream {
		chat.StreamOptions = &StreamOptions{Usage: true}
	}
	body, err := json.Marshal(chat)
	if err != nil {
		problem(w, fleet.ErrInvalid)
		return
	}
	digest := warehouse.Digest(fmt.Appendf(append(bytes.Clone(body), 0), "%s\x00%d", version, limit))
	entry, err := s.store.Enqueue(r.Context(), i, fleet.Submission{Deduplication: key, Digest: digest, Model: chat.Model,
		Version: version, Context: estimate, MaxTokens: chat.MaxTokens, Streaming: chat.Stream, Timeout: time.Duration(limit) * time.Millisecond})
	if err != nil {
		problem(w, err)
		return
	}
	w.Header().Set("X-Request-ID", key)
	w.Header().Set("X-Fleet-Request", entry.ID)
	if entry.Replayed {
		// Outputs are deliberately not stored. Reuse the existing request record without redispatch.
		writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]string{"type": "already-recorded",
			"message": "This request identity already has an inference record."}, "request": entry})
		return
	}
	ctx, cancel := context.WithDeadline(r.Context(), entry.Deadline)
	defer cancel()
	done := fleet.Completion{State: "failed", Failure: "proxy-aborted"}
	defer func() {
		finishCtx, finish := context.WithTimeout(context.Background(), 5*time.Second)
		defer finish()
		_, _ = s.store.Finish(finishCtx, i.Tenant, entry.ID, done)
	}()
	assignment, err := s.awaitSlot(ctx, i, entry.ID)
	if err != nil {
		done.Failure = "no-ready-instance"
		if errors.Is(ctx.Err(), context.Canceled) {
			done.State, done.Failure = "cancelled", "client-disconnected"
			return
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			done.Failure = "admission-timeout"
			writeError(w, http.StatusGatewayTimeout, done.Failure, "The request deadline elapsed in the admission queue.")
			return
		}
		problem(w, err)
		return
	}
	start := time.Now()
	permit := engine.Permit{Tenant: i.Tenant, Node: assignment.Node, Epoch: *assignment.Epoch,
		Instance: assignment.Instance, Request: entry.ID, Payload: warehouse.Digest(body), Deadline: entry.Deadline}
	auth, err := permit.Sign(engine.NodeKey(s.key, i.Tenant, assignment.Node))
	if err != nil {
		problem(w, err)
		return
	}
	origin, err := fleet.ValidateEndpoint(assignment.Endpoint)
	if err != nil {
		problem(w, err)
		return
	}
	upstream, err := http.NewRequestWithContext(ctx, "POST", origin.String()+"/dispatch", bytes.NewReader(body))
	if err != nil {
		problem(w, err)
		return
	}
	upstream.Header.Set("Content-Type", "application/json")
	upstream.Header.Set("X-Fleet-Permit", auth)
	response, err := s.client.Do(upstream)
	if err != nil {
		done = interrupted(ctx, done, "engine-unreachable")
		writeEngineFailure(w, done.Failure, "The bound engine did not receive the request successfully.")
		return
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		done.Failure = "engine-http-" + strconv.Itoa(response.StatusCode)
		writeError(w, http.StatusBadGateway, done.Failure, "The bound engine did not accept the request.")
		return
	}
	w.Header().Set("X-Fleet-Node", assignment.Node)
	w.Header().Set("X-Fleet-Model-Version", assignment.ActualVersion)
	w.Header().Set("X-Fleet-Pack", assignment.Pack)
	w.Header().Set("X-Fleet-Route-Revision", strconv.FormatUint(*assignment.Route, 10))
	w.Header().Set("X-Fleet-Queue-Ms", strconv.FormatInt(*assignment.QueueMS, 10))
	if assignment.Attempt.Engine != nil {
		w.Header().Set("X-Fleet-Engine", *assignment.Attempt.Engine)
	}
	if chat.Stream {
		done = relayStream(ctx, w, response, entry.ID, start, func(ms int64) {
			_ = s.store.MarkFirstToken(ctx, i.Tenant, entry.ID, ms)
		})
		return
	}
	done = relayJSON(ctx, w, response)
}

func (s *Server) awaitSlot(ctx context.Context, i fleet.Identity, id string) (fleet.Assignment, error) {
	ticker := time.NewTicker(120 * time.Millisecond)
	defer ticker.Stop()
	for {
		assignment, err := s.store.Bind(ctx, i, id)
		if !errors.Is(err, fleet.ErrCapacity) {
			return assignment, err
		}
		select {
		case <-ctx.Done():
			return fleet.Assignment{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

type content struct {
	Text      string `json:"content"`
	Reasoning string `json:"reasoning_content"`
}

type chunk struct {
	Choices []struct {
		Delta   content `json:"delta"`
		Message content `json:"message"`
	} `json:"choices"`
	Usage *struct {
		Input  int64 `json:"prompt_tokens"`
		Output int64 `json:"completion_tokens"`
	} `json:"usage"`
}

func relayJSON(ctx context.Context, w http.ResponseWriter, response *http.Response) fleet.Completion {
	var output chunk
	data, err := io.ReadAll(io.LimitReader(response.Body, (1<<20)+1))
	if err != nil || len(data) > 1<<20 || json.Unmarshal(data, &output) != nil || len(output.Choices) != 1 {
		done := interrupted(ctx, fleet.Completion{}, "invalid-engine-output")
		writeEngineFailure(w, done.Failure, "The bound engine returned an invalid or incomplete completion.")
		return done
	}
	choice := output.Choices[0].Message
	count := int64(len(choice.Text) + len(choice.Reasoning))
	done := fleet.Completion{State: "completed", OutputBytes: &count}
	output.updateUsage(&done)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(data); err != nil {
		done.State, done.Failure = "cancelled", "client-disconnected"
	}
	return done
}

func writeEngineFailure(w http.ResponseWriter, kind, message string) {
	switch kind {
	case "client-disconnected":
		return
	case "engine-timeout":
		writeError(w, http.StatusGatewayTimeout, kind, "The request deadline elapsed on the bound engine.")
	default:
		writeError(w, http.StatusBadGateway, kind, message)
	}
}

func relayStream(ctx context.Context, w http.ResponseWriter, res *http.Response, id string, started time.Time, firstToken func(int64)) fleet.Completion {
	done := fleet.Completion{State: "failed", Failure: "engine-stream-interrupted"}
	if media, _, _ := strings.Cut(res.Header.Get("Content-Type"), ";"); media != "text/event-stream" {
		writeError(w, http.StatusBadGateway, "invalid-engine-output", "The bound engine did not return an event stream.")
		done.Failure = "invalid-engine-output"
		return done
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no")
	flush := http.NewResponseController(w)
	w.WriteHeader(http.StatusOK)
	_ = flush.Flush()
	scanner := bufio.NewScanner(res.Body)
	scanner.Buffer(make([]byte, 4096), 256<<10)
	count := int64(0)
	done.OutputBytes = &count
	for scanner.Scan() {
		data, ok := strings.CutPrefix(scanner.Text(), "data:")
		if !ok {
			continue
		}
		data = strings.TrimSpace(data)
		terminal := data == "[DONE]"
		if !terminal {
			var event chunk
			if json.Unmarshal([]byte(data), &event) != nil || len(event.Choices) > 1 {
				done.Failure = "malformed-stream-frame"
				break
			}
			event.updateUsage(&done)
			if len(event.Choices) == 1 {
				delta := event.Choices[0].Delta
				count += int64(len(delta.Text) + len(delta.Reasoning))
				if count > 0 && done.FirstMS == nil {
					millis := time.Since(started).Milliseconds()
					done.FirstMS = &millis
					firstToken(millis)
				}
			}
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil || flush.Flush() != nil {
			return interrupted(ctx, done, "client-disconnected")
		}
		if terminal {
			done.State, done.Failure = "completed", ""
			return done
		}
	}
	done = interrupted(ctx, done, done.Failure)
	if ctx.Err() == nil {
		_, _ = fmt.Fprintf(w, "event: fleet_error\ndata: {\"type\":%q,\"request\":%q}\n\n", done.Failure, id)
		_ = flush.Flush()
	}
	return done
}

func (c chunk) updateUsage(done *fleet.Completion) {
	if c.Usage != nil && c.Usage.Input >= 0 && c.Usage.Output >= 0 && c.Usage.Input <= 1<<20 && c.Usage.Output <= 1<<20 {
		done.Prompt, done.Generated = &c.Usage.Input, &c.Usage.Output
	}
}

func interrupted(ctx context.Context, done fleet.Completion, fallback string) fleet.Completion {
	done.State, done.Failure = "failed", fallback
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		done.Failure = "engine-timeout"
	case errors.Is(ctx.Err(), context.Canceled), fallback == "client-disconnected":
		done.State, done.Failure = "cancelled", "client-disconnected"
	}
	if done.FirstMS != nil {
		done.State = "partial"
	}
	return done
}
