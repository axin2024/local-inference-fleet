package api

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/fleet"
)

func TestInterruptedStreamRetainsBoundOutput(t *testing.T) {
	w := httptest.NewRecorder()
	res := &http.Response{
		Header: http.Header{"Content-Type": {"text/event-stream; charset=utf-8"}},
		Body:   io.NopCloser(strings.NewReader(`data: {"choices":[{"delta":{"content":"partial"}}]}` + "\n\n")),
	}
	firstTokens := 0
	result := relayStream(context.Background(), w, res, "request-123", time.Now(), func(fleet.Completion) { firstTokens++ })
	if result.State != "partial" || result.Failure != "engine-stream-interrupted" || result.FirstMS == nil ||
		result.OutputBytes == nil || *result.OutputBytes != 7 || firstTokens != 1 {
		t.Fatalf("incomplete stream receipt: %+v, first token calls %d", result, firstTokens)
	}
	wire := w.Body.String()
	if !strings.Contains(wire, `"content":"partial"`) || !strings.Contains(wire, "event: fleet_error\n") ||
		!strings.Contains(wire, `"request":"request-123"`) || strings.Contains(wire, "[DONE]") {
		t.Fatalf("incorrect interrupted wire output: %s", wire)
	}
}

func TestNonstreamTimeoutReportsBoundEngineDeadline(t *testing.T) {
	ctx, stop := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer stop()
	w := httptest.NewRecorder()
	res := &http.Response{Body: io.NopCloser(strings.NewReader("{"))}
	result := relayJSON(ctx, w, res)
	if w.Code != http.StatusGatewayTimeout || result.State != "failed" || result.Failure != "engine-timeout" ||
		!strings.Contains(w.Body.String(), `"type":"engine-timeout"`) {
		t.Fatalf("wrong timeout outcome: %+v, HTTP %d %s", result, w.Code, w.Body.String())
	}
}
