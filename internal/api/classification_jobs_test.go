package api

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/axin2024/local-inference-fleet/internal/fleet"
)

func testClassificationSubmission(t *testing.T, server *httptest.Server, token string, pool fleet.CapacityPool, dsn string) {
	t.Helper()
	ctx := t.Context()
	var lines strings.Builder
	for n := 1; n <= 100; n++ {
		if n == 17 || n == 93 {
			fmt.Fprintf(&lines, "{\"key\":\"item-%d\"}\n", n)
		} else {
			fmt.Fprintf(&lines, "{\"key\":\"item-%d\",\"input\":\"classify sample %d\"}\n", n, n)
		}
	}
	input := map[string]any{"pool": pool.Name, "pack": pool.Pack, "labels": []string{"yes", "no"}, "max_output_tokens": 16, "jsonl": lines.String()}
	call := func(path string, status int) fleet.ClassificationJob {
		t.Helper()
		raw, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		request, err := http.NewRequestWithContext(ctx, "POST", server.URL+path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-Request-ID", "upload-classifications")
		resp, err := server.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != status {
			var detail any
			_ = json.NewDecoder(resp.Body).Decode(&detail)
			t.Fatalf("%s status %d expected %d: %+v", path, resp.StatusCode, status, detail)
		}
		var job fleet.ClassificationJob
		if status == 200 {
			if err = json.NewDecoder(resp.Body).Decode(&job); err != nil {
				t.Fatal(err)
			}
		}
		return job
	}
	plan := call("/v1/batch-jobs/preview", 200)
	if plan.Accepted != 98 || len(plan.Errors) != 2 || plan.Errors[0].Line != 17 || plan.Errors[1].Line != 93 || plan.MaxFee == 0 || plan.MaxTokens == 0 {
		t.Fatalf("preview %+v", plan)
	}
	call("/v1/batch-jobs", 422)
	input["submit_valid_rows"] = true
	job := call("/v1/batch-jobs", 200)
	replay := call("/v1/batch-jobs", 200)
	if job.ID == "" || replay.ID != job.ID || job.State != "queued" || replay.MaxFee != plan.MaxFee {
		t.Fatalf("submitted %+v replay %+v", job, replay)
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var count, excluded int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*),SUM(line_number IN(17,93)) FROM classification_rows WHERE tenant='managed-fixture' AND job=?", job.ID).Scan(&count, &excluded)
	if err != nil || count != 98 || excluded != 0 {
		t.Fatalf("stored rows %d bad rows %d error %v", count, excluded, err)
	}
	t.Logf("job %s: 100 input lines, 98 committed, lines 17 and 93 rejected; replay returned original id", job.ID)
}
