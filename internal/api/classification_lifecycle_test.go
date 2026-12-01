package api

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/fleet"
)

type classificationFixture struct {
	mu            sync.Mutex
	calls         map[int]int
	entered       chan int
	release       chan struct{}
	interrupted   chan struct{}
	onlineEntered chan struct{}
	onlineRelease chan struct{}
}

func newClassificationFixture() *classificationFixture {
	return &classificationFixture{calls: map[int]int{}, entered: make(chan int, 2), release: make(chan struct{}), interrupted: make(chan struct{}), onlineEntered: make(chan struct{}), onlineRelease: make(chan struct{})}
}
func (f *classificationFixture) serve(w http.ResponseWriter, r *http.Request, chat Chat) {
	if len(chat.Messages) == 1 {
		if chat.Messages[0].Content == "online-pressure" {
			close(f.onlineEntered)
			select {
			case <-f.onlineRelease:
			case <-r.Context().Done():
				return
			}
		}
		fmt.Fprint(w, `{"choices":[{"message":{"content":"online"}}],"usage":{"prompt_tokens":22,"completion_tokens":8}}`)
		return
	}
	var n int
	if len(chat.Messages) != 2 || chat.Messages[0].Role != "system" || chat.ResponseFormat == nil || chat.ResponseFormat.Type != "json_object" {
		http.Error(w, "protocol", 400)
		return
	}
	if _, err := fmt.Sscanf(chat.Messages[1].Content, "sample %d", &n); err != nil {
		http.Error(w, "input", 400)
		return
	}
	f.mu.Lock()
	f.calls[n]++
	attempt := f.calls[n]
	f.mu.Unlock()
	if n <= 2 && attempt == 1 {
		f.entered <- n
		select {
		case <-f.release:
		case <-r.Context().Done():
			return
		}
	}
	if n == 42 && attempt == 1 {
		close(f.interrupted)
		<-r.Context().Done()
		return
	}
	if n >= 60 && n <= 62 && attempt == 1 {
		http.Error(w, "fixture unavailable", 503)
		return
	}
	label := "yes"
	if n == 4 || n == 5 {
		label = "no"
	}
	prompt := 5
	if n <= 2 {
		prompt += 7
	}
	fmt.Fprintf(w, `{"choices":[{"message":{"content":"{\"label\":\"%s\"}"}}],"usage":{"prompt_tokens":%d,"completion_tokens":2}}`, label, prompt)
}

func batchHTTP(ctx context.Context, client *http.Client, method, url, token, id, body string, want int, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	if id != "" {
		req.Header.Set("X-Request-ID", id)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != want {
		return fmt.Errorf("%s %s: want %d, got %d: %s", method, req.URL.Path, want, resp.StatusCode, data)
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}

func testClassificationLifecycle(t *testing.T, api *httptest.Server, s *fleet.Store, admin fleet.Identity, adminKey string, db *sql.DB, pool fleet.CapacityPool, f *classificationFixture, heartbeat func() error) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	class, err := s.PutServiceClass(ctx, admin, fleet.ServiceClass{Name: "classification", Enabled: true, Priority: "interactive", QueueMS: 5000, TTFTMS: 1000, InputBudget: 16384, OutputBudget: 1024, Domain: "local", Pools: []string{pool.Name}})
	check(err)
	app, err := s.SaveApplication(ctx, admin, fleet.Application{Name: "classify-lab", Owner: "builder", Class: class.Name, Models: []string{pool.Model}, RequestsPerMinute: 1000, MonthlyTokens: 100000})
	check(err)
	grant, err := s.IssueApplicationKey(ctx, admin, app.Name, fleet.ApplicationKeyInput{LifetimeHours: 2})
	check(err)
	actor, err := s.IdentifyInference(ctx, grant.Token)
	check(err)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if err := heartbeat(); err != nil {
					t.Error(err)
					return
				}
			case <-stop:
				return
			}
		}
	}()
	defer func() { close(stop); wg.Wait() }()
	call := func(method, path, token, body string, status int, out any) {
		t.Helper()
		check(batchHTTP(ctx, api.Client(), method, api.URL+path, token, "", body, status, out))
	}
	call("PUT", "/api/pools/"+pool.Name+"/batch-policy", adminKey, `{"online_reserved":2,"batch_concurrency":4,"borrow_idle":false}`, 200, nil)
	var lines strings.Builder
	for n := 1; n <= 100; n++ {
		if n == 17 || n == 93 {
			fmt.Fprintf(&lines, "{\"key\":\"k%d\"}\n", n)
			continue
		}
		reference := ""
		if n <= 21 {
			reference = "yes"
		}
		raw, err := json.Marshal(fleet.BatchRow{Key: fmt.Sprintf("k%d", n), Input: fmt.Sprintf("sample %d", n), Reference: reference})
		check(err)
		lines.Write(raw)
		lines.WriteByte('\n')
	}
	raw, err := json.Marshal(map[string]any{"pool": pool.Name, "pack": pool.Pack, "labels": []string{"yes", "no"}, "max_output_tokens": 24, "jsonl": lines.String(), "submit_valid_rows": true})
	check(err)
	var job fleet.ClassificationJob
	check(batchHTTP(ctx, api.Client(), "POST", api.URL+"/v1/batch-jobs", grant.Token, "lifecycle-batch", string(raw), 200, &job))
	path := "/v1/batch-jobs/" + job.ID
	call("POST", path+"/sample", grant.Token, `{"size":20}`, 200, nil)
	call("POST", path+"/sample", grant.Token, `{"size":10}`, 409, nil)
	receipts := make(chan error, 2)
	release := sync.OnceFunc(func() { close(f.release) })
	defer release()
	for range 2 {
		go func() {
			receipts <- batchHTTP(ctx, api.Client(), "POST", api.URL+path+"/next", grant.Token, "", "", 200, nil)
		}()
	}
	for range 2 {
		select {
		case <-f.entered:
		case err := <-receipts:
			t.Fatalf("dispatch returned early: %v", err)
		case <-time.After(8 * time.Second):
			t.Fatal("missing concurrent dispatch")
		}
	}
	call("POST", path+"/next", grant.Token, "", 429, nil)
	for n := range 10 {
		check(batchHTTP(ctx, api.Client(), "POST", api.URL+"/v1/chat/completions", grant.Token, fmt.Sprintf("online-%d", n), `{"model":"classify","messages":[{"role":"user","content":"probe"}],"max_tokens":12}`, 200, nil))
		time.Sleep(210 * time.Millisecond)
	}
	release()
	check(<-receipts)
	check(<-receipts)
	// Simulate a claimant that stalls between claiming and admitting a request.
	old, err := s.ClaimClassification(ctx, actor, job.ID)
	check(err)
	_, err = db.ExecContext(ctx, "UPDATE classification_rows SET lease_until=UTC_TIMESTAMP(6) WHERE tenant=? AND job=? AND line_number=?", admin.Tenant, job.ID, old.Line)
	check(err)
	call("POST", path+"/next", grant.Token, "", 200, nil)
	_, err = s.FinishClassification(ctx, actor, old, "no")
	if !errors.Is(err, fleet.ErrConflict) {
		t.Fatalf("late claimant got %v", err)
	}
	python, err := exec.LookPath("python3")
	if err != nil || os.PathSeparator == '\\' {
		python, err = exec.LookPath("python")
	}
	check(err)
	worker := exec.CommandContext(ctx, python, "../../scripts/classification-worker.py", api.URL, job.ID)
	worker.Env = append(os.Environ(), "FLEET_APPLICATION_KEY="+grant.Token)
	var log bytes.Buffer
	worker.Stdout, worker.Stderr = &log, &log
	check(worker.Start())
	waited := make(chan error, 1)
	go func() { waited <- worker.Wait() }()
	defer worker.Process.Kill()
	select {
	case <-f.interrupted:
	case err := <-waited:
		t.Fatalf("worker returned %v: %s", err, log.String())
	case <-time.After(45 * time.Second):
		t.Fatal("worker failed to reach checkpoint")
	}
	var status fleet.ClassificationStatus
	call("POST", path+"/pause", grant.Token, "", 200, &status)
	if status.Counts["succeeded"] != 40 || status.State != "paused" {
		t.Fatalf("checkpoint %+v", status)
	}
	check(worker.Process.Kill())
	<-waited
	call("POST", path+"/next", grant.Token, "", 409, nil)
	for end := time.Now().Add(5 * time.Second); ; {
		call("GET", path, grant.Token, "", 200, &status)
		if status.Counts["running"] == 0 {
			break
		}
		if time.Now().After(end) {
			t.Fatal("cancelled worker kept its row")
		}
		time.Sleep(20 * time.Millisecond)
	}
	call("POST", path+"/resume", grant.Token, "", 200, &status)
	for status.State != "complete" {
		call("POST", path+"/next", grant.Token, "", 200, &status)
	}
	if status.Counts["succeeded"] != 95 || status.Counts["failed"] != 3 {
		t.Fatalf("first pass %+v", status)
	}
	call("POST", path+"/retry", grant.Token, "", 200, &status)
	if status.Counts["pending"] != 3 {
		t.Fatalf("retry set %+v", status)
	}
	for range 3 {
		call("POST", path+"/next", grant.Token, "", 200, &status)
	}
	call("GET", path+"/results", grant.Token, "", 200, &status)
	if len(status.Results) != 98 || status.Counts["succeeded"] != 98 {
		t.Fatalf("final counts %+v", status.Counts)
	}
	last := 0
	for _, r := range status.Results {
		if r.Line <= last || r.Pack != pool.Pack || r.Version != "release-5" || r.Request == "" || (r.Line >= 60 && r.Line <= 62 && r.FirstError != "engine-http-503") {
			t.Fatalf("bad result %+v", r)
		}
		last = r.Line
	}
	var quality fleet.ClassificationQuality
	call("GET", path+"/sample", grant.Token, "", 200, &quality)
	if quality.Sample != 20 || quality.Valid != 20 || quality.Correct != 18 || quality.Accuracy == nil || *quality.Accuracy != 0.9 || len(quality.Examples) != 2 || quality.Examples[0].Line != 4 || quality.Examples[1].Version != "release-5" {
		t.Fatalf("quality %+v", quality)
	}
	var online, batch, unmetered int
	check(db.QueryRowContext(ctx, `SELECT SUM(IF(a.job IS NULL,b.charged_tokens,0)),SUM(IF(a.job IS NOT NULL,b.charged_tokens,0)),
        SUM(IF(q.state='failed' AND q.prompt_tokens IS NULL AND q.generated_tokens IS NULL,1,0)) FROM fleet_app_requests b
        JOIN inference_requests q ON (q.tenant,q.id)=(b.tenant,b.request_id) LEFT JOIN classification_attempts a ON (a.tenant,a.request_id)=(q.tenant,q.id) WHERE b.tenant=? AND b.app=?`, admin.Tenant, app.Name).Scan(&online, &batch, &unmetered))
	if online != 300 || batch != 700 || unmetered != 3 {
		t.Fatalf("online %d batch %d unmetered %d", online, batch, unmetered)
	}
	var report fleet.TrafficReport
	call("GET", "/api/applications/"+app.Name+"/traffic/"+pool.Name, adminKey, "", 200, &report)
	if len(report.Totals) != 2 || report.Totals[0].Kind != "batch" || report.Totals[0].Tokens != 700 || report.Totals[1].Tokens != 300 || len(report.Hardware) != 1 || report.Hardware[0].Slots != 4 || len(report.Seconds) != 60 {
		t.Fatalf("traffic totals %+v devices %+v seconds %d", report.Totals, report.Hardware, len(report.Seconds))
	}
	activeSeconds := 0
	for _, sec := range report.Seconds {
		if sec.BatchRunning == 2 && sec.OnlineFinished > 0 && sec.OnlineFailed == 0 && sec.OnlineMS != nil {
			activeSeconds++
		}
	}
	if activeSeconds < 1 {
		t.Fatalf("concurrent probe window missing: %+v", report.Seconds)
	}
	t.Logf("traffic report includes %d seconds with online completions alongside two bound batch workers", activeSeconds)
	if file := os.Getenv("FLEET_TEST_CLASSIFICATION_EVIDENCE"); file != "" {
		evidence := map[string]any{"job": job.ID, "backend": "local HTTP protocol fixture", "first_pass_success": 95, "retried": 3, "checkpoint_success": 40, "final_counts": status.Counts, "quality": quality, "traffic": report}
		data, err := json.MarshalIndent(evidence, "", "  ")
		check(err)
		check(os.WriteFile(file, append(data, '\n'), 0600))
	}
	if os.Getenv("FLEET_TEST_CLASSIFICATION_BROWSER") == "1" {
		cmd := exec.CommandContext(ctx, "node", "../../scripts/classification-browser.cjs")
		cmd.Env = append(os.Environ(), "FLEET_BROWSER_ORIGIN="+api.URL, "FLEET_BROWSER_OPERATOR="+adminKey, "FLEET_BROWSER_APPLICATION="+grant.Token, "FLEET_BROWSER_JOB="+job.ID, "FLEET_BROWSER_PACK="+pool.Pack)
		data, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("classification browser %v: %s", err, data)
		}
		t.Log(string(data))
	}
	call("PUT", "/api/pools/"+pool.Name+"/batch-policy", adminKey, `{"online_reserved":2,"batch_concurrency":4,"borrow_idle":true}`, 200, nil)
	var borrowed fleet.ClassificationJob
	check(batchHTTP(ctx, api.Client(), "POST", api.URL+"/v1/batch-jobs", grant.Token, "borrow-idle", string(raw), 200, &borrowed))
	for range 3 {
		_, err := s.ClaimClassification(ctx, actor, borrowed.ID)
		check(err)
	}
	unblock := sync.OnceFunc(func() { close(f.onlineRelease) })
	defer unblock()
	onlineDone := make(chan error, 1)
	go func() {
		onlineDone <- batchHTTP(ctx, api.Client(), "POST", api.URL+"/v1/chat/completions", grant.Token, "online-pressure", `{"model":"classify","messages":[{"role":"user","content":"online-pressure"}],"max_tokens":12}`, 200, nil)
	}()
	select {
	case <-f.onlineEntered:
	case err := <-onlineDone:
		t.Fatalf("online pressure failed %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("online pressure timed out")
	}
	_, err = s.ClaimClassification(ctx, actor, borrowed.ID)
	if !errors.Is(err, fleet.ErrCapacity) {
		t.Fatalf("lent a new slot under online demand: %v", err)
	}
	unblock()
	check(<-onlineDone)
	_, err = s.ClaimClassification(ctx, actor, borrowed.ID)
	check(err)
	_, err = s.ClaimClassification(ctx, actor, borrowed.ID)
	if !errors.Is(err, fleet.ErrCapacity) {
		t.Fatalf("borrowed above four slots: %v", err)
	}
	other, err := s.IssueApplicationKey(ctx, admin, app.Name, fleet.ApplicationKeyInput{LifetimeHours: 2})
	check(err)
	check(s.RevokeApplicationKey(ctx, admin, app.Name, grant.ID))
	call("GET", path+"/results", grant.Token, "", 401, nil)
	call("GET", path+"/results", other.Token, "", 403, nil)
	call("POST", path+"/next", other.Token, "", 403, nil)
	call("POST", "/v1/batch-jobs/"+borrowed.ID+"/next", other.Token, "", 403, nil)
	t.Logf("job=%s slots=4 reserved=2 concurrent_batch=2, checkpoint=40, first_pass=95/98 retry=3 final=98, quality=18/20, online_tokens=%d batch_tokens=%d unmetered_failures=%d", job.ID, online, batch, unmetered)
}
