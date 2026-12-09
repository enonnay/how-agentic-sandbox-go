package integration

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/enonnay/how-agentic-sandbox-go/internal/migration"
	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

func TestBudgetHandoff(t *testing.T) {
	if !*engineTests {
		if _, err := exec.LookPath("sqlite3"); err != nil {
			t.Skip("SQLite CLI unavailable")
		}
	}
	dir := newCase(t, "budget")
	o := observe(t)
	endpoint, _ := service(t, dir, o, "127.0.0.1:0", "ready", false)
	calls := fakeModel(t, false)
	startChild(t, "agent", dir, o, map[string]string{"ENDPOINT": endpoint, "MODE": "model", "MAX_CALLS": "2", "EXPECT_UNKNOWN": "1"}).pass(t)
	taskDir := filepath.Join(dir, "agent", "migration")
	queryLedger(t, dir, 0, 1)
	db, err := sql.Open("sqlite", state.URI(filepath.Join(taskDir, "agent.db"), "mode=ro"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	readBudget := func() (int, int64) {
		var used, maxCalls int
		var deadline int64
		if err := db.QueryRow("SELECT calls_used,max_calls,deadline_at FROM budget").Scan(&used, &maxCalls, &deadline); err != nil {
			t.Fatal(err)
		}
		if maxCalls != 2 || deadline <= 0 {
			t.Fatalf("unexpected budget: %d %d", maxCalls, deadline)
		}
		return used, deadline
	}
	used, deadline := readBudget()
	startChild(t, "agent", dir, o, map[string]string{"RESUME": "1", "MAX_CALLS": "99", "EXPECT_UNKNOWN": "1"}).pass(t)
	nextUsed, nextDeadline := readBudget()
	if calls.Load() != 2 || used != 2 || nextUsed != used || deadline != nextDeadline {
		t.Fatalf("model requests=%d, budget before=%d/%d after=%d/%d", calls.Load(), used, deadline, nextUsed, nextDeadline)
	}
	path := filepath.Join(taskDir, "handoff.json")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var handoff struct {
		Reason       string
		Verification string
		Request      string            `json:"request_id"`
		Last         state.Result      `json:"last_known"`
		Artifacts    map[string]string `json:"artifact_sha256"`
		Next         string            `json:"next_step"`
	}
	if err := json.Unmarshal(b, &handoff); err != nil {
		t.Fatal(err)
	}
	if handoff.Reason != "budget_exhausted" || handoff.Verification != "not_verified" || handoff.Next == "" || !state.ValidID(handoff.Request) {
		t.Fatalf("unexpected handoff: %s", b)
	}
	if _, err := os.Stat(filepath.Join(taskDir, "delivery")); !os.IsNotExist(err) {
		t.Fatalf("delivery should be absent: %v", err)
	}
	draft := filepath.Join(taskDir, "draft", handoff.Request)
	script := filepath.Join(draft, "migrate.sql")
	target := filepath.Join(draft, "migrated.db")
	for _, name := range []string{"migrate.sql", "migrated.db"} {
		data, err := os.ReadFile(filepath.Join(draft, name))
		if err != nil || state.Digest(data) != handoff.Artifacts["draft/"+handoff.Request+"/"+name] {
			t.Fatalf("draft %s digest: %v", name, err)
		}
	}
	source := filepath.Join(taskDir, "source.db")
	contents, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	v, err := migration.Verify(source, target, script, state.Digest(contents), handoff.Last.StdinHash)
	if err != nil || !v.Passed {
		t.Fatalf("retained snapshot: %+v %v", v, err)
	}
	t.Logf("model requests=%d; stopped=%s; draft=%s; database sha256=%s", used, handoff.Reason, draft, v.DatabaseHash)
}

func TestFailedModelAttemptConsumesBudget(t *testing.T) {
	var calls atomic.Int32
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer h.Close()
	t.Setenv("SANDBOX_MODEL_BASE_URL", h.URL)
	t.Setenv("SANDBOX_MODEL_NAME", "test-model")
	t.Setenv("SANDBOX_MODEL_API_KEY", "synthetic-test-key")
	dir := newCase(t, "budget-failed-request")
	o := observe(t)
	endpoint, _ := service(t, dir, o, "127.0.0.1:0", "ready", false)
	startChild(t, "agent", dir, o, map[string]string{"ENDPOINT": endpoint, "MODE": "model", "MAX_CALLS": "1", "EXPECT_UNKNOWN": "1"}).pass(t)
	startChild(t, "agent", dir, o, map[string]string{"RESUME": "1", "EXPECT_UNKNOWN": "1"}).pass(t)
	if calls.Load() != 1 {
		t.Fatalf("model requests=%d", calls.Load())
	}
	file := filepath.Join(dir, "agent", "migration", "handoff.json")
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Reason, Verification string
		Budget               struct {
			CallsUsed int `json:"calls_used"`
		}
	}
	if err := json.Unmarshal(data, &got); err != nil || got.Reason != "budget_exhausted" || got.Verification != "no_artifact" || got.Budget.CallsUsed != 1 {
		t.Fatalf("handoff=%+v err=%v", got, err)
	}
}
