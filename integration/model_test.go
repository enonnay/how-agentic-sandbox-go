package integration

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/enonnay/how-agentic-sandbox-go/internal/agent"
	"github.com/enonnay/how-agentic-sandbox-go/internal/migration"
)

func fakeModel(t *testing.T, repair bool) *atomic.Int32 {
	t.Helper()
	var calls atomic.Int32
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer synthetic-test-key" {
			t.Error("unexpected model endpoint or authorization")
			w.WriteHeader(400)
			return
		}
		var body struct {
			Messages []agent.Message
			Model    string
			Tools    []json.RawMessage
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Model != "test-model" || len(body.Tools) != 3 {
			t.Errorf("unexpected model request: %v", err)
			w.WriteHeader(400)
			return
		}
		n := calls.Add(1)
		makeCall := func(id, name string, args any) agent.Call {
			b, _ := json.Marshal(args)
			return agent.Call{ID: id, Type: "function", Function: agent.Function{Name: name, Arguments: string(b)}}
		}
		wantTool := func(id string) {
			last := body.Messages[len(body.Messages)-1]
			if last.Role != "tool" || last.ToolCallID != id {
				t.Errorf("unexpected tool history at call %d: %+v", n, last)
			}
		}
		var calls []agent.Call
		switch n {
		case 1:
			if len(body.Messages) != 1 {
				t.Error("first call should have one message")
			}
			calls = []agent.Call{makeCall("probe", "probe_source", struct{}{})}
		case 2:
			wantTool("probe")
			text := migration.FixedSQL
			if repair {
				text += "\nSELECT * FROM this_table_does_not_exist;\n"
			}
			calls = []agent.Call{makeCall("first-apply", "apply_sql", map[string]string{"sql": text})}
		case 3:
			wantTool("first-apply")
			if repair {
				calls = []agent.Call{makeCall("repair", "apply_sql", map[string]string{"sql": migration.FixedSQL}), makeCall("verify", "verify_delivery", struct{}{})}
			} else {
				calls = []agent.Call{makeCall("verify", "verify_delivery", struct{}{})}
			}
		default:
			t.Errorf("unexpected extra model request %d", n)
			w.WriteHeader(400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": agent.Message{Role: "assistant", Calls: calls}}}})
	}))
	t.Cleanup(h.Close)
	t.Setenv("SANDBOX_MODEL_BASE_URL", h.URL+"/v1")
	t.Setenv("SANDBOX_MODEL_API_KEY", "synthetic-test-key")
	t.Setenv("SANDBOX_MODEL_NAME", "test-model")
	return &calls
}

func TestScriptedModelRepair(t *testing.T) {
	if *engineTests {
		t.Skip("scripted HTTP model component test")
	}
	if _, err := exec.LookPath("sqlite3"); err != nil {
		t.Skip("SQLite CLI unavailable")
	}
	calls := fakeModel(t, true)
	dir := newCase(t, "scripted-repair")
	o := observe(t)
	endpoint, _ := service(t, dir, o, "127.0.0.1:0", "ready", false)
	startChild(t, "agent", dir, o, map[string]string{"ENDPOINT": endpoint, "MODE": "model"}).pass(t)
	queryLedger(t, dir, 0, 2)
	if calls.Load() != 3 {
		t.Fatalf("model turns: %d", calls.Load())
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.launches) != 2 || o.launches[0].RequestID == o.launches[1].RequestID {
		t.Fatalf("want independent attempts, got %v", o.launches)
	}
	for _, r := range o.launches {
		// The first script commits and then fails. The repair must start from source.
		validateCandidate(t, filepath.Join(dir, "component-volumes", r.WorkspaceID, "attempts", r.RequestID, "candidate.db"))
	}
	report, err := agent.ReadReport(filepath.Join(dir, "agent", "migration", "delivery", "report.json"))
	if err != nil || !report.Verification.Passed || report.Execution.RequestID != o.launches[1].RequestID {
		t.Fatalf("%+v %v", report, err)
	}
}
