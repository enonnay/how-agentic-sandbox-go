package agent

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/enonnay/how-agentic-sandbox-go/internal/migration"
	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

func TestLegacyBudgetMigration(t *testing.T) {
	db, err := state.OpenDB(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec(`
 CREATE TABLE task(id TEXT PRIMARY KEY,workspace TEXT,source_hash TEXT,mode TEXT,endpoint TEXT,resumed TEXT);
 CREATE TABLE messages(seq INTEGER PRIMARY KEY,body BLOB);
 INSERT INTO task VALUES('old','ws','hash','model','http://127.0.0.1:1','');
 INSERT INTO messages(body) VALUES('{"role":"assistant"}'),('{"role":"tool"}'),('{"role":"assistant"}');
`)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := initLedger(db); err != nil {
			t.Fatal(err)
		}
		b, err := readBudget(db, "old")
		if err != nil || b.CallsUsed != 2 || b.MaxCalls != DefaultMaxCalls || !b.Legacy || b.DeadlineAt != nil {
			t.Fatalf("%+v %v", b, err)
		}
	}
	if err := reserveModel(t.Context(), db, "old", time.Now()); !errors.Is(err, legacyBudget) {
		t.Fatalf("legacy admission: %v", err)
	}
}

func TestModelBudgetReservation(t *testing.T) {
	db, err := state.OpenDB(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := initLedger(db); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if _, err := db.Exec(`
 INSERT INTO task(id,workspace,source_hash,mode,endpoint) VALUES('task','ws','hash','model','http://127.0.0.1:1');
 INSERT INTO budget(task_id,max_calls,deadline_at) VALUES('task',1,?);
`, now.Add(time.Minute).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	var spent atomic.Int32
	var group sync.WaitGroup
	for range 4 {
		group.Go(func() {
			err := reserveModel(t.Context(), db, "task", now)
			switch {
			case err == nil:
				spent.Add(1)
			case errors.Is(err, budgetExhausted):
			default:
				t.Error(err)
			}
		})
	}
	group.Wait()
	b, err := readBudget(db, "task")
	if err != nil || b.CallsUsed != 1 || spent.Load() != 1 {
		t.Fatalf("%+v consumed=%d err=%v", b, spent.Load(), err)
	}
}

func TestResolveBackpressureAndDeadline(t *testing.T) {
	i := state.Input{Argv: []string{"command"}, Stdin: []byte("SQL")}
	if err := i.Normalize(); err != nil {
		t.Fatal(err)
	}
	frozen, err := json.Marshal(i)
	if err != nil {
		t.Fatal(err)
	}
	res := state.Result{WorkspaceID: "ws", RequestID: "old", Status: state.Succeeded, PayloadHash: state.Digest(frozen), StdinHash: state.Digest(i.Stdin)}
	for _, tc := range []struct {
		name                       string
		preexisting, deadlineOn429 bool
		wantPosts                  int
		want                       error
	}{
		{"retry_original_key", false, false, 2, nil},
		{"deadline_after_429", false, true, 1, deadlineExceeded},
		{"recover_accepted_after_deadline", true, true, 0, nil},
		{"no_post_after_get_404", false, true, 0, deadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			var closed atomic.Bool
			closed.Store(tc.preexisting || tc.wantPosts == 0)
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodGet:
					if !tc.preexisting {
						w.WriteHeader(404)
						return
					}
				case http.MethodPost:
					var input state.Input
					if r.Header.Get("Idempotency-Key") != "old" || json.NewDecoder(r.Body).Decode(&input) != nil || state.Digest(input.Stdin) != res.StdinHash {
						t.Error("retried payload does not match the frozen request")
					}
					if posts.Add(1) == 1 {
						if tc.deadlineOn429 {
							closed.Store(true)
						}
						w.WriteHeader(429)
						return
					}
				}
				_ = json.NewEncoder(w).Encode(res)
			}))
			defer h.Close()
			c, err := NewClient(h.URL)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			got, err := c.resolve(ctx, "ws", "old", i, func() error {
				if closed.Load() {
					return deadlineExceeded
				}
				return nil
			})
			if !errors.Is(err, tc.want) || int(posts.Load()) != tc.wantPosts || (tc.want == nil && got.Status != state.Succeeded) {
				t.Fatalf("res=%+v err=%v posts=%d", got, err, posts.Load())
			}
		})
	}
}

func TestHandoffInspection(t *testing.T) {
	check := artifactCheck{Verification: migration.Verification{DatabaseHash: "db", SQLHash: "sql", SourceHash: "source"}}
	passed := check
	passed.Passed = true
	for _, tc := range []struct {
		name  string
		has   bool
		db    string
		check *artifactCheck
		want  string
	}{
		{"empty", false, "", nil, "no_artifact"},
		{"unchecked", true, "db", nil, "not_verified"},
		{"failed", true, "db", &check, "verification_failed"},
		{"edited", true, "edited", &passed, "stale_after_verification"},
		{"passed", true, "db", &passed, "verified"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := inspectionStatus(tc.has, tc.db, "sql", "source", tc.check); got != tc.want {
				t.Fatalf("got %s want %s", got, tc.want)
			}
		})
	}
}

func TestHandoffWhenArchiveFails(t *testing.T) {
	dir := t.TempDir()
	sqlPath := filepath.Join(dir, "attempts", "request", "migrate.sql")
	if err := os.MkdirAll(filepath.Dir(sqlPath), 0700); err != nil {
		t.Fatal(err)
	}
	data := []byte("SELECT 1;")
	if err := os.WriteFile(sqlPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(500)
	}))
	defer h.Close()
	c, err := NewClient(h.URL)
	if err != nil {
		t.Fatal(err)
	}
	a := runner{dir: dir, client: c, task: task{ID: "task", Workspace: "workspace"}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	path, err := a.stop(ctx, deadlineExceeded, "deadline reached", nil, state.Result{Status: state.Succeeded, RequestID: "request", WorkspaceID: "workspace", StdinHash: state.Digest(data)})
	if !errors.Is(err, ErrHandoff) || calls.Load() != 1 {
		t.Fatalf("handoff=%v archive requests=%d", err, calls.Load())
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var record handoffReport
	if err := json.Unmarshal(b, &record); err != nil {
		t.Fatal(err)
	}
	if record.ArchiveError == "" || record.Artifacts["attempts/request/migrate.sql"] != state.Digest(data) || record.Verification != "not_verified" {
		t.Fatalf("unexpected record: %+v", record)
	}
}

func TestDeadlineBetweenTools(t *testing.T) {
	dir := t.TempDir()
	db, err := state.OpenDB(filepath.Join(dir, "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := initLedger(db); err != nil {
		t.Fatal(err)
	}
	input := state.Input{Argv: []string{"/usr/local/bin/apply-migration", "request"}, Stdin: []byte("SELECT 1;")}
	if err := input.Normalize(); err != nil {
		t.Fatal(err)
	}
	frozen, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	r := state.Result{RequestID: "request", WorkspaceID: "ws", Status: state.Succeeded, StdinHash: state.Digest(input.Stdin), PayloadHash: state.Digest(frozen)}
	var lookups, archives atomic.Int32
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/v1/workspaces/ws/executions/request":
			if req.Method != http.MethodGet {
				t.Error("pending request should only be queried")
			}
			lookups.Add(1)
			_ = json.NewEncoder(w).Encode(r)
		case "/v1/workspaces/ws/attempts/request/backup":
			archives.Add(1)
			w.WriteHeader(500)
		default:
			t.Errorf("unexpected request: %s %s", req.Method, req.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer h.Close()
	c, err := NewClient(h.URL)
	if err != nil {
		t.Fatal(err)
	}
	m := callMessage("apply", "apply_sql", `{"sql":"SELECT 1;"}`)
	m.Calls = append(m.Calls, callMessage("verify", "verify_delivery", "{}").Calls[0])
	message, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO messages(seq,body) VALUES(1,?)", message); err != nil {
		t.Fatal(err)
	}
	if err := savePending(db, pending{Seq: 1, Index: 0, Workspace: "ws", Request: "request", Input: input}); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(time.Minute)
	a := runner{dir: dir, db: db, task: task{ID: "task", Workspace: "ws", Mode: "model"}, client: c, budget: budget{DeadlineAt: &future}}
	a.options.BeforeConsume = func(state.Result) {
		expired := time.Now().Add(-time.Second)
		a.budget.DeadlineAt = &expired
	}
	path, err := a.tools(t.Context(), 1, m)
	if !errors.Is(err, deadlineExceeded) || !errors.Is(err, ErrHandoff) || lookups.Load() != 1 || archives.Load() != 1 {
		t.Fatalf("deadline=%v lookups=%d archives=%d", err, lookups.Load(), archives.Load())
	}
	var recorded, pendingCalls, published int
	if err := db.QueryRow("SELECT (SELECT count(*) FROM completed),(SELECT count(*) FROM pending),(SELECT count(*) FROM completed WHERE published=1)").Scan(&recorded, &pendingCalls, &published); err != nil {
		t.Fatal(err)
	}
	if recorded != 1 || pendingCalls != 0 || published != 0 {
		t.Fatalf("recorded=%d pending=%d published=%d", recorded, pendingCalls, published)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var record handoffReport
	if err := json.Unmarshal(b, &record); err != nil || record.Reason != deadlineExceeded || record.LastKnown.Status != state.Succeeded {
		t.Fatalf("handoff=%+v %v", record, err)
	}
}
