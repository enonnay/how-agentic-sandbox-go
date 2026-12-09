package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

type controlled struct {
	calls   atomic.Int32
	started chan state.Input
	release chan struct{}
}

func (*controlled) Create(context.Context, state.Workspace, []byte) error           { return nil }
func (*controlled) Stop(context.Context, state.Workspace) error                     { return nil }
func (*controlled) Delete(context.Context, state.Workspace) error                   { return nil }
func (*controlled) Backup(context.Context, state.Workspace, string) ([]byte, error) { return nil, nil }
func (b *controlled) Execute(_ state.Result, i state.Input, id func(string) error, start func() error) state.Result {
	if err := id("controlled-exec"); err != nil {
		return state.Result{Status: state.Unknown, Detail: err.Error()}
	}
	b.calls.Add(1)
	if err := start(); err != nil {
		return state.Result{Status: state.Unknown, Detail: err.Error()}
	}
	b.started <- i
	<-b.release
	code := 0
	return state.Result{Status: state.Succeeded, ExitCode: &code, Stdout: "observed", OutputComplete: true}
}

func request(t *testing.T, c *http.Client, ctx context.Context, method, url, key string, input any) (int, []byte) {
	t.Helper()
	var body []byte
	if input != nil {
		body, _ = json.Marshal(input)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Idempotency-Key", key)
	resp, err := c.Do(req)
	if err != nil {
		t.Error(err)
		return 0, nil
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Error(err)
	}
	return resp.StatusCode, b
}

func TestHTTPDurableAccept(t *testing.T) {
	db, err := state.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	b := &controlled{started: make(chan state.Input, 3), release: make(chan struct{})}
	s := New(db, b, Limits{Slots: DefaultSlots, MaxQueued: DefaultMaxQueued})
	accepted := make(chan int, 1)
	routes := s.Routes()
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Test-Lose-Response") == "yes" {
			recorder := httptest.NewRecorder()
			routes.ServeHTTP(recorder, r)
			accepted <- recorder.Code
			<-r.Context().Done()
			return
		}
		routes.ServeHTTP(w, r)
	}))
	defer h.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	worker, revoke := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Work(worker); close(done) }()
	var release sync.Once
	defer func() { revoke(); release.Do(func() { close(b.release) }); <-done }()
	src := []byte("fake-source")
	status, data := request(t, h.Client(), ctx, "POST", h.URL+"/v1/workspaces", "", state.Source{Name: "source.db", Data: src, SHA256: state.Digest(src)})
	if status != 201 {
		t.Fatalf("%d %s", status, data)
	}
	var ws state.Workspace
	if err := json.Unmarshal(data, &ws); err != nil {
		t.Fatal(err)
	}
	url := h.URL + "/v1/workspaces/" + ws.ID + "/executions"
	input := state.Input{Argv: []string{"fake"}, Stdin: []byte{0, 255, 10}}
	if status, _ := request(t, h.Client(), ctx, "GET", url+"/original", "", nil); status != 404 {
		t.Fatal(status)
	}
	clientCtx, disconnect := context.WithCancel(ctx)
	defer disconnect()
	frozen, _ := json.Marshal(input)
	first, err := http.NewRequestWithContext(clientCtx, "POST", url, bytes.NewReader(frozen))
	if err != nil {
		t.Fatal(err)
	}
	first.Header.Set("Idempotency-Key", "original")
	first.Header.Set("X-Test-Lose-Response", "yes")
	lost := make(chan error, 1)
	go func() {
		resp, err := h.Client().Do(first)
		if resp != nil {
			resp.Body.Close()
		}
		lost <- err
	}()
	select {
	case status = <-accepted:
		if status != 202 {
			t.Fatal(status)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	disconnect()
	if err := <-lost; err == nil {
		t.Fatal("client received deliberately withheld response")
	}
	select {
	case actual := <-b.started:
		if actual.Workdir != "." || actual.TimeoutMS != 30000 || !bytes.Equal(actual.Stdin, input.Stdin) {
			t.Fatalf("%+v", actual)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var concurrent sync.WaitGroup
	for range 20 {
		concurrent.Add(1)
		go func() {
			defer concurrent.Done()
			normalized := input
			normalized.Workdir, normalized.TimeoutMS = ".", 30000
			if code, body := request(t, h.Client(), ctx, "POST", url, "original", normalized); code != 202 {
				t.Errorf("%d %s", code, body)
			}
		}()
	}
	concurrent.Wait()
	changed := input
	changed.Stdin = []byte{0, 254, 10}
	if code, _ := request(t, h.Client(), ctx, "POST", url, "original", changed); code != 409 {
		t.Fatal(code)
	}
	if code, _ := request(t, h.Client(), ctx, "POST", h.URL+"/v1/workspaces/"+ws.ID+"/stop", "", nil); code != 409 {
		t.Fatal(code)
	}
	if b.calls.Load() != 1 {
		t.Fatal(b.calls.Load())
	}
	release.Do(func() { close(b.release) })
	for {
		code, data := request(t, h.Client(), ctx, "GET", url+"/original", "", nil)
		if code != 200 {
			t.Fatalf("%d %s", code, data)
		}
		var result state.Result
		if err := json.Unmarshal(data, &result); err != nil {
			t.Fatal(err)
		}
		if result.Terminal() {
			if result.Status != state.Succeeded || result.ExitCode == nil || *result.ExitCode != 0 ||
				result.Stdout != "observed" || result.StdinHash != state.Digest(input.Stdin) || result.FinishedAt == "" {
				t.Fatalf("%+v", result)
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if code, body := request(t, h.Client(), ctx, "POST", url, "original", input); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	if b.calls.Load() != 1 {
		t.Fatal(b.calls.Load())
	}
}

func TestRecoveryQueuedAndUnknown(t *testing.T) {
	dir := t.TempDir()
	db, err := state.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	makeWorkspace := func() state.Workspace {
		w, err := db.NewWorkspace("source")
		if err != nil {
			t.Fatal(err)
		}
		if err := db.MoveWorkspace(w.ID, "creating", "ready", false); err != nil {
			t.Fatal(err)
		}
		return w
	}
	w1, w2 := makeWorkspace(), makeWorkspace()
	input := state.Input{Argv: []string{"fake"}}
	if err := input.Normalize(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Accept(t.Context(), w1.ID, "taken", input, DefaultMaxQueued); err != nil {
		t.Fatal(err)
	}
	claimed, _, err := db.Claim()
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkExec(&claimed, "started-before-crash"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Accept(t.Context(), w1.ID, "paused", input, DefaultMaxQueued); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Accept(t.Context(), w2.ID, "ready", input, DefaultMaxQueued); err != nil {
		t.Fatal(err)
	}
	db.Close()
	db, err = state.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Recover(); err != nil {
		t.Fatal(err)
	}
	b := &controlled{started: make(chan state.Input, 3), release: make(chan struct{})}
	close(b.release)
	s := New(db, b, Limits{Slots: DefaultSlots, MaxQueued: DefaultMaxQueued})
	h := httptest.NewServer(s.Routes())
	defer h.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { s.Work(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	url := fmt.Sprintf("%s/v1/workspaces/%s/executions", h.URL, w1.ID)
	code, body := request(t, h.Client(), ctx, "GET", url+"/taken", "", nil)
	if code != 200 || !strings.Contains(string(body), state.Unknown) || !strings.Contains(string(body), `"exit_code":null`) {
		t.Fatalf("%d %s", code, body)
	}
	if code, _ := request(t, h.Client(), ctx, "POST", url, "other", input); code != 409 {
		t.Fatal(code)
	}
	if code, _ := request(t, h.Client(), ctx, "POST", url, "taken", input); code != 200 {
		t.Fatal(code)
	}
	select {
	case <-b.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for {
		r, err := db.Get(ctx, w2.ID, "ready")
		if err != nil {
			t.Fatal(err)
		}
		if r.Status == state.Succeeded {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if b.calls.Load() != 1 {
		t.Fatal(b.calls.Load())
	}
	if _, _, err := db.Claim(); err != state.ErrMissing {
		t.Fatal(err)
	}
}
