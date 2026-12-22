package daemon

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/enonnay/how-agentic-sandbox-go/internal/server"
	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

type fenceBackend struct {
	mu       sync.Mutex
	stops    []state.Workspace
	stopErr  error
	executes int
}

func (*fenceBackend) Create(context.Context, state.Workspace, []byte) error { return nil }
func (*fenceBackend) Delete(context.Context, state.Workspace) error         { return nil }
func (*fenceBackend) Backup(context.Context, state.Workspace, string) ([]byte, error) {
	return nil, nil
}
func (b *fenceBackend) Execute(state.Result, state.Input, func(string) error, func() error) state.Result {
	b.mu.Lock()
	b.executes++
	b.mu.Unlock()
	return state.Result{Status: state.Failed}
}
func (b *fenceBackend) Stop(_ context.Context, ws state.Workspace) error {
	b.mu.Lock()
	b.stops = append(b.stops, ws)
	err := b.stopErr
	b.mu.Unlock()
	return err
}

func (b *fenceBackend) snapshot() (int, int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.stops), b.executes
}

func seedDispatching(t *testing.T, dir string, count int) []state.Workspace {
	t.Helper()
	db, err := state.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	input := state.Input{Argv: []string{"fake"}}
	if err := input.Normalize(); err != nil {
		t.Fatal(err)
	}
	workspaces := make([]state.Workspace, 0, count)
	for n := 0; n < count; n++ {
		ws, err := db.NewWorkspace("source")
		if err != nil {
			t.Fatal(err)
		}
		if err := db.MoveWorkspace(ws.ID, "creating", "ready", false); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Accept(t.Context(), ws.ID, "request-"+strconv.Itoa(n), input, server.DefaultMaxQueued); err != nil {
			t.Fatal(err)
		}
		claimed, _, err := db.Claim()
		if err != nil || claimed.Status != state.Dispatching {
			t.Fatalf("claim %d: %+v %v", n, claimed, err)
		}
		workspaces = append(workspaces, ws)
	}
	return workspaces
}

func runServeOnce(t *testing.T, dir string, backend server.Backend) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ready := make(chan struct{})
	errs := make(chan error, 1)
	go func() {
		errs <- Serve(ctx, Options{
			Dir:     dir,
			Address: "127.0.0.1:0",
			Limits:  server.Limits{Slots: 1, MaxQueued: server.DefaultMaxQueued},
			Backend: func() (server.Backend, func(), error) { return backend, func() {}, nil },
			Ready:   func(net.Addr) { close(ready); cancel() },
		})
	}()
	select {
	case <-ready:
	case err := <-errs:
		t.Fatalf("service failed before ready: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("service ready timeout")
	}
	select {
	case err := <-errs:
		if err != nil {
			t.Fatalf("service shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("service shutdown timeout")
	}
}

func TestStartupStopFenceIsBestEffortAndNeverReplays(t *testing.T) {
	dir := t.TempDir()
	workspaces := seedDispatching(t, dir, 2)
	first := &fenceBackend{stopErr: errors.New("container disappeared")}
	runServeOnce(t, dir, first)
	if stops, executes := first.snapshot(); stops != len(workspaces) || executes != 0 {
		t.Fatalf("first startup fence: stops=%d executes=%d", stops, executes)
	}

	db, err := state.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	for n, ws := range workspaces {
		r, err := db.Get(t.Context(), ws.ID, "request-"+strconv.Itoa(n))
		if err != nil || r.Status != state.Unknown {
			t.Fatalf("recovered execution %s: %+v %v", ws.ID, r, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// A later restart sees existing interrupted_unknown records as uncertain
	// too. It repeats only the best-effort stop and never calls Execute.
	second := &fenceBackend{}
	runServeOnce(t, dir, second)
	if stops, executes := second.snapshot(); stops != len(workspaces) || executes != 0 {
		t.Fatalf("second startup fence: stops=%d executes=%d", stops, executes)
	}
}
