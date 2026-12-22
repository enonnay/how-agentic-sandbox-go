package daemon

import (
	"context"
	"testing"

	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

type fenceBackend struct {
	stopped []string
}

func (b *fenceBackend) Create(context.Context, state.Workspace, []byte) error { return nil }
func (b *fenceBackend) Execute(state.Result, state.Input, func(string) error, func() error) state.Result {
	return state.Result{Status: state.Succeeded}
}
func (b *fenceBackend) Stop(_ context.Context, ws state.Workspace) error {
	b.stopped = append(b.stopped, ws.ID)
	return nil
}
func (b *fenceBackend) Delete(context.Context, state.Workspace) error { return nil }
func (b *fenceBackend) Backup(context.Context, state.Workspace, string) ([]byte, error) {
	return nil, nil
}

func TestFenceRecoveringWorkspacesStopsBeforeRecover(t *testing.T) {
	store, err := state.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	ws, err := store.NewWorkspace("source")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.MoveWorkspace(ws.ID, "creating", "ready", false); err != nil {
		t.Fatal(err)
	}
	input := state.Input{Argv: []string{"echo", "test"}, Workdir: ".", TimeoutMS: 1000}
	if _, err := store.Accept(context.Background(), ws.ID, "request-1", input, 4); err != nil {
		t.Fatal(err)
	}
	claimed, _, err := store.Claim()
	if err != nil {
		t.Fatal(err)
	}
	if claimed.Status != state.Dispatching {
		t.Fatalf("claimed status = %q", claimed.Status)
	}

	backend := &fenceBackend{}
	if err := fenceRecoveringWorkspaces(context.Background(), store, backend); err != nil {
		t.Fatal(err)
	}
	if len(backend.stopped) != 1 || backend.stopped[0] != ws.ID {
		t.Fatalf("stopped workspaces = %#v", backend.stopped)
	}
	if err := store.Recover(); err != nil {
		t.Fatal(err)
	}
	result, err := store.Get(context.Background(), ws.ID, "request-1")
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != state.Unknown {
		t.Fatalf("recovered status = %q, want %q", result.Status, state.Unknown)
	}
}

func TestFenceIncludesExistingUnknownWorkspace(t *testing.T) {
	store, err := state.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	ws, err := store.NewWorkspace("source")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.MoveWorkspace(ws.ID, "creating", "ready", false); err != nil {
		t.Fatal(err)
	}
	input := state.Input{Argv: []string{"echo", "test"}, Workdir: ".", TimeoutMS: 1000}
	if _, err := store.Accept(context.Background(), ws.ID, "request-1", input, 4); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Claim(); err != nil {
		t.Fatal(err)
	}
	if err := store.Recover(); err != nil {
		t.Fatal(err)
	}

	backend := &fenceBackend{}
	if err := fenceRecoveringWorkspaces(context.Background(), store, backend); err != nil {
		t.Fatal(err)
	}
	if len(backend.stopped) != 1 || backend.stopped[0] != ws.ID {
		t.Fatalf("stopped workspaces = %#v", backend.stopped)
	}
}
