package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

const MigrationCommand = "/usr/local/bin/apply-migration"
const DefaultSlots = 4
const DefaultMaxQueued = 16

type Limits struct {
	Slots, MaxQueued int
}

func (l Limits) Valid() bool {
	return l.Slots >= 1 && l.Slots <= 16 && l.MaxQueued >= 1
}

type Backend interface {
	Create(context.Context, state.Workspace, []byte) error
	Execute(state.Result, state.Input, func(string) error, func() error) state.Result
	Stop(context.Context, state.Workspace) error
	Delete(context.Context, state.Workspace) error
	Backup(context.Context, state.Workspace, string) ([]byte, error)
}

type Service struct {
	Store        *state.Store
	Backend      Backend
	BeforeFinish func(state.Result)
	limits       Limits
	control      sync.Mutex
	wake         chan struct{}
}

func New(db *state.Store, backend Backend, limits Limits) *Service {
	return &Service{Store: db, Backend: backend, limits: limits, wake: make(chan struct{}, 1)}
}

func (s *Service) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Service) Work(ctx context.Context) {
	var workers sync.WaitGroup
	defer workers.Wait()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	// Reserve capacity before claiming a job.
	slots := make(chan struct{}, s.limits.Slots)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-s.wake:
		}
		for ctx.Err() == nil && len(slots) < cap(slots) {
			r, i, err := s.Store.Claim()
			if errors.Is(err, state.ErrMissing) {
				break
			}
			if err != nil {
				log.Print("claim: ", err)
				break
			}
			slots <- struct{}{}
			workers.Add(1)
			go func() {
				defer workers.Done()
				defer func() { <-slots; s.notify() }()
				result := s.Backend.Execute(r, i, func(id string) error { return s.Store.MarkExec(&r, id) },
					func() error { return s.Store.MarkStarted(&r) })
				result.WorkspaceID, result.RequestID = r.WorkspaceID, r.RequestID
				result.AcceptedAt, result.ClaimedAt = r.AcceptedAt, r.ClaimedAt
				result.PayloadHash, result.StdinHash = r.PayloadHash, r.StdinHash
				result.ExecID, result.StartedAt = r.ExecID, r.StartedAt
				if s.BeforeFinish != nil {
					s.BeforeFinish(result)
				}
				if err := s.Store.Finish(result); err != nil {
					log.Print("terminal commit: ", err)
				}
			}()
		}
	}
}

func (s *Service) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, map[string]bool{"ok": true}) })
	mux.HandleFunc("POST /v1/workspaces", s.create)
	mux.HandleFunc("POST /v1/workspaces/{ws}/executions", s.submit)
	mux.HandleFunc("GET /v1/workspaces/{ws}/executions/{id}", s.get)
	mux.HandleFunc("POST /v1/workspaces/{ws}/stop", s.stop)
	mux.HandleFunc("DELETE /v1/workspaces/{ws}", s.remove)
	mux.HandleFunc("GET /v1/workspaces/{ws}/attempts/{id}/backup", s.backup)
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, state.ErrMissing):
		status = 404
	case errors.Is(err, state.ErrBusy), errors.Is(err, state.ErrConflict):
		status = 409
	case errors.Is(err, state.ErrQueueFull):
		status = http.StatusTooManyRequests
	}
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

func decode(w http.ResponseWriter, r *http.Request, max int64, target any) error {
	r.Body = http.MaxBytesReader(w, r.Body, max)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(target); err != nil {
		return err
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("expected exactly one JSON value")
	}
	return nil
}

func (s *Service) create(w http.ResponseWriter, r *http.Request) {
	var source state.Source
	if err := decode(w, r, 3<<20, &source); err != nil || len(source.Data) == 0 || len(source.Data) > state.MaxSource ||
		source.Name != "source.db" || state.Digest(source.Data) != source.SHA256 {
		writeJSON(w, 400, map[string]string{"error": "expected source.db and matching sha256 (2 MiB maximum)"})
		return
	}
	ws, err := s.Store.NewWorkspace(source.SHA256)
	if err != nil {
		fail(w, err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := s.Backend.Create(ctx, ws, source.Data); err != nil {
		moveErr := s.Store.MoveWorkspace(ws.ID, "creating", "broken", false)
		writeJSON(w, 500, map[string]string{"error": errors.Join(err, moveErr).Error(), "workspace_id": ws.ID})
		return
	}
	if err := s.Store.MoveWorkspace(ws.ID, "creating", "ready", false); err != nil {
		fail(w, err)
		return
	}
	ws.State = "ready"
	writeJSON(w, 201, ws)
}

func (s *Service) submit(w http.ResponseWriter, r *http.Request) {
	ws, id := r.PathValue("ws"), r.Header.Get("Idempotency-Key")
	if !state.ValidID(ws) || !state.ValidID(id) {
		writeJSON(w, 400, map[string]string{"error": "invalid workspace ID or Idempotency-Key"})
		return
	}
	var i state.Input
	if err := decode(w, r, 128<<10, &i); err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	if err := i.Normalize(); err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	result, err := s.Store.Accept(r.Context(), ws, id, i, s.limits.MaxQueued)
	if err != nil {
		fail(w, err)
		return
	}
	if result.Terminal() {
		writeJSON(w, 200, result)
		return
	}
	s.notify()
	writeJSON(w, 202, result)
}

func (s *Service) get(w http.ResponseWriter, r *http.Request) {
	result, err := s.Store.Get(r.Context(), r.PathValue("ws"), r.PathValue("id"))
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, result)
}

func (s *Service) stop(w http.ResponseWriter, r *http.Request) {
	s.control.Lock()
	defer s.control.Unlock()
	ws, err := s.Store.Workspace(r.PathValue("ws"))
	if err != nil {
		fail(w, err)
		return
	}
	if ws.State == "ready" {
		if err := s.Store.MoveWorkspace(ws.ID, "ready", "stopping", true); err != nil {
			fail(w, err)
			return
		}
		ws.State = "stopping"
	}
	if ws.State == "stopping" {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := s.Backend.Stop(ctx, ws); err != nil {
			fail(w, err)
			return
		}
		if err := s.Store.MoveWorkspace(ws.ID, "stopping", "stopped", false); err != nil {
			fail(w, err)
			return
		}
		ws.State = "stopped"
	}
	if ws.State != "stopped" {
		fail(w, state.ErrBusy)
		return
	}
	writeJSON(w, 200, ws)
}

func (s *Service) remove(w http.ResponseWriter, r *http.Request) {
	s.control.Lock()
	defer s.control.Unlock()
	ws, err := s.Store.Workspace(r.PathValue("ws"))
	if err != nil {
		fail(w, err)
		return
	}
	switch ws.State {
	case "deleted":
		w.WriteHeader(204)
		return
	case "ready", "stopped", "stopping", "broken":
		if err := s.Store.MoveWorkspace(ws.ID, ws.State, "deleting", true); err != nil {
			fail(w, err)
			return
		}
	case "deleting":
	default:
		fail(w, state.ErrBusy)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	if err := s.Backend.Delete(ctx, ws); err != nil {
		fail(w, err)
		return
	}
	if err := s.Store.MoveWorkspace(ws.ID, "deleting", "deleted", false); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(204)
}

func (s *Service) backup(w http.ResponseWriter, r *http.Request) {
	s.control.Lock()
	defer s.control.Unlock()
	ws, err := s.Store.Workspace(r.PathValue("ws"))
	if err != nil {
		fail(w, err)
		return
	}
	if ws.State != "stopped" && ws.State != "ready" {
		fail(w, state.ErrBusy)
		return
	}
	id := r.PathValue("id")
	if !state.ValidID(id) {
		fail(w, state.ErrMissing)
		return
	}
	result, input, err := s.Store.GetInput(r.Context(), ws.ID, id)
	if err != nil {
		fail(w, err)
		return
	}
	if result.Status != state.Succeeded || len(input.Argv) != 2 || input.Argv[0] != MigrationCommand || input.Argv[1] != id || input.Workdir != "." {
		fail(w, state.ErrBusy)
		return
	}
	if ws.State == "ready" {
		if err := s.Store.MoveWorkspace(ws.ID, "ready", "exporting", true); err != nil {
			fail(w, err)
			return
		}
		defer func() {
			if err := s.Store.MoveWorkspace(ws.ID, "exporting", "ready", false); err != nil {
				log.Print("finish export: ", err)
			}
		}()
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	data, err := s.Backend.Backup(ctx, ws, id)
	if err != nil {
		fail(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/vnd.sqlite3")
	_, _ = w.Write(data)
}
