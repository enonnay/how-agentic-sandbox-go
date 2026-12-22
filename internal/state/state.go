package state

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"

	"github.com/enonnay/how-agentic-sandbox-go/internal/schema"
	"github.com/gofrs/flock"
	_ "modernc.org/sqlite"
)

const (
	Queued      = "queued"
	Dispatching = "dispatching"
	Succeeded   = "succeeded"
	Failed      = "failed"
	TimedOut    = "timed_out"
	Unknown     = "interrupted_unknown"
	MaxInput    = 64 << 10
	MaxSource   = 2 << 20
	MaxBackup   = 32 << 20
)

var (
	ErrQueueFull     = errors.New("execution queue is full")
	ErrMissing       = errors.New("record not found")
	ErrConflict      = errors.New("request ID already used with different input")
	ErrBusy          = errors.New("workspace has an active, paused or pending operation")
	idPattern        = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,95}$`)
	directoryPattern = regexp.MustCompile(`^[a-zA-Z0-9_.-]+(?:/[a-zA-Z0-9_.-]+)*$`)
)

type Input struct {
	Argv      []string `json:"argv"`
	Workdir   string   `json:"workdir"`
	TimeoutMS int      `json:"timeout_ms"`
	Stdin     []byte   `json:"stdin"`
}

func (i *Input) Normalize() error {
	if len(i.Argv) == 0 || len(i.Argv) > 64 || i.Argv[0] == "" || len(i.Stdin) > MaxInput {
		return errors.New("invalid argv or stdin size")
	}
	for _, arg := range i.Argv {
		if len(arg) > 4096 || strings.ContainsRune(arg, 0) {
			return errors.New("invalid argument")
		}
	}
	if i.Workdir == "" {
		i.Workdir = "."
	}
	if len(i.Workdir) > 256 || !directoryPattern.MatchString(i.Workdir) || path.Clean(i.Workdir) != i.Workdir ||
		i.Workdir == ".." || strings.HasPrefix(i.Workdir, "../") {
		return errors.New("workdir must be a canonical workspace-relative path")
	}
	if i.TimeoutMS == 0 {
		i.TimeoutMS = 30000
	}
	if i.TimeoutMS < 1 || i.TimeoutMS > 120000 {
		return errors.New("timeout_ms outside 1..120000")
	}
	if len(i.Stdin) == 0 {
		i.Stdin = []byte{}
	}
	return nil
}

func ValidID(id string) bool { return idPattern.MatchString(id) }
func Now() string            { return time.Now().UTC().Format(time.RFC3339Nano) }
func Digest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
func NewID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

type Workspace struct {
	ID         string `json:"workspace_id"`
	State      string `json:"state"`
	SourceHash string `json:"source_sha256"`
}

type Source struct {
	Name   string `json:"name"`
	Data   []byte `json:"data"`
	SHA256 string `json:"sha256"`
}

type Result struct {
	WorkspaceID     string `json:"workspace_id"`
	RequestID       string `json:"request_id"`
	Status          string `json:"status"`
	PayloadHash     string `json:"payload_sha256"`
	StdinHash       string `json:"stdin_sha256"`
	AcceptedAt      string `json:"accepted_at"`
	ClaimedAt       string `json:"claimed_at,omitempty"`
	ExecID          string `json:"exec_id,omitempty"`
	StartedAt       string `json:"started_at,omitempty"`
	FinishedAt      string `json:"finished_at,omitempty"`
	ExitCode        *int   `json:"exit_code"`
	Stdout          string `json:"stdout"`
	Stderr          string `json:"stderr"`
	StdoutTruncated bool   `json:"stdout_truncated"`
	StderrTruncated bool   `json:"stderr_truncated"`
	OutputComplete  bool   `json:"output_complete"`
	Stage           string `json:"stage,omitempty"`
	Detail          string `json:"detail,omitempty"`
	DeadlineAt      string `json:"deadline_at,omitempty"`
	StoppedAt       string `json:"stopped_at,omitempty"`
}

func (r Result) Terminal() bool { return r.Status != Queued && r.Status != Dispatching }

type Timing struct {
	QueueWaitMS    *int64 `json:"queue_wait_ms"`
	SetupMS        *int64 `json:"setup_ms"`
	ExecToCommitMS *int64 `json:"exec_to_commit_ms"`
}

func (r Result) Timing() Timing {
	t := Timing{QueueWaitMS: ElapsedMS(r.AcceptedAt, r.ClaimedAt), SetupMS: ElapsedMS(r.ClaimedAt, r.StartedAt)}
	if r.Terminal() && r.Status != Unknown {
		t.ExecToCommitMS = ElapsedMS(r.StartedAt, r.FinishedAt)
	}
	return t
}

func ElapsedMS(start, end string) *int64 {
	from, err1 := time.Parse(time.RFC3339Nano, start)
	to, err2 := time.Parse(time.RFC3339Nano, end)
	if err1 != nil || err2 != nil || to.Before(from) {
		return nil
	}
	ms := to.Sub(from).Milliseconds()
	return &ms
}

func Lock(dir, name string) (*flock.Flock, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	l := flock.New(filepath.Join(dir, name))
	ok, err := l.TryLock()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%s is already owned by another process", l.Path())
	}
	return l, nil
}

func URI(filename, query string) string {
	name, _ := filepath.Abs(filename)
	if runtime.GOOS == "windows" {
		query += "&vfs=win32-longpath"
	}
	name = filepath.ToSlash(name)
	if !strings.HasPrefix(name, "/") {
		name = "/" + name
	}
	return (&url.URL{Scheme: "file", Path: name, RawQuery: query}).String()
}

func OpenDB(filename string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", URI(filename, "_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=foreign_keys(1)"))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err = db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

type Store struct{ db *sql.DB }

func Open(dir string) (*Store, error) {
	db, err := OpenDB(filepath.Join(dir, "sandbox.db"))
	if err != nil {
		return nil, err
	}
	if err := schema.Migrate(context.Background(), db, "sandbox.db", []schema.Migration{{
		Version: 1,
		Name:    "initial sandbox schema",
		Up: func(ctx context.Context, tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, `
 CREATE TABLE IF NOT EXISTS workspaces(
  id TEXT PRIMARY KEY, state TEXT NOT NULL, source_hash TEXT NOT NULL
 );
 CREATE TABLE IF NOT EXISTS executions(
  workspace TEXT NOT NULL REFERENCES workspaces(id), request TEXT NOT NULL,
  payload_hash TEXT NOT NULL, stdin_hash TEXT NOT NULL, input BLOB NOT NULL,
  status TEXT NOT NULL, accepted TEXT NOT NULL, claimed TEXT NOT NULL DEFAULT '',
  exec_id TEXT NOT NULL DEFAULT '', started TEXT NOT NULL DEFAULT '', terminal BLOB,
  PRIMARY KEY(workspace, request)
 );
 CREATE INDEX IF NOT EXISTS execution_queue ON executions(status, accepted);
 CREATE UNIQUE INDEX IF NOT EXISTS active_workspace ON executions(workspace) WHERE status='dispatching';
 `)
			return err
		},
	}}); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}
func (s *Store) Close() error { return s.db.Close() }

type rowScanner interface{ Scan(...any) error }

const columns = "workspace,request,payload_hash,stdin_hash,input,status,accepted,claimed,exec_id,started,terminal"

func scan(row rowScanner) (Result, Input, error) {
	var r Result
	var i Input
	var frozen, terminal []byte
	err := row.Scan(&r.WorkspaceID, &r.RequestID, &r.PayloadHash, &r.StdinHash, &frozen, &r.Status, &r.AcceptedAt, &r.ClaimedAt, &r.ExecID, &r.StartedAt, &terminal)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrMissing
	}
	if err != nil {
		return r, i, err
	}
	if len(terminal) > 0 {
		if err := json.Unmarshal(terminal, &r); err != nil {
			return r, i, err
		}
	}
	return r, i, json.Unmarshal(frozen, &i)
}

func (s *Store) Get(ctx context.Context, ws, id string) (Result, error) {
	r, _, err := scan(s.db.QueryRowContext(ctx, "SELECT "+columns+" FROM executions WHERE workspace=? AND request=?", ws, id))
	return r, err
}

func (s *Store) GetInput(ctx context.Context, ws, id string) (Result, Input, error) {
	return scan(s.db.QueryRowContext(ctx, "SELECT "+columns+" FROM executions WHERE workspace=? AND request=?", ws, id))
}

func (s *Store) Accept(ctx context.Context, ws, id string, input Input, maxQueued int) (Result, error) {
	var zero Result
	frozen, err := json.Marshal(input)
	if err != nil {
		return zero, err
	}
	payloadHash := Digest(frozen)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	r, _, err := scan(tx.QueryRowContext(ctx, "SELECT "+columns+" FROM executions WHERE workspace=? AND request=?", ws, id))
	if err == nil {
		if r.PayloadHash != payloadHash {
			return zero, ErrConflict
		}
		return r, tx.Commit()
	}
	if !errors.Is(err, ErrMissing) {
		return zero, err
	}
	var workspaceState string
	err = tx.QueryRowContext(ctx, "SELECT state FROM workspaces WHERE id=?", ws).Scan(&workspaceState)
	if errors.Is(err, sql.ErrNoRows) {
		return zero, ErrMissing
	}
	if err != nil {
		return zero, err
	}
	if workspaceState != "ready" {
		return zero, ErrBusy
	}
	var paused bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM executions WHERE workspace=? AND status=?)", ws, Unknown).Scan(&paused); err != nil {
		return zero, err
	}
	if paused {
		return zero, ErrBusy
	}
	var waiting int
	if err := tx.QueryRowContext(ctx, `
 SELECT count(*) FROM executions e WHERE e.status='queued'
 AND NOT EXISTS (SELECT 1 FROM executions u WHERE u.workspace=e.workspace AND u.status='interrupted_unknown')
`).Scan(&waiting); err != nil {
		return zero, err
	}
	if waiting >= maxQueued {
		return zero, ErrQueueFull
	}
	r = Result{WorkspaceID: ws, RequestID: id, Status: Queued, PayloadHash: payloadHash, StdinHash: Digest(input.Stdin), AcceptedAt: Now()}
	if _, err = tx.ExecContext(ctx, `INSERT INTO executions(workspace,request,payload_hash,stdin_hash,input,status,accepted) VALUES(?,?,?,?,?,?,?)`, ws, id, r.PayloadHash, r.StdinHash, frozen, r.Status, r.AcceptedAt); err != nil {
		return zero, err
	}
	return r, tx.Commit()
}

func (s *Store) Claim() (Result, Input, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return Result{}, Input{}, err
	}
	defer tx.Rollback()
	// Sample after acquiring the store's SQLite connection. An acceptance
	// transaction may have committed while the worker was waiting for it.
	r, input, err := scan(tx.QueryRow(`
 UPDATE executions SET status='dispatching', claimed=?
 WHERE (workspace,request) = (
  SELECT e.workspace,e.request FROM executions e JOIN workspaces w ON e.workspace=w.id
  WHERE w.state='ready' AND e.status='queued'
   AND NOT EXISTS (SELECT 1 FROM executions other WHERE other.workspace=e.workspace AND other.status IN ('dispatching','interrupted_unknown'))
  ORDER BY e.rowid LIMIT 1
 ) AND status='queued' RETURNING `+columns, Now()))
	if err != nil {
		return r, input, err
	}
	return r, input, tx.Commit()
}

func (s *Store) MarkExec(r *Result, id string) error {
	updated, err := s.db.Exec("UPDATE executions SET exec_id=? WHERE workspace=? AND request=? AND status='dispatching' AND exec_id=''", id, r.WorkspaceID, r.RequestID)
	if err := changed(updated, err); err != nil {
		return err
	}
	r.ExecID = id
	return nil
}
func (s *Store) MarkStarted(r *Result) error {
	observed := Now()
	updated, err := s.db.Exec("UPDATE executions SET started=? WHERE workspace=? AND request=? AND status='dispatching' AND started=''", observed, r.WorkspaceID, r.RequestID)
	if err := changed(updated, err); err != nil {
		return err
	}
	r.StartedAt = observed
	return nil
}

func changed(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrBusy
	}
	return nil
}

func (s *Store) Finish(r Result) error {
	r.FinishedAt = Now()
	blob, err := json.Marshal(r)
	if err != nil {
		return err
	}
	updated, err := s.db.Exec("UPDATE executions SET status=?,terminal=? WHERE workspace=? AND request=? AND status='dispatching'", r.Status, blob, r.WorkspaceID, r.RequestID)
	return changed(updated, err)
}

func (s *Store) Recover() error {
	rows, err := s.db.Query("SELECT " + columns + " FROM executions WHERE status='dispatching'")
	if err != nil {
		return err
	}
	var drafts []Result
	for rows.Next() {
		r, _, err := scan(rows)
		if err != nil {
			rows.Close()
			return err
		}
		drafts = append(drafts, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	for _, r := range drafts {
		r.Status, r.Stage, r.Detail = Unknown, "restart", "service restarted without a durable terminal result"
		if err := s.Finish(r); err != nil {
			return err
		}
	}
	_, err = s.db.Exec("UPDATE workspaces SET state='broken' WHERE state='creating'")
	if err == nil {
		_, err = s.db.Exec("UPDATE workspaces SET state='ready' WHERE state='exporting'")
	}
	return err
}

// RecoveringWorkspaces returns each workspace that may still have a live
// backend execution from before this service started. Callers must fence these
// workspaces before converting dispatching records to interrupted_unknown.
// Existing interrupted_unknown records are included so a later restart can
// retry the best-effort stop without ever replaying the execution.
func (s *Store) RecoveringWorkspaces() ([]Workspace, error) {
	rows, err := s.db.Query(`
 SELECT w.id,w.state,w.source_hash FROM workspaces w
 WHERE EXISTS (
  SELECT 1 FROM executions e
  WHERE e.workspace=w.id AND e.status IN (?,?)
 ) ORDER BY w.rowid`, Dispatching, Unknown)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var workspaces []Workspace
	for rows.Next() {
		var w Workspace
		if err := rows.Scan(&w.ID, &w.State, &w.SourceHash); err != nil {
			return nil, err
		}
		workspaces = append(workspaces, w)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return workspaces, nil
}

func (s *Store) NewWorkspace(hash string) (Workspace, error) {
	w := Workspace{ID: NewID(), State: "creating", SourceHash: hash}
	_, err := s.db.Exec("INSERT INTO workspaces VALUES(?,?,?)", w.ID, w.State, w.SourceHash)
	return w, err
}

func (s *Store) Workspace(id string) (Workspace, error) {
	w := Workspace{ID: id}
	err := s.db.QueryRow("SELECT state,source_hash FROM workspaces WHERE id=?", id).Scan(&w.State, &w.SourceHash)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrMissing
	}
	return w, err
}

func (s *Store) MoveWorkspace(id, from, to string, idle bool) error {
	query := "UPDATE workspaces SET state=? WHERE id=? AND state=?"
	args := []any{to, id, from}
	if idle {
		query += " AND NOT EXISTS (SELECT 1 FROM executions WHERE workspace=? AND status IN ('queued','dispatching','interrupted_unknown'))"
		args = append(args, id)
	}
	updated, err := s.db.Exec(query, args...)
	return changed(updated, err)
}
