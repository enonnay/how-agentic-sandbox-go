package agent

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/enonnay/how-agentic-sandbox-go/internal/migration"
	"github.com/enonnay/how-agentic-sandbox-go/internal/server"
	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

var ErrHandoff = errors.New("migration paused; handoff generated")

type Options struct {
	Root, ID, Endpoint, Mode string
	Resume                   bool
	BeforeConsume            func(state.Result)
}

type runner struct {
	options Options
	dir     string
	db      *sql.DB
	task    task
	client  *Client
}

func Run(ctx context.Context, o Options) (string, error) {
	if !state.ValidID(o.ID) {
		return "", errors.New("invalid task ID")
	}
	dir := filepath.Join(o.Root, o.ID)
	if o.Resume {
		if _, err := os.Stat(filepath.Join(dir, "agent.db")); err != nil {
			return "", err
		}
	}
	lock, err := state.Lock(dir, "agent.lock")
	if err != nil {
		return "", err
	}
	defer lock.Close()
	db, err := state.OpenDB(filepath.Join(dir, "agent.db"))
	if err != nil {
		return "", err
	}
	defer db.Close()
	if err := initLedger(db); err != nil {
		return "", err
	}
	a := runner{options: o, dir: dir, db: db}
	if err := a.load(ctx); err != nil {
		return "", err
	}
	return a.loop(ctx)
}

func (a *runner) load(ctx context.Context) error {
	o := a.options
	t, err := readTask(a.db, o.ID)
	if o.Resume {
		if err != nil {
			return err
		}
		if o.Endpoint != "" && o.Endpoint != t.Endpoint {
			return errors.New("sandbox endpoint differs from saved task")
		}
		t.ResumedAt = state.Now()
		if _, err := a.db.Exec("UPDATE task SET resumed=? WHERE id=?", t.ResumedAt, t.ID); err != nil {
			return err
		}
		a.task = t
		a.client, err = NewClient(t.Endpoint)
		return err
	}
	if !errors.Is(err, sql.ErrNoRows) {
		if err != nil {
			return err
		}
		return errors.New("task already exists; use resume")
	}
	if o.Mode != "fixed" && o.Mode != "scripted" && o.Mode != "model" {
		return errors.New("mode must be fixed, scripted or model")
	}
	if o.Mode == "model" {
		if _, _, _, err := modelConfig(); err != nil {
			return err
		}
	}
	client, err := NewClient(o.Endpoint)
	if err != nil {
		return err
	}
	source := filepath.Join(a.dir, "source.db")
	if err := migration.Fixture(source); err != nil {
		return err
	}
	contents, err := os.ReadFile(source)
	if err != nil {
		return err
	}
	hash := state.Digest(contents)
	ws, err := client.Create(ctx, state.Source{Name: "source.db", Data: contents, SHA256: hash})
	if err != nil {
		return err
	}
	tx, err := a.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec("INSERT INTO task(id,workspace,source_hash,mode,endpoint) VALUES(?,?,?,?,?)", o.ID, ws.ID, hash, o.Mode, o.Endpoint); err != nil {
		return err
	}
	body, _ := json.Marshal(Message{Role: "system", Content: ptr(systemPrompt)})
	if _, err := tx.Exec("INSERT INTO messages(body) VALUES(?)", body); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	a.client = client
	a.task = task{ID: o.ID, Workspace: ws.ID, Hash: hash, Mode: o.Mode, Endpoint: o.Endpoint}
	return nil
}

func ptr(s string) *string { return &s }

func (a *runner) loop(ctx context.Context) (string, error) {
	var published bool
	if err := a.db.QueryRow("SELECT EXISTS(SELECT 1 FROM completed WHERE published=1)").Scan(&published); err != nil {
		return "", err
	}
	if published {
		return a.checkPublished()
	}
	next := fixedNext(a.task.Mode)
	if a.task.Mode == "model" {
		next = modelNext
	}
	messages, seq, err := allMessages(a.db)
	if err != nil {
		return "", err
	}
	if seq > 0 {
		var aLast Message
		for _, m := range messages {
			if m.Role == "assistant" {
				// The last assistant owns the only possible outstanding calls.
				aLast = m
			}
		}
		path, err := a.tools(ctx, seq, aLast)
		if path != "" || err != nil {
			return path, err
		}
	}
	for {
		var rounds int
		messages, _, err = allMessages(a.db)
		if err != nil {
			return "", err
		}
		for _, m := range messages {
			if m.Role == "assistant" {
				rounds++
			}
		}
		if rounds >= 8 {
			return "", errors.New("eight assistant turns exhausted without verified delivery")
		}
		m, err := next(ctx, messages)
		if err != nil {
			return "", err
		}
		if err := checkMessage(m); err != nil {
			return "", err
		}
		body, err := json.Marshal(m)
		if err != nil {
			return "", err
		}
		if err := a.db.QueryRow("INSERT INTO messages(body) VALUES(?) RETURNING seq", body).Scan(&seq); err != nil {
			return "", err
		}
		path, err := a.tools(ctx, seq, m)
		if path != "" || err != nil {
			return path, err
		}
		if a.task.Mode != "model" && rounds >= 2 {
			return "", errors.New("fixed migration did not pass verification")
		}
	}
}

func decodeArgs(raw string, to any) error {
	d := json.NewDecoder(strings.NewReader(raw))
	d.DisallowUnknownFields()
	if !strings.HasPrefix(strings.TrimSpace(raw), "{") {
		return errors.New("tool arguments must be an object")
	}
	if err := d.Decode(to); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return errors.New("tool arguments contain trailing content")
	}
	return nil
}

func (a *runner) tools(ctx context.Context, seq int, m Message) (string, error) {
	for n, c := range m.Calls {
		var done bool
		if err := a.db.QueryRow("SELECT EXISTS(SELECT 1 FROM completed WHERE seq=? AND idx=?)", seq, n).Scan(&done); err != nil {
			return "", err
		}
		if done {
			continue
		}
		result, delivery, data, err := a.tool(ctx, seq, n, c)
		if err != nil {
			return delivery, err
		}
		payload, err := json.Marshal(data)
		if err != nil {
			return "", err
		}
		tool := Message{Role: "tool", ToolCallID: c.ID, Content: ptr(string(payload))}
		if err := finishTool(a.db, seq, n, tool, result, delivery != ""); err != nil {
			return "", err
		}
		if delivery != "" {
			return delivery, nil
		}
	}
	return "", nil
}

func (a *runner) tool(ctx context.Context, seq, index int, c Call) (*state.Result, string, any, error) {
	errData := func(err error) map[string]string {
		text := []rune(err.Error())
		if len(text) > 1024 {
			text = text[:1024]
		}
		return map[string]string{"error": string(text)}
	}
	switch c.Function.Name {
	case "probe_source":
		if err := decodeArgs(c.Function.Arguments, &struct{}{}); err != nil {
			return nil, "", errData(err), nil
		}
		source := filepath.Join(a.dir, "source.db")
		data, err := os.ReadFile(source)
		if err != nil {
			return nil, "", nil, err
		}
		if state.Digest(data) != a.task.Hash {
			return nil, "", nil, errors.New("sealed source digest changed")
		}
		counts, err := migration.Probe(source)
		return nil, "", counts, err
	case "apply_sql":
		var args struct {
			SQL string `json:"sql"`
		}
		if err := decodeArgs(c.Function.Arguments, &args); err != nil {
			return nil, "", errData(err), nil
		}
		if len(args.SQL) == 0 || len(args.SQL) > state.MaxInput {
			return nil, "", errData(errors.New("SQL must be 1..65536 bytes")), nil
		}
		p, err := readPending(a.db)
		if errors.Is(err, sql.ErrNoRows) {
			identity, _ := json.Marshal([]any{a.task.ID, seq, c.ID})
			id := state.Digest(identity)
			p = pending{Seq: seq, Index: index, Workspace: a.task.Workspace, Request: id,
				Input: state.Input{Argv: []string{server.MigrationCommand, id}, Stdin: []byte(args.SQL)}}
			if err := p.Input.Normalize(); err != nil {
				return nil, "", nil, err
			}
			if err := savePending(a.db, p); err != nil {
				return nil, "", nil, err
			}
		} else if err != nil {
			return nil, "", nil, err
		}
		if p.Seq != seq || p.Index != index || p.Workspace != a.task.Workspace {
			return nil, "", nil, errors.New("pending tool does not match assistant message")
		}
		sqlPath, err := a.sealSQL(p)
		if err != nil {
			return nil, "", nil, err
		}
		wait, cancel := context.WithTimeout(ctx, 3*time.Minute)
		defer cancel()
		r, err := a.client.Resolve(wait, p.Workspace, p.Request, p.Input)
		if err != nil || r.Status == state.Unknown {
			reason := r.Detail
			if err != nil {
				reason = err.Error()
			}
			path, handErr := a.handoff(p, r, sqlPath, reason)
			return nil, path, nil, errors.Join(ErrHandoff, handErr)
		}
		if a.options.BeforeConsume != nil {
			a.options.BeforeConsume(r)
		}
		diagnostic := r.Stderr
		if diagnostic == "" {
			diagnostic = r.Detail
		}
		data := map[string]any{"status": r.Status, "request_id": p.Request, "exit_code": r.ExitCode, "output_complete": r.OutputComplete}
		if diagnostic != "" {
			data["diagnostic"] = errData(errors.New(diagnostic))["error"]
		}
		return &r, "", data, nil
	case "verify_delivery":
		if err := decodeArgs(c.Function.Arguments, &struct{}{}); err != nil {
			return nil, "", errData(err), nil
		}
		r, err := lastExecution(a.db)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && r.Status != state.Succeeded) {
			return nil, "", errData(errors.New("no successful latest migration")), nil
		}
		if err != nil {
			return nil, "", nil, err
		}
		path, v, err := a.publish(ctx, r)
		if err != nil {
			if _, statErr := os.Stat(filepath.Join(a.dir, "delivery")); statErr == nil {
				return nil, "", nil, err
			}
			return nil, "", errData(err), nil
		}
		return nil, path, v, nil
	default:
		return nil, "", errData(errors.New("unrecognized tool")), nil
	}
}
