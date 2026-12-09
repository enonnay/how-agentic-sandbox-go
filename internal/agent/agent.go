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
	MaxCalls                 int
	Deadline                 time.Duration
	BeforeConsume            func(state.Result)
}

type runner struct {
	options Options
	dir     string
	db      *sql.DB
	task    task
	client  *Client
	budget  budget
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
	a.budget, err = readBudget(db, o.ID)
	if err != nil {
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
	maxCalls := o.MaxCalls
	if maxCalls == 0 {
		maxCalls = DefaultMaxCalls
	}
	duration := o.Deadline
	if duration == 0 {
		duration = DefaultDeadline
	}
	if maxCalls < 1 || duration < time.Millisecond {
		return errors.New("max calls and deadline must be positive")
	}
	deadline := time.Now().Add(duration).UTC()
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
	if _, err := tx.Exec("INSERT INTO budget(task_id,max_calls,deadline_at) VALUES(?,?,?)", o.ID, maxCalls, deadline.UnixMilli()); err != nil {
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
		path, err := a.checkPublished()
		if errors.Is(err, staleDelivery) {
			return a.stop(ctx, staleDelivery, err.Error(), nil, state.Result{})
		}
		return path, err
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
		if err := a.budget.checkDeadline(time.Now()); err != nil {
			return a.stop(ctx, deadlineExceeded, "task deadline reached", nil, state.Result{})
		}
		if a.task.Mode == "model" {
			if !a.budget.Legacy && a.budget.CallsUsed < a.budget.MaxCalls {
				if _, _, _, err := modelConfig(); err != nil {
					return "", err
				}
			}
			if err := reserveModel(ctx, a.db, a.task.ID, time.Now()); err != nil {
				var reason stopReason
				if errors.As(err, &reason) {
					return a.stop(ctx, reason, err.Error(), nil, state.Result{})
				}
				return "", err
			}
			a.budget.CallsUsed++
			if a.budget.checkDeadline(time.Now()) != nil {
				return a.stop(ctx, deadlineExceeded, "deadline reached after reserving model attempt", nil, state.Result{})
			}
		}
		m, err := next(ctx, messages)
		if err == nil {
			err = checkMessage(m)
		}
		if err != nil {
			if a.budget.checkDeadline(time.Now()) != nil {
				return a.stop(ctx, deadlineExceeded, err.Error(), nil, state.Result{})
			}
			if a.task.Mode == "model" && a.budget.CallsUsed >= a.budget.MaxCalls {
				return a.stop(ctx, budgetExhausted, err.Error(), nil, state.Result{})
			}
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
		p, pendingErr := readPending(a.db)
		if pendingErr != nil && !errors.Is(pendingErr, sql.ErrNoRows) {
			return "", pendingErr
		}
		if pendingErr == nil && (p.Seq != seq || p.Index != n || c.Function.Name != "apply_sql") {
			return "", errors.New("pending tool does not match assistant message")
		}
		if errors.Is(pendingErr, sql.ErrNoRows) {
			// A committed delivery can be recovered locally after a crash
			// between publishing its files and committing the tool result.
			_, deliveryErr := os.Stat(filepath.Join(a.dir, "delivery", "report.json"))
			recoverDelivery := c.Function.Name == "verify_delivery" && deliveryErr == nil
			if !recoverDelivery {
				if a.task.Mode == "model" && a.budget.Legacy {
					return a.stop(ctx, legacyBudget, "old model task has no recorded request budget or deadline", nil, state.Result{})
				}
				if err := a.budget.checkDeadline(time.Now()); err != nil {
					return a.stop(ctx, deadlineExceeded, "deadline reached before next tool", nil, state.Result{})
				}
			}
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
		_, err = a.sealSQL(p)
		if err != nil {
			return nil, "", nil, err
		}
		wait, cancel := context.WithTimeout(ctx, 3*time.Minute)
		defer cancel()
		r, err := a.client.resolve(wait, p.Workspace, p.Request, p.Input, func() error {
			if a.task.Mode == "model" && a.budget.Legacy {
				return legacyBudget
			}
			return a.budget.checkDeadline(time.Now())
		})
		if err != nil || r.Status == state.Unknown {
			reason, detail := unknownExecution, r.Detail
			if err != nil {
				reason, detail = unobservedExecution, err.Error()
				var blocked stopReason
				if errors.As(err, &blocked) {
					reason = blocked
				}
			}
			path, handErr := a.stop(ctx, reason, detail, &p, r)
			return nil, path, nil, handErr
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
			if errors.Is(err, staleDelivery) {
				path, stopErr := a.stop(ctx, staleDelivery, err.Error(), nil, r)
				return nil, path, nil, stopErr
			}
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
