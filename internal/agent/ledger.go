package agent

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/enonnay/how-agentic-sandbox-go/internal/schema"
	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

type task struct{ ID, Workspace, Hash, Mode, Endpoint, ResumedAt string }
type pending struct {
	Seq, Index         int
	Workspace, Request string
	Input              state.Input
}

func initLedger(db *sql.DB) error {
	return schema.Migrate(context.Background(), db, "agent.db", []schema.Migration{{
		Version: 1,
		Name:    "initial agent ledger schema",
		Up: func(ctx context.Context, tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, `
 CREATE TABLE IF NOT EXISTS task(
  id TEXT PRIMARY KEY, workspace TEXT NOT NULL, source_hash TEXT NOT NULL,
  mode TEXT NOT NULL, endpoint TEXT NOT NULL, resumed TEXT NOT NULL DEFAULT ''
 );
 CREATE TABLE IF NOT EXISTS messages(seq INTEGER PRIMARY KEY, body BLOB NOT NULL);
 CREATE TABLE IF NOT EXISTS pending(
  slot INTEGER PRIMARY KEY CHECK(slot=1), seq INTEGER NOT NULL REFERENCES messages(seq), idx INTEGER NOT NULL,
  workspace TEXT NOT NULL, request TEXT NOT NULL, input BLOB NOT NULL
 );
 CREATE TABLE IF NOT EXISTS completed(
  seq INTEGER NOT NULL REFERENCES messages(seq), idx INTEGER NOT NULL, message_seq INTEGER NOT NULL REFERENCES messages(seq),
  execution BLOB, published INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(seq,idx)
 );
 CREATE TABLE IF NOT EXISTS budget(
  task_id TEXT PRIMARY KEY REFERENCES task(id),
  max_calls INTEGER NOT NULL CHECK(max_calls>0),
  calls_used INTEGER NOT NULL DEFAULT 0 CHECK(calls_used>=0),
  deadline_at INTEGER,
  legacy INTEGER NOT NULL DEFAULT 0 CHECK(legacy IN (0,1))
 );
 `); err != nil {
				return err
			}
			// v0.1 recorded assistant replies only. Its failed requests and deadline
			// are unavailable. Preserve the lower bound and block fresh legacy calls.
			_, err := tx.ExecContext(ctx, `
 INSERT INTO budget(task_id,max_calls,calls_used,legacy)
 SELECT id,?,CASE WHEN mode='model'
 THEN (SELECT count(*) FROM messages WHERE json_extract(CAST(body AS TEXT),'$.role')='assistant')
 ELSE 0 END,mode='model' FROM task WHERE id NOT IN (SELECT task_id FROM budget)
`, DefaultMaxCalls)
			return err
		},
	}})
}

func readTask(db *sql.DB, id string) (task, error) {
	t := task{ID: id}
	err := db.QueryRow("SELECT workspace,source_hash,mode,endpoint,resumed FROM task WHERE id=?", id).
		Scan(&t.Workspace, &t.Hash, &t.Mode, &t.Endpoint, &t.ResumedAt)
	return t, err
}

func allMessages(db *sql.DB) ([]Message, int, error) {
	rows, err := db.Query("SELECT seq,body FROM messages ORDER BY seq")
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var messages []Message
	lastAssistant := 0
	for rows.Next() {
		var seq int
		var body []byte
		var m Message
		if err := rows.Scan(&seq, &body); err != nil {
			return nil, 0, err
		}
		if err := json.Unmarshal(body, &m); err != nil {
			return nil, 0, err
		}
		if m.Role == "assistant" {
			lastAssistant = seq
		}
		messages = append(messages, m)
	}
	return messages, lastAssistant, rows.Err()
}

func savePending(db *sql.DB, p pending) error {
	b, err := json.Marshal(p.Input)
	if err != nil {
		return err
	}
	_, err = db.Exec("INSERT INTO pending VALUES(1,?,?,?,?,?)", p.Seq, p.Index, p.Workspace, p.Request, b)
	return err
}
func readPending(db *sql.DB) (pending, error) {
	var p pending
	var b []byte
	err := db.QueryRow("SELECT seq,idx,workspace,request,input FROM pending WHERE slot=1").Scan(&p.Seq, &p.Index, &p.Workspace, &p.Request, &b)
	if err != nil {
		return p, err
	}
	return p, json.Unmarshal(b, &p.Input)
}
func finishTool(db *sql.DB, seq, index int, m Message, result *state.Result, published bool) error {
	payload, err := json.Marshal(m)
	if err != nil {
		return err
	}
	var r []byte
	if result != nil {
		r, err = json.Marshal(result)
		if err != nil {
			return err
		}
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var messageSeq int
	if err := tx.QueryRow("INSERT INTO messages(body) VALUES(?) RETURNING seq", payload).Scan(&messageSeq); err != nil {
		return err
	}
	if _, err := tx.Exec("INSERT INTO completed VALUES(?,?,?,?,?)", seq, index, messageSeq, r, published); err != nil {
		return err
	}
	if result != nil {
		deleted, err := tx.Exec("DELETE FROM pending WHERE seq=? AND idx=? AND request=? AND workspace=?", seq, index, result.RequestID, result.WorkspaceID)
		if err != nil {
			return err
		}
		if n, err := deleted.RowsAffected(); err != nil || n != 1 {
			return errors.New("pending invocation mismatch")
		}
	}
	return tx.Commit()
}

func lastExecution(db *sql.DB) (state.Result, error) {
	var b []byte
	var r state.Result
	err := db.QueryRow("SELECT execution FROM completed WHERE execution IS NOT NULL ORDER BY message_seq DESC LIMIT 1").Scan(&b)
	if err != nil {
		return r, err
	}
	return r, json.Unmarshal(b, &r)
}
