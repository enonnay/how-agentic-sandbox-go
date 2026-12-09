package agent

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/enonnay/how-agentic-sandbox-go/internal/migration"
	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

type Report struct {
	Task           string                 `json:"task_id"`
	Mode           string                 `json:"mode"`
	Execution      state.Result           `json:"execution"`
	AgentResumedAt string                 `json:"agent_resumed_at,omitempty"`
	VerifiedAt     string                 `json:"verified_at"`
	ToTerminalMS   *int64                 `json:"start_observation_to_terminal_commit_ms"`
	Verification   migration.Verification `json:"verification"`
}

func (a *runner) sealSQL(p pending) (string, error) {
	dir := filepath.Join(a.dir, "attempts", p.Request)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	file := filepath.Join(dir, "migrate.sql")
	b, err := os.ReadFile(file)
	if os.IsNotExist(err) {
		return file, atomicWrite(file, p.Input.Stdin)
	}
	if err != nil {
		return "", err
	}
	if state.Digest(b) != state.Digest(p.Input.Stdin) {
		return "", errors.New("sealed attempt SQL digest changed")
	}
	return file, nil
}

func atomicWrite(file string, b []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(file), ".write-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), file)
}

func jsonFile(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return atomicWrite(path, append(b, '\n'))
}

func (a *runner) handoff(p pending, r state.Result, sqlPath, reason string) (string, error) {
	dir := a.dir
	rel, _ := filepath.Rel(dir, sqlPath)
	result := struct {
		Task         string            `json:"task_id"`
		Reason       string            `json:"reason"`
		Workspace    string            `json:"workspace_id"`
		Request      string            `json:"request_id"`
		LastKnown    state.Result      `json:"last_known"`
		Evidence     map[string]string `json:"evidence"`
		Verification string            `json:"verification"`
		ElapsedMS    *int64            `json:"execution_ms"`
		GeneratedAt  string            `json:"generated_at"`
	}{
		Task: a.task.ID, Reason: reason, Workspace: p.Workspace, Request: p.Request,
		LastKnown: r, Verification: "not_performed", GeneratedAt: state.Now(),
		Evidence: map[string]string{filepath.ToSlash(rel): "sealed SHA-256 " + state.Digest(p.Input.Stdin),
			"workspace:/attempts/" + p.Request + "/candidate.db": "unverified; may be absent or changing"},
	}
	if r.Status == "" {
		result.LastKnown.Status = "unobserved"
	}
	source, err := os.ReadFile(filepath.Join(dir, "source.db"))
	if err == nil && state.Digest(source) == a.task.Hash {
		result.Evidence["source.db"] = "sealed SHA-256 " + a.task.Hash
	}
	file := filepath.Join(dir, "handoff.json")
	if err := jsonFile(file, result); err != nil {
		return "", err
	}
	return file, nil
}

func (a *runner) publish(ctx context.Context, r state.Result) (string, migration.Verification, error) {
	var v migration.Verification
	final := filepath.Join(a.dir, "delivery")
	if _, err := os.Stat(final); err == nil {
		file, err := a.checkPublished()
		if err != nil {
			return "", v, err
		}
		report, err := ReadReport(file)
		if err != nil {
			return "", v, err
		}
		if report.Execution.RequestID != r.RequestID {
			return "", v, errors.New("existing delivery refers to a different attempt")
		}
		return file, report.Verification, nil
	} else if !os.IsNotExist(err) {
		return "", v, err
	}
	data, err := a.client.Backup(ctx, r.WorkspaceID, r.RequestID)
	if err != nil {
		return "", v, err
	}
	actualSQL, err := os.ReadFile(filepath.Join(a.dir, "attempts", r.RequestID, "migrate.sql"))
	if err != nil {
		return "", v, err
	}
	stage, err := os.MkdirTemp(a.dir, ".delivery-")
	if err != nil {
		return "", v, err
	}
	defer os.RemoveAll(stage)
	source, target, sqlPath := filepath.Join(a.dir, "source.db"), filepath.Join(stage, "migrated.db"), filepath.Join(stage, "migrate.sql")
	if err := atomicWrite(target, data); err != nil {
		return "", v, err
	}
	if err := atomicWrite(sqlPath, actualSQL); err != nil {
		return "", v, err
	}
	v, err = migration.Verify(source, target, sqlPath, a.task.Hash, r.StdinHash)
	if err != nil {
		return "", v, err
	}
	report := Report{Task: a.task.ID, Mode: a.task.Mode, Execution: r, AgentResumedAt: a.task.ResumedAt, VerifiedAt: state.Now(), Verification: v}
	start, err1 := time.Parse(time.RFC3339Nano, r.StartedAt)
	end, err2 := time.Parse(time.RFC3339Nano, r.FinishedAt)
	if err1 == nil && err2 == nil && !end.Before(start) {
		ms := end.Sub(start).Milliseconds()
		report.ToTerminalMS = &ms
	}
	if err := jsonFile(filepath.Join(stage, "report.json"), report); err != nil {
		return "", v, err
	}
	if err := migration.CheckDigests(source, target, sqlPath, v); err != nil {
		return "", v, err
	}
	if err := os.Rename(stage, final); err != nil {
		return "", v, err
	}
	return filepath.Join(final, "report.json"), v, nil
}

func ReadReport(path string) (Report, error) {
	var r Report
	b, err := os.ReadFile(path)
	if err != nil {
		return r, err
	}
	return r, json.Unmarshal(b, &r)
}

func (a *runner) checkPublished() (string, error) {
	dir := filepath.Join(a.dir, "delivery")
	file := filepath.Join(dir, "report.json")
	r, err := ReadReport(file)
	if err != nil {
		return "", err
	}
	exec, err := lastExecution(a.db)
	if err != nil {
		return "", err
	}
	if !r.Verification.Passed || r.Task != a.task.ID || r.Execution.WorkspaceID != a.task.Workspace ||
		r.Execution.RequestID != exec.RequestID || r.Verification.SourceHash != a.task.Hash ||
		r.Execution.StdinHash != exec.StdinHash || r.Verification.SQLHash != exec.StdinHash {
		return "", fmt.Errorf("delivery report identity mismatch")
	}
	if err := migration.CheckDigests(filepath.Join(a.dir, "source.db"), filepath.Join(dir, "migrated.db"), filepath.Join(dir, "migrate.sql"), r.Verification); err != nil {
		return "", err
	}
	return file, nil
}

// VerifyTask checks the sealed artifacts against the local execution ledger.
// It requires neither sandboxd nor a configured model.
func VerifyTask(dir string) (migration.Verification, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return migration.Verification{}, err
	}
	db, err := sql.Open("sqlite", state.URI(filepath.Join(dir, "agent.db"), "mode=ro"))
	if err != nil {
		return migration.Verification{}, err
	}
	defer db.Close()
	t, err := readTask(db, filepath.Base(dir))
	if err != nil {
		return migration.Verification{}, err
	}
	a := runner{dir: dir, db: db, task: t}
	reportPath, err := a.checkPublished()
	if err != nil {
		return migration.Verification{}, err
	}
	exec, err := lastExecution(db)
	if err != nil {
		return migration.Verification{}, err
	}
	delivery := filepath.Dir(reportPath)
	return migration.Verify(filepath.Join(dir, "source.db"), filepath.Join(delivery, "migrated.db"),
		filepath.Join(delivery, "migrate.sql"), t.Hash, exec.StdinHash)
}
