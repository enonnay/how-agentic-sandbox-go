package agent

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/enonnay/how-agentic-sandbox-go/internal/migration"
	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

type Report struct {
	Task           string       `json:"task_id"`
	Mode           string       `json:"mode"`
	Execution      state.Result `json:"execution"`
	AgentResumedAt string       `json:"agent_resumed_at,omitempty"`
	VerifiedAt     string       `json:"verified_at"`
	ToTerminalMS   *int64       `json:"start_observation_to_terminal_commit_ms"`
	state.Timing
	Verification migration.Verification `json:"verification"`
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
	draft, err := a.sealDraft(ctx, r)
	if err != nil {
		return "", v, err
	}
	source := filepath.Join(a.dir, "source.db")
	v, verifyErr := migration.Verify(source, filepath.Join(draft, "migrated.db"), filepath.Join(draft, "migrate.sql"), a.task.Hash, r.StdinHash)
	check := artifactCheck{Verification: v, CheckedAt: state.Now()}
	if verifyErr != nil {
		check.Detail = verifyErr.Error()
	}
	if v.DatabaseHash != "" && v.SQLHash != "" {
		if err := jsonFile(filepath.Join(draft, "check.json"), check); err != nil {
			return "", v, err
		}
	}
	if verifyErr != nil {
		return "", v, verifyErr
	}
	stage, err := os.MkdirTemp(a.dir, ".delivery-")
	if err != nil {
		return "", v, err
	}
	defer os.RemoveAll(stage)
	target, sqlPath := filepath.Join(stage, "migrated.db"), filepath.Join(stage, "migrate.sql")
	for _, f := range snapshotFiles {
		data, err := readArtifact(filepath.Join(draft, f.name), f.limit)
		if err != nil {
			return "", v, err
		}
		if err := atomicWrite(filepath.Join(stage, f.name), data); err != nil {
			return "", v, err
		}
	}
	timing := r.Timing()
	report := Report{Task: a.task.ID, Mode: a.task.Mode, Execution: r, AgentResumedAt: a.task.ResumedAt, VerifiedAt: check.CheckedAt,
		Verification: v, Timing: timing, ToTerminalMS: timing.ExecToCommitMS}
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
		return "", errors.Join(staleDelivery, err)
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
