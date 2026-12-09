package agent

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/enonnay/how-agentic-sandbox-go/internal/migration"
	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

var snapshotFiles = []struct {
	name  string
	limit int64
}{
	{"migrate.sql", state.MaxInput},
	{"migrated.db", state.MaxBackup},
}

type artifactCheck struct {
	migration.Verification
	CheckedAt string `json:"checked_at"`
	Detail    string `json:"detail,omitempty"`
}

type handoffReport struct {
	Task         string            `json:"task_id"`
	Reason       stopReason        `json:"reason"`
	Detail       string            `json:"detail"`
	Workspace    string            `json:"workspace_id"`
	Request      string            `json:"request_id,omitempty"`
	LastKnown    state.Result      `json:"last_known"`
	Budget       budget            `json:"budget"`
	Artifacts    map[string]string `json:"artifact_sha256"`
	SourceHash   string            `json:"source_sha256,omitempty"`
	Candidate    string            `json:"candidate,omitempty"`
	Verification string            `json:"verification"`
	Check        *artifactCheck    `json:"check,omitempty"`
	ArchiveError string            `json:"archive_error,omitempty"`
	Next         string            `json:"next_step"`
	ElapsedMS    *int64            `json:"execution_ms"`
	GeneratedAt  string            `json:"generated_at"`
}

func readArtifact(file string, max int64) ([]byte, error) {
	info, err := os.Lstat(file)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > max {
		return nil, fmt.Errorf("invalid artifact: %s", filepath.Base(file))
	}
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, max+1))
	if int64(len(b)) > max {
		return nil, errors.New("artifact size limit exceeded")
	}
	return b, err
}

// sealDraft snapshots the successful attempt through the normal safe export.
// An existing snapshot is kept so later handoffs can detect edits.
func (a *runner) sealDraft(ctx context.Context, r state.Result) (string, error) {
	if r.Status != state.Succeeded || !state.ValidID(r.RequestID) {
		return "", errors.New("a known successful attempt is required for export")
	}
	root := filepath.Join(a.dir, "draft")
	final := filepath.Join(root, r.RequestID)
	if info, err := os.Lstat(final); err == nil {
		if !info.IsDir() {
			return "", errors.New("draft path is not a directory")
		}
		return final, nil
	} else if !os.IsNotExist(err) {
		return "", err
	}
	script, err := readArtifact(filepath.Join(a.dir, "attempts", r.RequestID, "migrate.sql"), state.MaxInput)
	if err != nil {
		return "", err
	}
	if state.Digest(script) != r.StdinHash {
		return "", errors.New("attempt SQL differs from accepted input")
	}
	data, err := a.client.Backup(ctx, r.WorkspaceID, r.RequestID)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return "", err
	}
	stage, err := os.MkdirTemp(root, ".snapshot-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(stage)
	if err := atomicWrite(filepath.Join(stage, "migrated.db"), data); err != nil {
		return "", err
	}
	if err := atomicWrite(filepath.Join(stage, "migrate.sql"), script); err != nil {
		return "", err
	}
	if err := os.Rename(stage, final); err != nil {
		return "", err
	}
	return final, nil
}

func inspectionStatus(hasArtifact bool, dbHash, sqlHash, sourceHash string, check *artifactCheck) string {
	switch {
	case check != nil && (check.DatabaseHash != dbHash || check.SQLHash != sqlHash || check.SourceHash != sourceHash):
		return "stale_after_verification"
	case !hasArtifact:
		return "no_artifact"
	case check == nil:
		return "not_verified"
	case !check.Passed:
		return "verification_failed"
	default:
		return "verified"
	}
}

func (a *runner) stop(ctx context.Context, reason stopReason, detail string, p *pending, r state.Result) (string, error) {
	var archiveErr error
	if p == nil && r.Status == "" {
		var err error
		r, err = lastExecution(a.db)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			archiveErr = err
		}
	}
	out := handoffReport{Task: a.task.ID, Workspace: a.task.Workspace, Request: r.RequestID, LastKnown: r, Reason: reason, Detail: detail,
		Budget: a.budget, Artifacts: map[string]string{}, ElapsedMS: r.Timing().ExecToCommitMS, GeneratedAt: state.Now()}
	if p != nil {
		out.Request = p.Request
	}
	if out.LastKnown.Status == "" {
		out.LastKnown.Status = "unobserved"
	}
	switch reason {
	case deadlineExceeded, budgetExhausted:
		out.Next = "Review retained files offline. Start a new task to use a new budget."
	case legacyBudget:
		out.Next = "Review the v0.1 ledger. Start a new task for additional model requests."
	case staleDelivery:
		out.Next = "Compare the retained files to the verification digests and recheck any changed artifact."
	default:
		out.Next = "Inspect the original sandbox request and candidate before restarting work."
	}

	if data, err := readArtifact(filepath.Join(a.dir, "source.db"), state.MaxSource); err == nil {
		out.SourceHash = state.Digest(data)
	}
	draft := ""
	if reason == staleDelivery {
		draft = filepath.Join(a.dir, "delivery")
		if report, err := ReadReport(filepath.Join(draft, "report.json")); err == nil {
			out.Check = &artifactCheck{Verification: report.Verification, CheckedAt: report.VerifiedAt}
		}
	} else if r.Status == state.Succeeded && p == nil {
		archive, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		draft, archiveErr = a.sealDraft(archive, r)
		cancel()
		if draft != "" {
			if b, err := readArtifact(filepath.Join(draft, "check.json"), 64<<10); err == nil {
				var check artifactCheck
				if err := json.Unmarshal(b, &check); err == nil {
					out.Check = &check
				}
			}
		}
	}
	if archiveErr != nil {
		out.ArchiveError = archiveErr.Error()
	}
	addArtifact := func(path string, limit int64) string {
		b, err := readArtifact(path, limit)
		if err != nil {
			return ""
		}
		rel, err := filepath.Rel(a.dir, path)
		if err != nil {
			return ""
		}
		hash := state.Digest(b)
		out.Artifacts[filepath.ToSlash(rel)] = hash
		return hash
	}
	var dbHash, sqlHash string
	if draft != "" {
		sqlHash = addArtifact(filepath.Join(draft, "migrate.sql"), state.MaxInput)
		dbHash = addArtifact(filepath.Join(draft, "migrated.db"), state.MaxBackup)
	}
	if state.ValidID(out.Request) {
		if sqlHash == "" {
			addArtifact(filepath.Join(a.dir, "attempts", out.Request, "migrate.sql"), state.MaxInput)
		}
		if dbHash == "" {
			out.Candidate = "workspace:/attempts/" + out.Request + "/candidate.db (unconfirmed local copy)"
		}
	}
	out.Verification = inspectionStatus(len(out.Artifacts) > 0, dbHash, sqlHash, out.SourceHash, out.Check)
	path := filepath.Join(a.dir, "handoff.json")
	if err := jsonFile(path, out); err != nil {
		return "", errors.Join(ErrHandoff, reason, err)
	}
	return path, errors.Join(ErrHandoff, reason)
}
