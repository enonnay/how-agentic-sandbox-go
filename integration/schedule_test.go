package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/enonnay/how-agentic-sandbox-go/internal/agent"
	"github.com/enonnay/how-agentic-sandbox-go/internal/migration"
	"github.com/enonnay/how-agentic-sandbox-go/internal/server"
	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

func migrationInput(t *testing.T, id string) state.Input {
	t.Helper()
	i := state.Input{Argv: []string{server.MigrationCommand, id}, Stdin: []byte(migration.FixedSQL)}
	if err := i.Normalize(); err != nil {
		t.Fatal(err)
	}
	return i
}

func verifySnapshot(ctx context.Context, c *agent.Client, r state.Result, source, dir string, script []byte, sourceHash string) (migration.Verification, error) {
	var v migration.Verification
	data, err := c.Backup(ctx, r.WorkspaceID, r.RequestID)
	if err != nil {
		return v, err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return v, err
	}
	db, sqlPath := filepath.Join(dir, "migrated.db"), filepath.Join(dir, "migrate.sql")
	if err := os.WriteFile(db, data, 0600); err != nil {
		return v, err
	}
	if err := os.WriteFile(sqlPath, script, 0600); err != nil {
		return v, err
	}
	return migration.Verify(source, db, sqlPath, sourceHash, r.StdinHash)
}

type scheduledTask struct {
	ID        string       `json:"task_id"`
	Execution state.Result `json:"execution"`
	state.Timing
	Verification   migration.Verification `json:"verification"`
	VerificationMS *int64                 `json:"verification_ms"`
	Error          string                 `json:"error,omitempty"`
}

type scheduledBatch struct {
	Slots           int             `json:"slots"`
	PeakClaimed     int             `json:"peak_claimed"`
	ExecutionWallMS int64           `json:"execution_wall_ms"`
	WallMS          int64           `json:"wall_ms"`
	Submitted       int             `json:"submitted"`
	Passed          int             `json:"passed"`
	Tasks           []scheduledTask `json:"tasks"`
}

func TestSchedulingComparison(t *testing.T) {
	if !*engineTests {
		if _, err := exec.LookPath("sqlite3"); err != nil {
			t.Skip("SQLite CLI unavailable")
		}
	}
	dir := newCase(t, "schedule")
	sourcePath := filepath.Join(dir, "source.db")
	if err := migration.Fixture(sourcePath); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(sourcePath)
	if err != nil {
		t.Fatal(err)
	}
	src := state.Source{Name: "source.db", Data: data, SHA256: state.Digest(data)}
	report := struct {
		Backend    string           `json:"backend"`
		SourceHash string           `json:"source_sha256"`
		SQLHash    string           `json:"sql_sha256"`
		Batches    []scheduledBatch `json:"batches"`
	}{Backend: "component SQLite CLI", SourceHash: src.SHA256, SQLHash: state.Digest([]byte(migration.FixedSQL))}
	if *engineTests {
		report.Backend = "Docker Engine"
	}
	for _, slots := range []int{1, 2} {
		report.Batches = append(report.Batches, runSchedule(t, dir, sourcePath, src, slots))
	}
	b, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "comparison.json"), append(b, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	t.Log(string(b))
	for _, batch := range report.Batches {
		if batch.Submitted != 3 || batch.Passed != 3 || batch.PeakClaimed < 1 || batch.PeakClaimed > batch.Slots {
			t.Errorf("slots=%d peak=%d passed=%d/%d", batch.Slots, batch.PeakClaimed, batch.Passed, batch.Submitted)
		}
		for _, task := range batch.Tasks {
			if task.Verification.Passed && (task.QueueWaitMS == nil || task.SetupMS == nil || task.ExecToCommitMS == nil) {
				t.Errorf("slots=%d task=%s completed without all three timing boundaries", batch.Slots, task.ID)
			}
		}
	}
}

func runSchedule(t *testing.T, root, sourcePath string, src state.Source, slots int) scheduledBatch {
	t.Helper()
	dir := filepath.Join(root, fmt.Sprintf("slots-%d", slots))
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	o := observe(t)
	endpoint, child := service(t, dir, o, "127.0.0.1:0", "ready", false, slots)
	defer child.kill(t)
	c, err := agent.NewClient(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	workspaces := make([]state.Workspace, 3)
	for j := range workspaces {
		workspaces[j], err = c.Create(ctx, src)
		if err != nil {
			t.Fatal(err)
		}
	}
	batch := scheduledBatch{Slots: slots, Submitted: len(workspaces), Tasks: make([]scheduledTask, len(workspaces))}
	start := time.Now()
	for j, w := range workspaces {
		task := &batch.Tasks[j]
		task.ID = fmt.Sprintf("migration-%d", j+1)
		task.Execution, err = c.Submit(ctx, w.ID, task.ID, migrationInput(t, task.ID))
		if err != nil {
			task.Error = err.Error()
		}
	}
	for j, w := range workspaces {
		task := &batch.Tasks[j]
		if task.Error != "" {
			continue
		}
		task.Execution, err = c.Resolve(ctx, w.ID, task.ID, migrationInput(t, task.ID))
		task.Timing = task.Execution.Timing()
		if err != nil {
			task.Error = err.Error()
			continue
		}
		if task.Execution.Status != state.Succeeded {
			task.Error = task.Execution.Status
		}
	}
	batch.ExecutionWallMS = time.Since(start).Milliseconds()
	for j := range batch.Tasks {
		task := &batch.Tasks[j]
		if task.Error != "" {
			continue
		}
		checkStart := time.Now()
		task.Verification, err = verifySnapshot(ctx, c, task.Execution, sourcePath, filepath.Join(dir, task.ID), []byte(migration.FixedSQL), src.SHA256)
		ms := time.Since(checkStart).Milliseconds()
		task.VerificationMS = &ms
		if err != nil {
			task.Error = err.Error()
			continue
		}
		if task.Verification.Passed {
			batch.Passed++
		}
	}
	batch.WallMS = time.Since(start).Milliseconds()
	type event struct {
		at    time.Time
		delta int
	}
	var timeline []event
	for _, task := range batch.Tasks {
		s, e1 := time.Parse(time.RFC3339Nano, task.Execution.ClaimedAt)
		f, e2 := time.Parse(time.RFC3339Nano, task.Execution.FinishedAt)
		if e1 == nil && e2 == nil && f.After(s) {
			timeline = append(timeline, event{s, 1}, event{f, -1})
		}
	}
	sort.Slice(timeline, func(i, j int) bool {
		if timeline[i].at.Equal(timeline[j].at) {
			return timeline[i].delta < timeline[j].delta
		}
		return timeline[i].at.Before(timeline[j].at)
	})
	active := 0
	for _, e := range timeline {
		active += e.delta
		batch.PeakClaimed = max(batch.PeakClaimed, active)
	}
	return batch
}
