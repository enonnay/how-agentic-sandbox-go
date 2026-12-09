package integration

import (
	"context"
	"database/sql"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/enonnay/how-agentic-sandbox-go/internal/agent"
	"github.com/enonnay/how-agentic-sandbox-go/internal/migration"
	"github.com/enonnay/how-agentic-sandbox-go/internal/server"
	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

func alternateIsolationSource(t *testing.T, filename string) state.Source {
	t.Helper()
	if err := migration.Fixture(filename); err != nil {
		t.Fatal(err)
	}
	// The source is uploaded as one file and mounted in a read-only directory.
	db, err := sql.Open("sqlite", state.URI(filename, "mode=rw&_pragma=journal_mode(DELETE)"))
	if err != nil {
		t.Fatal(err)
	}
	_, updateErr := db.Exec("UPDATE tasks SET title='Other fixture' WHERE id=1")
	closeErr := db.Close()
	if updateErr != nil || closeErr != nil {
		t.Fatalf("prepare alternate fixture: update=%v close=%v", updateErr, closeErr)
	}
	data, err := os.ReadFile(filename)
	if err != nil {
		t.Fatal(err)
	}
	return state.Source{Name: "source.db", Data: data, SHA256: state.Digest(data)}
}

func TestAlternateIsolationSourceUsesRollbackJournal(t *testing.T) {
	src := alternateIsolationSource(t, filepath.Join(t.TempDir(), "other.db"))
	// SQLite file format offsets 18 and 19 are the write and read versions.
	// Both must be 1 for a rollback-journal database.
	if len(src.Data) < 20 || src.Data[18] != 1 || src.Data[19] != 1 {
		t.Fatal("alternate isolation source requires WAL sidecars on read-only media")
	}
}

func TestDockerIsolationAndBackup(t *testing.T) {
	if !*engineTests {
		t.Skip("requires -docker and a local Linux Engine")
	}
	dir := newCase(t, "docker-isolation")
	o := observe(t)
	endpoint, _ := service(t, dir, o, "127.0.0.1:0", "ready", false)
	c, err := agent.NewClient(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	sourcePath := filepath.Join(dir, "source.db")
	if err := migration.Fixture(sourcePath); err != nil {
		t.Fatal(err)
	}
	source, err := os.ReadFile(sourcePath)
	if err != nil {
		t.Fatal(err)
	}
	src := state.Source{Name: "source.db", Data: source, SHA256: state.Digest(source)}
	one, err := c.Create(ctx, src)
	if err != nil {
		t.Fatal(err)
	}
	two, err := c.Create(ctx, alternateIsolationSource(t, filepath.Join(dir, "other.db")))
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		w     state.Workspace
		title string
	}{
		{one, "Synthetic task 01"}, {two, "Other fixture"},
	} {
		since := time.Now().Add(-time.Second)
		arg := `set -eu
test "$(id -u)" = 10001
test ! -e marker
printf '%s' own > marker
awk '$5 == "/source" && $6 ~ /^ro(,|$)/ { found=1 } END { exit !found }' /proc/self/mountinfo
if touch /source/write-test 2>/dev/null; then exit 91; fi
sqlite3 -readonly /source/source.db "SELECT title FROM tasks WHERE id=1"
sha256sum /source/source.db
printf '%s\n' stderr-marker >&2
`
		input := state.Input{Argv: []string{"/bin/sh", "-c", arg}}
		if err := input.Normalize(); err != nil {
			t.Fatal(err)
		}
		r, err := c.Resolve(ctx, item.w.ID, "shared-id", input)
		if err != nil || r.Status != state.Succeeded || r.ExitCode == nil || *r.ExitCode != 0 ||
			!r.OutputComplete || strings.TrimSpace(r.Stdout) != item.title+"\n"+item.w.SourceHash+"  /source/source.db" || strings.TrimSpace(r.Stderr) != "stderr-marker" {
			t.Fatalf("isolation: %+v %v", r, err)
		}
		again, err := c.Submit(ctx, item.w.ID, "shared-id", input)
		if err != nil || again.Status != state.Succeeded || again.ExecID != r.ExecID {
			t.Fatalf("repeat: %+v %v", again, err)
		}
		if _, count := dispatchCount(t, o, r, since); count != 1 {
			t.Fatalf("Docker starts: %d", count)
		}
	}
	if _, err := c.Backup(ctx, two.ID, "foreign-request"); err == nil {
		t.Fatal("cross-workspace lookup found an attempt")
	}
	id := "migration-verify"
	input := state.Input{Argv: []string{server.MigrationCommand, id}, Stdin: []byte(migration.FixedSQL)}
	if err := input.Normalize(); err != nil {
		t.Fatal(err)
	}
	r, err := c.Resolve(ctx, one.ID, id, input)
	if err != nil || r.Status != state.Succeeded {
		t.Fatalf("%+v %v", r, err)
	}
	if _, err := c.Backup(ctx, two.ID, id); err == nil {
		t.Fatal("cross-workspace backup succeeded")
	}
	backup, err := c.Backup(ctx, one.ID, id)
	if err != nil {
		t.Fatal(err)
	}
	target, sqlPath := filepath.Join(dir, "migrated.db"), filepath.Join(dir, "migrate.sql")
	if err := os.WriteFile(target, backup, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sqlPath, input.Stdin, 0600); err != nil {
		t.Fatal(err)
	}
	result, err := migration.Verify(sourcePath, target, sqlPath, src.SHA256, state.Digest(input.Stdin))
	if err != nil || !result.Passed {
		t.Fatalf("%+v %v", result, err)
	}
	for _, ws := range []state.Workspace{one, two} {
		req, err := http.NewRequestWithContext(ctx, "DELETE", endpoint+"/v1/workspaces/"+ws.ID, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 204 {
			t.Fatalf("cleanup status: %d", resp.StatusCode)
		}
	}
}
