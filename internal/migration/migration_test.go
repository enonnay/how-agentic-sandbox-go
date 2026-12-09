package migration

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

func TestBackupCommittedWALAndVerifier(t *testing.T) {
	dir := t.TempDir()
	source, candidate, delivery, sqlPath := filepath.Join(dir, "source.db"), filepath.Join(dir, "candidate.db"), filepath.Join(dir, "migrated.db"), filepath.Join(dir, "migrate.sql")
	if err := Fixture(source); err != nil {
		t.Fatal(err)
	}
	contents, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(candidate, contents, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sqlPath, []byte(FixedSQL), 0600); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", state.URI(candidate, "_pragma=journal_mode(WAL)&_pragma=wal_autocheckpoint(0)"))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	defer db.Close()
	if _, err := db.Exec(FixedSQL); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(candidate + "-wal")
	if err != nil || info.Size() <= 32 {
		t.Fatalf("expected WAL frames: %v", err)
	}
	originalMain, err := readOnly(candidate)
	if err != nil {
		t.Fatal(err)
	}
	var version int
	err = originalMain.QueryRow("PRAGMA user_version").Scan(&version)
	originalMain.Close()
	if err != nil || version != 1 {
		t.Fatalf("main file already contains migration: version %d, %v", version, err)
	}
	if err := Backup(t.Context(), candidate, delivery); err != nil {
		t.Fatal(err)
	}
	v, err := Verify(source, delivery, sqlPath, state.Digest(contents), state.Digest([]byte(FixedSQL)))
	if err != nil || !v.Passed || v.Rows != 10 || v.States != 4 {
		t.Fatalf("%+v %v", v, err)
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Stat(delivery + suffix); !os.IsNotExist(err) {
			t.Fatalf("delivery contains %s: %v", suffix, err)
		}
	}
	copyfile := filepath.Join(dir, "verify-fk.db")
	if err := Backup(t.Context(), delivery, copyfile); err != nil {
		t.Fatal(err)
	}
	check, err := sql.Open("sqlite", state.URI(copyfile, "_pragma=foreign_keys(1)"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := check.Exec("UPDATE tasks SET status_id=-1 WHERE id=1"); err == nil {
		t.Fatal("invalid foreign key accepted")
	}
	if _, err := check.Exec("DELETE FROM tasks WHERE id=8"); err != nil {
		t.Fatal(err)
	}
	if err := check.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Verify(source, copyfile, sqlPath, v.SourceHash, v.SQLHash); err == nil {
		t.Fatal("missing row accepted")
	}
	if err := CheckDigests(source, copyfile, sqlPath, v); err == nil {
		t.Fatal("changed database accepted")
	}
	if err := os.WriteFile(sqlPath, []byte(FixedSQL+"\n-- edited"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := CheckDigests(source, delivery, sqlPath, v); err == nil {
		t.Fatal("changed SQL accepted")
	}
}
