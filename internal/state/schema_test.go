package state

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/enonnay/how-agentic-sandbox-go/internal/schema"
)

func TestSandboxSchemaUpgradesLegacyAndIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sandbox.db")
	db, err := OpenDB(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
 CREATE TABLE workspaces(id TEXT PRIMARY KEY, state TEXT NOT NULL, source_hash TEXT NOT NULL);
 CREATE TABLE executions(
  workspace TEXT NOT NULL REFERENCES workspaces(id), request TEXT NOT NULL,
  payload_hash TEXT NOT NULL, stdin_hash TEXT NOT NULL, input BLOB NOT NULL,
  status TEXT NOT NULL, accepted TEXT NOT NULL, claimed TEXT NOT NULL DEFAULT '',
  exec_id TEXT NOT NULL DEFAULT '', started TEXT NOT NULL DEFAULT '', terminal BLOB,
  PRIMARY KEY(workspace, request)
 );
 INSERT INTO workspaces VALUES('legacy-ws','ready','source');
 PRAGMA user_version=0;
 `); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	store, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	var version, rows int
	if err := store.db.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
		store.Close()
		t.Fatal(err)
	}
	if err := store.db.QueryRow("SELECT count(*) FROM workspaces WHERE id='legacy-ws'").Scan(&rows); err != nil {
		store.Close()
		t.Fatal(err)
	}
	if version != 1 || rows != 1 {
		store.Close()
		t.Fatalf("version=%d rows=%d", version, rows)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if err := second.db.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 1 {
		t.Fatalf("second open reset schema version to %d", version)
	}
}

func TestSandboxSchemaUnknownVersionFailsClosed(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDB(filepath.Join(dir, "sandbox.db"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("PRAGMA user_version=99"); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = Open(dir)
	var unknown *schema.UnknownVersionError
	if !errors.As(err, &unknown) || !errors.Is(err, schema.ErrUnknownVersion) || unknown.Version != 99 {
		t.Fatalf("expected unknown sandbox schema version, got %v", err)
	}
}
