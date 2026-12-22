package agent

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/enonnay/how-agentic-sandbox-go/internal/schema"
	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

func TestAgentSchemaUpgradesLegacyAndIsIdempotent(t *testing.T) {
	db, err := state.OpenDB(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`
 CREATE TABLE task(id TEXT PRIMARY KEY,workspace TEXT,source_hash TEXT,mode TEXT,endpoint TEXT,resumed TEXT);
 CREATE TABLE messages(seq INTEGER PRIMARY KEY,body BLOB);
 INSERT INTO task VALUES('legacy','ws','hash','model','http://127.0.0.1:1','');
 INSERT INTO messages(body) VALUES('{"role":"assistant"}');
 `); err != nil {
		t.Fatal(err)
	}
	if err := initLedger(db); err != nil {
		t.Fatal(err)
	}
	if err := initLedger(db); err != nil {
		t.Fatal(err)
	}
	var version, budgets int
	if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow("SELECT count(*) FROM budget").Scan(&budgets); err != nil {
		t.Fatal(err)
	}
	if version != 1 || budgets != 1 {
		t.Fatalf("version=%d budgets=%d", version, budgets)
	}
}

func TestAgentSchemaUnknownVersionFailsClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent.db")
	db, err := state.OpenDB(path)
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
	db, err = state.OpenDB(path)
	if err != nil {
		t.Fatal(err)
	}
	err = initLedger(db)
	_ = db.Close()
	var unknown *schema.UnknownVersionError
	if !errors.As(err, &unknown) || !errors.Is(err, schema.ErrUnknownVersion) || unknown.Version != 99 {
		t.Fatalf("expected unknown agent schema version, got %v", err)
	}
}

