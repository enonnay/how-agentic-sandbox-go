package schema

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	_ "modernc.org/sqlite"
)

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(filepath.Join(t.TempDir(), "schema.db")))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestMigrateIsIdempotent(t *testing.T) {
	db := openTestDB(t)
	var applied int
	migrations := []Migration{
		{Version: 1, Name: "create marker", Up: func(_ context.Context, tx *sql.Tx) error {
			applied++
			_, err := tx.Exec("CREATE TABLE marker(value TEXT NOT NULL)")
			return err
		}},
		{Version: 2, Name: "add marker", Up: func(_ context.Context, tx *sql.Tx) error {
			applied++
			_, err := tx.Exec("ALTER TABLE marker ADD COLUMN version INTEGER NOT NULL DEFAULT 2")
			return err
		}},
	}
	if err := Migrate(t.Context(), db, "test", migrations); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(t.Context(), db, "test", migrations); err != nil {
		t.Fatal(err)
	}
	var version, columns int
	if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow("SELECT count(*) FROM pragma_table_info('marker')").Scan(&columns); err != nil {
		t.Fatal(err)
	}
	if version != 2 || columns != 2 || applied != 2 {
		t.Fatalf("version=%d columns=%d applied=%d", version, columns, applied)
	}
}

func TestMigrateUnknownVersionFailsClosed(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec("PRAGMA user_version=99"); err != nil {
		t.Fatal(err)
	}
	err := Migrate(t.Context(), db, "test", []Migration{{Version: 1, Name: "never", Up: func(_ context.Context, tx *sql.Tx) error {
		_, err := tx.Exec("CREATE TABLE should_not_exist(value TEXT)")
		return err
	}}})
	var unknown *UnknownVersionError
	if !errors.As(err, &unknown) || !errors.Is(err, ErrUnknownVersion) || unknown.Version != 99 {
		t.Fatalf("expected unknown version, got %v", err)
	}
	var tables int
	if err := db.QueryRow("SELECT count(*) FROM sqlite_schema WHERE name='should_not_exist'").Scan(&tables); err != nil {
		t.Fatal(err)
	}
	if tables != 0 {
		t.Fatal("unknown schema was modified")
	}
}
