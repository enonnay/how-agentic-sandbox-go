package schema

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// ErrUnknownVersion is returned when a database was written by a newer
// binary. The caller must not continue with a partially understood schema.
var ErrUnknownVersion = errors.New("unknown database schema version")

// UnknownVersionError includes the database name and the version that was
// found while retaining errors.Is(err, ErrUnknownVersion) compatibility.
type UnknownVersionError struct {
	Database string
	Version  int
	Latest   int
}

func (e *UnknownVersionError) Error() string {
	return fmt.Sprintf("%s has schema version %d; latest supported version is %d", e.Database, e.Version, e.Latest)
}

func (e *UnknownVersionError) Unwrap() error { return ErrUnknownVersion }

// Migration is one forward-only, transactional schema change. Versions must
// be contiguous and start at one. A migration must not commit or close tx.
type Migration struct {
	Version int
	Name    string
	Up      func(context.Context, *sql.Tx) error
}

// Migrate applies every migration after PRAGMA user_version in one SQLite
// transaction. A version at the current head is a no-op, so callers can run
// this on every startup without special first-run logic.
//
// Version zero is the legacy/unversioned schema. Its version-one migration is
// therefore responsible for both creating a fresh database and upgrading the
// pre-framework schema in place with CREATE TABLE IF NOT EXISTS / ALTER TABLE
// operations as appropriate.
func Migrate(ctx context.Context, db *sql.DB, database string, migrations []Migration) error {
	if db == nil {
		return errors.New("schema migration requires a database")
	}
	if err := validate(migrations); err != nil {
		return err
	}
	latest := len(migrations)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var current int
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&current); err != nil {
		return fmt.Errorf("read %s schema version: %w", database, err)
	}
	if current < 0 || current > latest {
		return &UnknownVersionError{Database: database, Version: current, Latest: latest}
	}
	for version := current + 1; version <= latest; version++ {
		migration := migrations[version-1]
		if err := migration.Up(ctx, tx); err != nil {
			name := migration.Name
			if name == "" {
				name = fmt.Sprintf("v%d", migration.Version)
			}
			return fmt.Errorf("apply %s schema migration %s: %w", database, name, err)
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", version)); err != nil {
			return fmt.Errorf("record %s schema version %d: %w", database, version, err)
		}
	}
	return tx.Commit()
}

func validate(migrations []Migration) error {
	for i, migration := range migrations {
		want := i + 1
		if migration.Version != want {
			return fmt.Errorf("schema migrations must be contiguous: got version %d at position %d, want %d", migration.Version, i, want)
		}
		if migration.Up == nil {
			return fmt.Errorf("schema migration %d has no apply function", want)
		}
	}
	return nil
}
