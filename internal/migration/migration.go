package migration

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
)

//go:embed migrate.sql
var FixedSQL string

type Task struct {
	ID                       int64
	Title, Status, CreatedAt string
}

type StatusCount struct {
	Text  string `json:"status_text"`
	Count int    `json:"count"`
}

type Verification struct {
	Passed       bool   `json:"passed"`
	Rows         int    `json:"rows"`
	States       int    `json:"states"`
	SourceHash   string `json:"source_sha256"`
	DatabaseHash string `json:"database_sha256"`
	SQLHash      string `json:"sql_sha256"`
}

func Fixture(filename string) error {
	file, err := os.OpenFile(filename, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	db, err := sql.Open("sqlite", state.URI(filename, "mode=rw"))
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`CREATE TABLE tasks(id INTEGER PRIMARY KEY,title TEXT NOT NULL,status_text TEXT NOT NULL,created_at TEXT NOT NULL); PRAGMA user_version=1;`); err != nil {
		return err
	}
	for i, status := range []string{"todo", "TODO", " todo ", "in_progress", "in-progress", " IN-PROGRESS ", "done", "DONE", "blocked", " BLOCKED "} {
		id := i + 1
		if _, err := tx.Exec("INSERT INTO tasks VALUES(?,?,?,?)", id, fmt.Sprintf("Synthetic task %02d", id), status, fmt.Sprintf("2025-01-%02dT00:00:00Z", id)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func readOnly(filename string) (*sql.DB, error) {
	return sql.Open("sqlite", state.URI(filename, "mode=ro&immutable=1"))
}

func Probe(filename string) ([]StatusCount, error) {
	db, err := readOnly(filename)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rows, err := db.Query("SELECT status_text,count(*) FROM tasks GROUP BY status_text ORDER BY status_text LIMIT 32")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var counts []StatusCount
	for rows.Next() {
		var item StatusCount
		if err := rows.Scan(&item.Text, &item.Count); err != nil {
			return nil, err
		}
		counts = append(counts, item)
	}
	return counts, rows.Err()
}

// Backup copies an SQLite snapshot with any committed WAL frames into a single file.
// The caller owns source and destination paths and excludes application writes.
func Backup(ctx context.Context, source, dest string) error {
	f, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	src, err := sql.Open("sqlite", state.URI(source, "mode=rw"))
	if err != nil {
		return err
	}
	defer src.Close()
	conn, err := src.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	err = conn.Raw(func(d any) error {
		// Implemented by modernc SQLite's underlying connection.
		return onlineCopy(d, dest)
	})
	if err != nil {
		return err
	}
	target, err := sql.Open("sqlite", state.URI(dest, "mode=rw"))
	if err != nil {
		return err
	}
	defer target.Close()
	var mode string
	if err := target.QueryRowContext(ctx, "PRAGMA journal_mode=DELETE").Scan(&mode); err != nil {
		return err
	}
	if mode != "delete" {
		return fmt.Errorf("backup journal mode is %q", mode)
	}
	return nil
}

type columns struct {
	Name, Type  string
	NotNull, PK int
}

func checkColumns(db *sql.DB, table string, want []columns) error {
	rows, err := db.Query("SELECT name,type,\"notnull\",pk,hidden FROM pragma_table_xinfo(?) ORDER BY cid", table)
	if err != nil {
		return err
	}
	defer rows.Close()
	var actual []columns
	for rows.Next() {
		var col columns
		var hidden int
		if err := rows.Scan(&col.Name, &col.Type, &col.NotNull, &col.PK, &hidden); err != nil {
			return err
		}
		if hidden != 0 {
			return fmt.Errorf("%s has hidden column %s", table, col.Name)
		}
		actual = append(actual, col)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !slices.Equal(actual, want) {
		return fmt.Errorf("%s columns differ: %v", table, actual)
	}
	return nil
}

func readTasks(db *sql.DB, query string) ([]Task, error) {
	rows, err := db.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tasks []Task
	for rows.Next() {
		var task Task
		if err := rows.Scan(&task.ID, &task.Title, &task.Status, &task.CreatedAt); err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}

func hashes(source, target, sqlPath string) (Verification, error) {
	result := Verification{}
	for _, item := range []struct {
		path    string
		hash    *string
		maximum int64
	}{
		{source, &result.SourceHash, state.MaxSource}, {target, &result.DatabaseHash, state.MaxBackup}, {sqlPath, &result.SQLHash, state.MaxInput},
	} {
		info, err := os.Lstat(item.path)
		if err != nil {
			return result, err
		}
		if !info.Mode().IsRegular() || info.Size() > item.maximum {
			return result, fmt.Errorf("invalid artifact %s", item.path)
		}
		contents, err := os.ReadFile(item.path)
		if err != nil {
			return result, err
		}
		*item.hash = state.Digest(contents)
	}
	return result, nil
}

func CheckDigests(source, target, sqlPath string, expected Verification) error {
	a, err := hashes(source, target, sqlPath)
	if err != nil {
		return err
	}
	if a.SourceHash != expected.SourceHash || a.DatabaseHash != expected.DatabaseHash || a.SQLHash != expected.SQLHash {
		return errors.New("artifact digest mismatch")
	}
	return nil
}

func Verify(source, target, sqlPath, sourceHash, sqlHash string) (Verification, error) {
	v, err := hashes(source, target, sqlPath)
	if err != nil {
		return v, err
	}
	if v.SourceHash != sourceHash || v.SQLHash != sqlHash {
		return v, errors.New("source or accepted SQL digest mismatch")
	}
	src, err := readOnly(source)
	if err != nil {
		return v, err
	}
	defer src.Close()
	db, err := readOnly(target)
	if err != nil {
		return v, err
	}
	defer db.Close()
	var version int
	if err := src.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 1 {
		return v, fmt.Errorf("source user_version=%d: %v", version, err)
	}
	if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 2 {
		return v, fmt.Errorf("target user_version=%d: %v", version, err)
	}
	var integrity string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&integrity); err != nil || integrity != "ok" {
		return v, fmt.Errorf("integrity_check: %q %v", integrity, err)
	}
	for _, check := range []struct {
		query, description string
		want               int
	}{
		{`SELECT count(*) FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' AND type IN ('table','trigger','view')`, "target schema objects", 2},
		{`SELECT count(*) FROM pragma_foreign_key_list('tasks')`, "foreign key count", 1},
		{`SELECT count(*) FROM pragma_foreign_key_list('tasks') WHERE "table"='statuses' AND "from"='status_id' AND "to"='id'`, "status foreign key", 1},
		{`SELECT count(*) FROM pragma_foreign_key_check`, "foreign key violations", 0},
		{`SELECT count(*) FROM pragma_index_list('statuses') i WHERE i."unique"=1 AND i.partial=0
    AND (SELECT count(*) FROM pragma_index_info(i.name))=1
    AND EXISTS(SELECT 1 FROM pragma_index_info(i.name) WHERE name='code')`, "unique status code constraints", 1},
	} {
		var got int
		if err := db.QueryRow(check.query).Scan(&got); err != nil || got != check.want {
			return v, fmt.Errorf("%s: got %d, want %d (%v)", check.description, got, check.want, err)
		}
	}
	if err := checkColumns(db, "statuses", []columns{{"id", "INTEGER", 0, 1}, {"code", "TEXT", 1, 0}}); err != nil {
		return v, err
	}
	if err := checkColumns(db, "tasks", []columns{{"id", "INTEGER", 0, 1}, {"title", "TEXT", 1, 0}, {"status_id", "INTEGER", 1, 0}, {"created_at", "TEXT", 1, 0}}); err != nil {
		return v, err
	}
	expected, err := readTasks(src, "SELECT id,title,status_text,created_at FROM tasks ORDER BY id")
	if err != nil {
		return v, err
	}
	codes := map[string]struct{}{}
	for n, task := range expected {
		for _, c := range task.Status {
			if c > 127 {
				return v, fmt.Errorf("non-ASCII source status at ID %d", task.ID)
			}
		}
		code := strings.ReplaceAll(strings.ToLower(strings.Trim(task.Status, " ")), "-", "_")
		if code == "" {
			return v, fmt.Errorf("empty source status at ID %d", task.ID)
		}
		expected[n].Status = code
		codes[code] = struct{}{}
	}
	actual, err := readTasks(db, "SELECT tasks.id,title,code,created_at FROM tasks JOIN statuses ON statuses.id=tasks.status_id ORDER BY tasks.id")
	if err != nil {
		return v, err
	}
	if len(actual) != len(expected) {
		return v, fmt.Errorf("task count: got %d, want %d", len(actual), len(expected))
	}
	for n, want := range expected {
		if actual[n] != want {
			return v, fmt.Errorf("task mapping mismatch at ID %d", want.ID)
		}
	}
	var count int
	if err := db.QueryRow("SELECT count(*) FROM statuses").Scan(&count); err != nil {
		return v, err
	}
	if count != len(codes) {
		return v, fmt.Errorf("status count: got %d, want %d", count, len(codes))
	}
	if err := CheckDigests(source, target, sqlPath, v); err != nil {
		return v, err
	}
	v.Passed, v.Rows, v.States = true, len(actual), count
	return v, nil
}
