package migration

import (
	"errors"

	"github.com/enonnay/how-agentic-sandbox-go/internal/state"
	"modernc.org/sqlite"
)

func onlineCopy(driver any, dest string) error {
	conn, ok := driver.(interface {
		NewBackup(string) (*sqlite.Backup, error)
	})
	if !ok {
		return errors.New("SQLite driver does not expose online backup")
	}
	backup, err := conn.NewBackup(state.URI(dest, "mode=rw"))
	if err != nil {
		return err
	}
	_, stepErr := backup.Step(-1)
	return errors.Join(stepErr, backup.Finish())
}
