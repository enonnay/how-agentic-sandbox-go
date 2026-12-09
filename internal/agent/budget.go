package agent

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

const DefaultMaxCalls = 8
const DefaultDeadline = 600 * time.Second

type stopReason string

func (r stopReason) Error() string { return string(r) }

const (
	budgetExhausted     stopReason = "budget_exhausted"
	deadlineExceeded    stopReason = "deadline_exceeded"
	legacyBudget        stopReason = "legacy_budget_unknown"
	unknownExecution    stopReason = "interrupted_unknown"
	unobservedExecution stopReason = "execution_unobserved"
	staleDelivery       stopReason = "stale_after_verification"
)

type budget struct {
	MaxCalls   int        `json:"max_calls"`
	CallsUsed  int        `json:"calls_used"`
	DeadlineAt *time.Time `json:"deadline_at"`
	Legacy     bool       `json:"historical_count_incomplete"`
}

func readBudget(db *sql.DB, taskID string) (budget, error) {
	var b budget
	var deadline sql.NullInt64
	err := db.QueryRow("SELECT max_calls,calls_used,deadline_at,legacy FROM budget WHERE task_id=?", taskID).
		Scan(&b.MaxCalls, &b.CallsUsed, &deadline, &b.Legacy)
	if deadline.Valid {
		d := time.UnixMilli(deadline.Int64).UTC()
		b.DeadlineAt = &d
	}
	return b, err
}

func (b budget) checkDeadline(now time.Time) error {
	if b.DeadlineAt != nil && !now.Before(*b.DeadlineAt) {
		return deadlineExceeded
	}
	return nil
}

// reserveModel commits a spent attempt before returning to the HTTP caller.
func reserveModel(ctx context.Context, db *sql.DB, id string, now time.Time) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var used int
	err = tx.QueryRowContext(ctx, `
 UPDATE budget SET calls_used=calls_used+1 WHERE task_id=? AND legacy=0
 AND deadline_at>? AND calls_used<max_calls AND NOT EXISTS (SELECT 1 FROM pending)
 RETURNING calls_used
`, id, now.UnixMilli()).Scan(&used)
	if err == nil {
		return tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var legacy, pending bool
	var deadline sql.NullInt64
	var calls, maxCalls int
	err = tx.QueryRowContext(ctx, `
 SELECT legacy,deadline_at,calls_used,max_calls,EXISTS(SELECT 1 FROM pending)
 FROM budget WHERE task_id=?
`, id).Scan(&legacy, &deadline, &calls, &maxCalls, &pending)
	switch {
	case err != nil:
		return err
	case pending:
		return errors.New("resolve pending tool before reserving model budget")
	case legacy:
		return legacyBudget
	case deadline.Valid && now.UnixMilli() >= deadline.Int64:
		return deadlineExceeded
	case calls >= maxCalls:
		return budgetExhausted
	default:
		return fmt.Errorf("missing deadline for task %s", id)
	}
}
