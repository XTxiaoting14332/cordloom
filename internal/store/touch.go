package store

import (
	"context"
	"database/sql"

	"cordloom/internal/activity"
)

// touch.go — every persisted write marks business activity for the
// auto-update idle gate. Reads pass through untouched: queries must never
// block an update. Writes inside transactions are covered by touchTx.

// touchDB wraps *sql.DB. ExecContext is the single funnel for every
// non-transactional write in this package.
type touchDB struct {
	*sql.DB
}

func (d *touchDB) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	activity.Touch()
	return d.DB.ExecContext(ctx, query, args...)
}

func (d *touchDB) BeginTx(ctx context.Context, opts *sql.TxOptions) (*touchTx, error) {
	tx, err := d.DB.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &touchTx{Tx: tx}, nil
}

// touchTx wraps *sql.Tx so writes inside a transaction also mark activity.
type touchTx struct {
	*sql.Tx
}

func (t *touchTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	activity.Touch()
	return t.Tx.ExecContext(ctx, query, args...)
}

// sqlTx is the subset of *sql.Tx / *touchTx used by transaction helpers, so
// guarded multi-statement writes keep their touch coverage.
type sqlTx interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}
