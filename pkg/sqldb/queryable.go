package sqldb

import (
	"context"
	"database/sql"
)

// Queryable represents a database, connection, or transaction.
// For schema reads, pass the active *sql.Tx or a value implementing
// BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error), such as *sql.DB or an idle *sql.Conn.
type Queryable interface {
	ExecContext(context.Context, string, ...interface{}) (sql.Result, error)
	PrepareContext(context.Context, string) (*sql.Stmt, error)
	QueryContext(context.Context, string, ...interface{}) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...interface{}) *sql.Row
}
