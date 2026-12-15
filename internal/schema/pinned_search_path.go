package schema

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/stripe/pg-schema-diff/internal/queries"
)

const (
	// introspectionSearchPath is the search_path that the queries that fetch the schema run with.
	//
	// Postgres decides whether to schema-qualify an object when it deparses an expression, a type, a view, an index,
	// etc., based on the search_path of the session: an object that is visible on the search_path is not qualified. The
	// SQL that is later generated from the fetched schema is executed in other sessions, where the search_path can be
	// different. Resolving an unqualified name there can then find another object with the same name, e.g., in a schema
	// named after the role that is running the migration, which is on the default search_path ("$user", public).
	//
	// An empty search_path makes every object outside pg_catalog schema-qualified, which is what pg_dump does for the
	// same reason. pg_catalog is always searched implicitly, so objects in it are still not qualified.
	introspectionSearchPath = ""

	// maxPinnedConns is the maximum number of connections used to fetch the schema concurrently.
	maxPinnedConns = 50
)

// pinnedConn is a connection whose search_path is set to introspectionSearchPath.
type pinnedConn struct {
	// db is what queries are executed against
	db queries.DBTX
	// leased is the connection db refers to if it was leased from a pool, in which case it has to be given back.
	// It is nil if db is a connection that was provided by the caller.
	leased *sql.Conn
	// previousSearchPath is the search_path the connection had before it was pinned.
	previousSearchPath string
}

func (c *pinnedConn) pin(ctx context.Context) error {
	// Everything is schema-qualified because the search_path of the connection is not known.
	if err := c.db.QueryRowContext(ctx, "SELECT pg_catalog.current_setting('search_path')").Scan(&c.previousSearchPath); err != nil {
		return fmt.Errorf("reading search_path: %w", err)
	}
	if err := setSearchPath(ctx, c.db, introspectionSearchPath); err != nil {
		return fmt.Errorf("pinning search_path: %w", err)
	}
	return nil
}

func (c *pinnedConn) restore(ctx context.Context) error {
	if err := setSearchPath(ctx, c.db, c.previousSearchPath); err != nil {
		return fmt.Errorf("restoring search_path: %w", err)
	}
	return nil
}

func setSearchPath(ctx context.Context, db queries.DBTX, searchPath string) error {
	var applied string
	return db.QueryRowContext(ctx, "SELECT pg_catalog.set_config('search_path', $1, false)", searchPath).Scan(&applied)
}

// pinnedPool hands out connections whose search_path is pinned, and restores them when it is closed.
//
// The queries that fetch the schema run concurrently over a pool of connections, so setting the search_path of "the
// connection" is not enough: it would only apply to the connection that happened to run the statement. Instead, each
// connection that is used is pinned once, and a query is given exclusive use of one for the duration of the call.
//
// If the database that is passed in is not a *sql.DB, it is treated as a single connection, e.g., a *sql.Conn or a
// *sql.Tx, and queries are serialized over it.
type pinnedPool struct {
	// slots has one element per connection the pool may use. A nil element is a slot whose connection is not open yet.
	// Waiting on a slot (rather than on the underlying pool) means a query never waits for a connection that is held by
	// another query of this pool, so queries cannot deadlock each other if the underlying pool is smaller than the number
	// of slots.
	slots chan *pinnedConn
	// open opens a connection and pins it.
	open func(ctx context.Context) (*pinnedConn, error)

	mu     sync.Mutex
	opened []*pinnedConn
}

func newPinnedPool(db queries.DBTX) *pinnedPool {
	limit := 1
	open := func(ctx context.Context) (*pinnedConn, error) {
		conn := &pinnedConn{db: db}
		if err := conn.pin(ctx); err != nil {
			return nil, err
		}
		return conn, nil
	}

	if pool, ok := db.(*sql.DB); ok {
		limit = maxPinnedConns
		if maxOpen := pool.Stats().MaxOpenConnections; maxOpen > 0 && maxOpen < limit {
			limit = maxOpen
		}
		open = func(ctx context.Context) (*pinnedConn, error) {
			leased, err := pool.Conn(ctx)
			if err != nil {
				return nil, fmt.Errorf("getting connection: %w", err)
			}
			conn := &pinnedConn{db: leased, leased: leased}
			if err := conn.pin(ctx); err != nil {
				// The state of the connection is unknown, so don't give it back to the pool
				discard(leased)
				return nil, err
			}
			return conn, nil
		}
	}

	slots := make(chan *pinnedConn, limit)
	for i := 0; i < limit; i++ {
		slots <- nil
	}
	return &pinnedPool{slots: slots, open: open}
}

func (p *pinnedPool) acquire(ctx context.Context) (*pinnedConn, error) {
	var conn *pinnedConn
	select {
	case conn = <-p.slots:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if conn != nil {
		return conn, nil
	}

	conn, err := p.open(ctx)
	if err != nil {
		p.slots <- nil
		return nil, err
	}
	p.mu.Lock()
	p.opened = append(p.opened, conn)
	p.mu.Unlock()
	return conn, nil
}

func (p *pinnedPool) release(conn *pinnedConn) {
	p.slots <- conn
}

// close restores the search_path of every connection and gives the leased connections back to the underlying pool.
//
// It waits for the queries that are still running to finish. They can outlive the fetch that started them if another
// query of the fetch failed.
func (p *pinnedPool) close(ctx context.Context) error {
	for i := 0; i < cap(p.slots); i++ {
		<-p.slots
	}

	// The context can be what ended the fetch, but the connections must be restored regardless.
	restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()

	p.mu.Lock()
	defer p.mu.Unlock()
	var errs []error
	for _, conn := range p.opened {
		restoreErr := conn.restore(restoreCtx)
		if restoreErr != nil {
			errs = append(errs, restoreErr)
		}
		if conn.leased == nil {
			continue
		}
		if restoreErr != nil {
			// Never give a connection back to the pool with a search_path that was pinned by us
			discard(conn.leased)
			continue
		}
		if err := conn.leased.Close(); err != nil {
			errs = append(errs, fmt.Errorf("giving connection back: %w", err))
		}
	}
	return errors.Join(errs...)
}

// discard closes the connection such that the underlying pool does not reuse it.
func discard(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
}

// runQuery runs a query on a connection with a pinned search_path. The connection is only used by the query until it
// returns, so run has to read all of the rows of the query before it returns, which the generated queries do.
func runQuery[T any](ctx context.Context, p *pinnedPool, run func(*queries.Queries) (T, error)) (T, error) {
	conn, err := p.acquire(ctx)
	if err != nil {
		var zero T
		return zero, fmt.Errorf("acquiring connection with pinned search_path: %w", err)
	}
	defer p.release(conn)
	return run(queries.New(conn.db))
}

// query0 runs a generated query that has no arguments, e.g., query0(ctx, p, (*queries.Queries).GetTables).
func query0[T any](ctx context.Context, p *pinnedPool, query func(*queries.Queries, context.Context) (T, error)) (T, error) {
	return runQuery(ctx, p, func(q *queries.Queries) (T, error) {
		return query(q, ctx)
	})
}

// query1 runs a generated query that has one argument.
func query1[A, T any](ctx context.Context, p *pinnedPool, query func(*queries.Queries, context.Context, A) (T, error), arg A) (T, error) {
	return runQuery(ctx, p, func(q *queries.Queries) (T, error) {
		return query(q, ctx, arg)
	})
}
