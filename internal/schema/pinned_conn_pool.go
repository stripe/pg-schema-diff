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
	// introspectionSearchPath is the search_path the schema is fetched with. Postgres omits the schema of objects that
	// are visible on the search_path when it deparses expressions, types, views, etc., so SQL built from that text could
	// resolve to a different object under another search_path (e.g., a schema named after the role). An empty path
	// keeps everything outside pg_catalog schema-qualified, as pg_dump does.
	introspectionSearchPath = ""

	// maxConcurrentQueries bounds the number of queries (and connections) used to fetch the schema.
	maxConcurrentQueries = 50
)

// pinnedConn is a connection whose search_path is set to introspectionSearchPath.
type pinnedConn struct {
	db queries.DBTX
	// borrowed is the connection taken from a *sql.DB, if any. It must be returned or evicted when done.
	borrowed           *sql.Conn
	originalSearchPath string
}

func (c *pinnedConn) pinSearchPath(ctx context.Context) error {
	if err := c.db.QueryRowContext(ctx, "SELECT pg_catalog.current_setting('search_path')").Scan(&c.originalSearchPath); err != nil {
		return fmt.Errorf("reading search_path: %w", err)
	}
	if err := setSearchPath(ctx, c.db, introspectionSearchPath); err != nil {
		return fmt.Errorf("pinning search_path: %w", err)
	}
	return nil
}

func (c *pinnedConn) restoreSearchPath(ctx context.Context) error {
	if err := setSearchPath(ctx, c.db, c.originalSearchPath); err != nil {
		return fmt.Errorf("restoring search_path: %w", err)
	}
	return nil
}

func setSearchPath(ctx context.Context, db queries.DBTX, searchPath string) error {
	return db.QueryRowContext(ctx, "SELECT pg_catalog.set_config('search_path', $1, false)", searchPath).Scan(new(string))
}

// pinnedConnPool lends out connections with a pinned search_path and restores them on close. Queries run
// concurrently, so the search_path must be pinned on every connection used. A *sql.DB is pooled; any other
// queries.DBTX is treated as a single connection and its queries are serialized.
type pinnedConnPool struct {
	// slots holds one entry per allowed connection; nil means no connection yet. Waiting on slots instead of on the
	// *sql.DB avoids deadlock when the *sql.DB allows fewer connections than there are slots.
	slots   chan *pinnedConn
	connect func(ctx context.Context) (*pinnedConn, error)

	mu sync.Mutex
	// conns holds every connection connected so far.
	conns []*pinnedConn
}

func newPinnedConnPool(db queries.DBTX) *pinnedConnPool {
	size := 1
	connect := func(ctx context.Context) (*pinnedConn, error) {
		conn := &pinnedConn{db: db}
		if err := conn.pinSearchPath(ctx); err != nil {
			return nil, err
		}
		return conn, nil
	}

	if sqlDB, ok := db.(*sql.DB); ok {
		size = maxConcurrentQueries
		if maxOpen := sqlDB.Stats().MaxOpenConnections; maxOpen > 0 && maxOpen < size {
			size = maxOpen
		}
		connect = func(ctx context.Context) (*pinnedConn, error) {
			borrowed, err := sqlDB.Conn(ctx)
			if err != nil {
				return nil, fmt.Errorf("getting connection: %w", err)
			}
			conn := &pinnedConn{db: borrowed, borrowed: borrowed}
			if err := conn.pinSearchPath(ctx); err != nil {
				evictConn(borrowed)
				return nil, err
			}
			return conn, nil
		}
	}

	slots := make(chan *pinnedConn, size)
	for i := 0; i < size; i++ {
		slots <- nil
	}
	return &pinnedConnPool{slots: slots, connect: connect}
}

func (p *pinnedConnPool) acquire(ctx context.Context) (*pinnedConn, error) {
	var conn *pinnedConn
	select {
	case conn = <-p.slots:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if conn != nil {
		return conn, nil
	}

	conn, err := p.connect(ctx)
	if err != nil {
		p.slots <- nil
		return nil, err
	}
	p.mu.Lock()
	p.conns = append(p.conns, conn)
	p.mu.Unlock()
	return conn, nil
}

func (p *pinnedConnPool) release(conn *pinnedConn) {
	p.slots <- conn
}

// close restores the search_path of every connection and returns borrowed connections to the *sql.DB. It waits for
// in-flight queries, which can outlive a fetch that failed on another query.
func (p *pinnedConnPool) close(ctx context.Context) error {
	for i := 0; i < cap(p.slots); i++ {
		<-p.slots
	}

	// ctx may be what failed the fetch, but the search_path must be restored regardless.
	restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()

	p.mu.Lock()
	defer p.mu.Unlock()
	var errs []error
	for _, conn := range p.conns {
		restoreErr := conn.restoreSearchPath(restoreCtx)
		if restoreErr != nil {
			errs = append(errs, restoreErr)
		}
		if conn.borrowed == nil {
			continue
		}
		if restoreErr != nil {
			// Don't return a connection that still has the pinned search_path to the *sql.DB.
			evictConn(conn.borrowed)
			continue
		}
		if err := conn.borrowed.Close(); err != nil {
			errs = append(errs, fmt.Errorf("returning connection: %w", err))
		}
	}
	return errors.Join(errs...)
}

// evictConn closes the connection and marks it bad so the *sql.DB does not reuse it.
func evictConn(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
}

// withPinnedConn runs fn on a pinned connection. fn must read all rows before returning, as the generated queries do.
func withPinnedConn[T any](ctx context.Context, p *pinnedConnPool, fn func(*queries.Queries) (T, error)) (T, error) {
	conn, err := p.acquire(ctx)
	if err != nil {
		var zero T
		return zero, fmt.Errorf("acquiring pinned connection: %w", err)
	}
	defer p.release(conn)
	return fn(queries.New(conn.db))
}

// runQuery runs a generated query that takes no arguments, e.g., runQuery(ctx, p, (*queries.Queries).GetTables).
func runQuery[T any](ctx context.Context, p *pinnedConnPool, query func(*queries.Queries, context.Context) (T, error)) (T, error) {
	return withPinnedConn(ctx, p, func(q *queries.Queries) (T, error) {
		return query(q, ctx)
	})
}

// runQueryWithArg runs a generated query that takes one argument.
func runQueryWithArg[A, T any](ctx context.Context, p *pinnedConnPool, query func(*queries.Queries, context.Context, A) (T, error), arg A) (T, error) {
	return withPinnedConn(ctx, p, func(q *queries.Queries) (T, error) {
		return query(q, ctx, arg)
	})
}
