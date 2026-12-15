package schema

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stripe/pg-schema-diff/internal/pgengine"
)

// Postgres omits the schema of an object that is visible on the session's search_path when it deparses an expression, a
// type, a view, etc. The SQL generated from the fetched schema is later executed with a different search_path, so if
// the fetched text depended on the session's search_path, the generated SQL could resolve to a different object than
// the one in the schema, e.g., an identically named function created in a schema named after the migration role.
func TestGetSchema_ResultDoesNotDependOnSessionSearchPath(t *testing.T) {
	engine, err := pgengine.StartEngine()
	require.NoError(t, err)
	defer engine.Close()

	db, err := engine.CreateDatabase()
	require.NoError(t, err)
	defer func() { require.NoError(t, db.DropDB()) }()

	connPool, err := sql.Open("pgx", db.GetDSN())
	require.NoError(t, err)
	defer connPool.Close()

	for _, stmt := range []string{
		`CREATE FUNCTION public.gen_id() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$`,
		`CREATE TYPE public.some_enum AS ENUM ('a', 'b')`,
		`CREATE TABLE public.foobar(
			id int DEFAULT public.gen_id(),
			kind public.some_enum DEFAULT 'a',
			CONSTRAINT id_check CHECK (id > public.gen_id())
		)`,
		`CREATE VIEW public.foobar_view AS SELECT id, public.gen_id() AS gen FROM public.foobar`,
		`CREATE INDEX foobar_idx ON public.foobar (public.gen_id(), id)`,
	} {
		_, err := connPool.Exec(stmt)
		require.NoError(t, err, stmt)
	}

	fetch := func(t *testing.T, searchPath string) Schema {
		t.Helper()
		conn, err := connPool.Conn(context.Background())
		require.NoError(t, err)
		defer conn.Close()
		if searchPath != "" {
			_, err = conn.ExecContext(context.Background(), "SET search_path TO "+searchPath)
			require.NoError(t, err)
		}
		s, err := GetSchema(context.Background(), conn)
		require.NoError(t, err)
		return s.Normalize()
	}

	// The default search_path ("$user", public) and an explicit one make public.gen_id() visible, so Postgres would
	// have omitted its schema.
	fromDefaultPath := fetch(t, "")
	fromPublicOnly := fetch(t, "public")
	fromCatalogOnly := fetch(t, "pg_catalog")
	assert.Equal(t, fromCatalogOnly, fromDefaultPath)
	assert.Equal(t, fromCatalogOnly, fromPublicOnly)

	// And the object is referred to by its schema-qualified name
	require.Len(t, fromDefaultPath.Tables, 1)
	cols := map[string]Column{}
	for _, col := range fromDefaultPath.Tables[0].Columns {
		cols[col.Name] = col
	}
	assert.Equal(t, "public.gen_id()", cols["id"].Default)
	assert.Equal(t, "public.some_enum", cols["kind"].Type)
	assert.Contains(t, fromDefaultPath.Tables[0].CheckConstraints[0].Expression, "public.gen_id()")
	require.Len(t, fromDefaultPath.Views, 1)
	assert.Contains(t, fromDefaultPath.Views[0].ViewDefinition, "public.gen_id()")
	assert.Contains(t, fromDefaultPath.Views[0].ViewDefinition, "public.foobar")
	var idxDef string
	for _, idx := range fromDefaultPath.Indexes {
		if idx.Name == "foobar_idx" {
			idxDef = string(idx.GetIndexDefStmt)
		}
	}
	assert.Contains(t, idxDef, "public.gen_id()")
}

// GetSchema has to change the session's search_path to get a stable result, but it must leave the connections it was
// given the way it found them.
func TestGetSchema_RestoresSessionSearchPath(t *testing.T) {
	engine, err := pgengine.StartEngine()
	require.NoError(t, err)
	defer engine.Close()

	db, err := engine.CreateDatabase()
	require.NoError(t, err)
	defer func() { require.NoError(t, db.DropDB()) }()

	connPool, err := sql.Open("pgx", db.GetDSN())
	require.NoError(t, err)
	defer connPool.Close()

	_, err = connPool.Exec(`CREATE TABLE public.foobar(id int)`)
	require.NoError(t, err)

	showSearchPath := func(t *testing.T, q interface {
		QueryRowContext(context.Context, string, ...interface{}) *sql.Row
	}) string {
		t.Helper()
		var sp string
		require.NoError(t, q.QueryRowContext(context.Background(), "SHOW search_path").Scan(&sp))
		return sp
	}
	defaultSearchPath := showSearchPath(t, connPool)

	t.Run("connection keeps its own search_path", func(t *testing.T) {
		conn, err := connPool.Conn(context.Background())
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(context.Background(), "SET search_path TO pg_temp, public")
		require.NoError(t, err)
		before := showSearchPath(t, conn)
		require.NotEqual(t, defaultSearchPath, before)

		_, err = GetSchema(context.Background(), conn)
		require.NoError(t, err)

		assert.Equal(t, before, showSearchPath(t, conn))
	})

	t.Run("pool does not leak the pinned search_path to other users of the pool", func(t *testing.T) {
		pool, err := sql.Open("pgx", db.GetDSN())
		require.NoError(t, err)
		defer pool.Close()
		pool.SetMaxOpenConns(4)

		_, err = GetSchema(context.Background(), pool)
		require.NoError(t, err)

		// Hold every connection the pool might have opened, so that each of them is checked
		var conns []*sql.Conn
		for i := 0; i < 4; i++ {
			conn, err := pool.Conn(context.Background())
			require.NoError(t, err)
			conns = append(conns, conn)
			assert.Equal(t, defaultSearchPath, showSearchPath(t, conn))
		}
		for _, conn := range conns {
			require.NoError(t, conn.Close())
		}
	})

	t.Run("pool with a single connection does not deadlock", func(t *testing.T) {
		pool, err := sql.Open("pgx", db.GetDSN())
		require.NoError(t, err)
		defer pool.Close()
		pool.SetMaxOpenConns(1)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, err = GetSchema(ctx, pool)
		require.NoError(t, err)
		assert.Equal(t, defaultSearchPath, showSearchPath(t, pool))
	})

	t.Run("transaction keeps its own search_path", func(t *testing.T) {
		tx, err := connPool.BeginTx(context.Background(), nil)
		require.NoError(t, err)
		defer tx.Rollback()
		_, err = tx.ExecContext(context.Background(), "SET LOCAL search_path TO pg_temp, public")
		require.NoError(t, err)
		before := showSearchPath(t, tx)

		_, err = GetSchema(context.Background(), tx)
		require.NoError(t, err)

		assert.Equal(t, before, showSearchPath(t, tx))
	})
}
