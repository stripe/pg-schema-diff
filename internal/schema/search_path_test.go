package schema

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stripe/pg-schema-diff/internal/pgengine"
	"github.com/stripe/pg-schema-diff/internal/queries"
)

func TestGetSchema_IsIndependentOfSearchPath(t *testing.T) {
	engine, err := pgengine.StartEngine()
	require.NoError(t, err)
	defer engine.Close()

	db, err := engine.CreateDatabase()
	require.NoError(t, err)
	defer func() { require.NoError(t, db.DropDB()) }()

	sqlDB, err := sql.Open("pgx", db.GetDSN())
	require.NoError(t, err)
	defer sqlDB.Close()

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
		_, err := sqlDB.Exec(stmt)
		require.NoError(t, err, stmt)
	}

	getSchemaWithSearchPath := func(t *testing.T, searchPath string) Schema {
		t.Helper()
		conn, err := sqlDB.Conn(context.Background())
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

	defaultSchema := getSchemaWithSearchPath(t, "")
	assert.Equal(t, getSchemaWithSearchPath(t, "pg_catalog"), defaultSchema)
	assert.Equal(t, getSchemaWithSearchPath(t, "public"), defaultSchema)

	require.Len(t, defaultSchema.Tables, 1)
	columnsByName := map[string]Column{}
	for _, col := range defaultSchema.Tables[0].Columns {
		columnsByName[col.Name] = col
	}
	assert.Equal(t, "public.gen_id()", columnsByName["id"].Default)
	assert.Equal(t, "public.some_enum", columnsByName["kind"].Type)
	assert.Contains(t, defaultSchema.Tables[0].CheckConstraints[0].Expression, "public.gen_id()")
	require.Len(t, defaultSchema.Views, 1)
	assert.Contains(t, defaultSchema.Views[0].ViewDefinition, "public.gen_id()")
	assert.Contains(t, defaultSchema.Views[0].ViewDefinition, "public.foobar")
	var indexDef string
	for _, idx := range defaultSchema.Indexes {
		if idx.Name == "foobar_idx" {
			indexDef = string(idx.GetIndexDefStmt)
		}
	}
	assert.Contains(t, indexDef, "public.gen_id()")
}

// A closer argument match in public can take precedence over a built-in.
func TestGetSchema_IntrospectionIgnoresUserFunctions(t *testing.T) {
	engine, err := pgengine.StartEngine()
	require.NoError(t, err)
	defer engine.Close()

	db, err := engine.CreateDatabase()
	require.NoError(t, err)
	defer func() { require.NoError(t, db.DropDB()) }()

	sqlDB, err := sql.Open("pgx", db.GetDSN())
	require.NoError(t, err)
	defer sqlDB.Close()

	const raiseDecoyCalled = `LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'decoy called'; END $$`
	for _, stmt := range []string{
		`CREATE TABLE public.foobar(id int PRIMARY KEY)`,
		`CREATE VIEW public.foobar_view AS SELECT id FROM public.foobar`,
		`CREATE SEQUENCE public.foobar_seq`,
		`CREATE FUNCTION public.format_type(oid, text) RETURNS text ` + raiseDecoyCalled,
		`CREATE FUNCTION public.jsonb_build_object(text, name, text, name, text, text[]) RETURNS jsonb ` + raiseDecoyCalled,
		`CREATE FUNCTION public.unnest(int2vector) RETURNS SETOF int2 ` + raiseDecoyCalled,
	} {
		_, err := sqlDB.Exec(stmt)
		require.NoError(t, err, stmt)
	}

	// Verify the decoys win over the built-ins for unqualified calls on the default path.
	ctx := context.Background()
	for _, call := range []string{
		`SELECT format_type(0::oid, null)`,
		`SELECT jsonb_build_object('schema', 'a'::name, 'name', 'b'::name, 'columns', '{}'::text[])`,
		`SELECT unnest('1 2'::int2vector)`,
	} {
		_, err = sqlDB.ExecContext(ctx, call)
		require.ErrorContains(t, err, "decoy called", call)
	}

	_, err = GetSchema(ctx, sqlDB)
	require.NoError(t, err)
}

func TestGetSchema_RestoresSearchPath(t *testing.T) {
	engine, err := pgengine.StartEngine()
	require.NoError(t, err)
	defer engine.Close()

	db, err := engine.CreateDatabase()
	require.NoError(t, err)
	defer func() { require.NoError(t, db.DropDB()) }()

	sqlDB, err := sql.Open("pgx", db.GetDSN())
	require.NoError(t, err)
	defer sqlDB.Close()

	_, err = sqlDB.Exec(`CREATE TABLE public.foobar(id serial)`)
	require.NoError(t, err)

	showSearchPath := func(t *testing.T, q queries.DBTX) string {
		t.Helper()
		var searchPath string
		require.NoError(t, q.QueryRowContext(context.Background(), "SHOW search_path").Scan(&searchPath))
		return searchPath
	}
	defaultSearchPath := showSearchPath(t, sqlDB)

	newPool := func(t *testing.T, maxConns int) *sql.DB {
		t.Helper()
		pool, err := sql.Open("pgx", db.GetDSN())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, pool.Close()) })
		pool.SetMaxOpenConns(maxConns)
		return pool
	}

	t.Run("pool with one free connection", func(t *testing.T) {
		pool := newPool(t, 2)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		held, err := pool.Conn(ctx)
		require.NoError(t, err)
		defer held.Close()

		s, err := GetSchema(ctx, pool)
		require.NoError(t, err)
		require.Equal(t, 1, pool.Stats().InUse)
		require.Len(t, s.Tables, 1)
		require.Len(t, s.Tables[0].Columns, 1)
		require.Equal(t, "nextval('public.foobar_id_seq'::regclass)", s.Tables[0].Columns[0].Default)
		assert.Equal(t, defaultSearchPath, showSearchPath(t, pool))
	})

	t.Run("pool wrappers", func(t *testing.T) {
		_, err := GetSchema(t.Context(), struct{ *sql.DB }{sqlDB})
		require.NoError(t, err)
		_, err = GetSchema(t.Context(), struct{ queries.DBTX }{sqlDB})
		require.ErrorContains(t, err, "BeginTx")
	})

	t.Run("connection", func(t *testing.T) {
		conn, err := sqlDB.Conn(context.Background())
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

	t.Run("cancel while waiting for a connection", func(t *testing.T) {
		pool := newPool(t, 1)
		held, err := pool.Conn(t.Context())
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		_, err = GetSchema(ctx, pool)
		require.NoError(t, held.Close())
		require.ErrorIs(t, err, context.DeadlineExceeded)

		retry, stop := context.WithTimeout(t.Context(), 5*time.Second)
		defer stop()
		_, err = GetSchema(retry, pool)
		require.NoError(t, err)
		assert.Equal(t, defaultSearchPath, showSearchPath(t, pool))
	})

	t.Run("transaction", func(t *testing.T) {
		tx, err := sqlDB.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer tx.Rollback()
		_, err = tx.ExecContext(t.Context(), `
			SET LOCAL search_path TO pg_temp, public;
			CREATE TABLE public.uncommitted (z int, dropped int, a text);
			ALTER TABLE public.uncommitted DROP COLUMN dropped;
			CREATE SCHEMA other;
			CREATE TABLE other.uncommitted (b boolean);
			CREATE TABLE other.empty ();
		`)
		require.NoError(t, err)
		before := showSearchPath(t, tx)

		s, err := GetSchema(t.Context(), tx)
		require.NoError(t, err)
		columns := make(map[string][]string)
		for _, table := range s.Tables {
			for _, col := range table.Columns {
				columns[table.GetName()] = append(columns[table.GetName()], col.Name)
			}
		}
		require.Len(t, s.Tables, 4)
		assert.Equal(t, []string{"z", "a"}, columns[`"public"."uncommitted"`])
		assert.Equal(t, []string{"b"}, columns[`"other"."uncommitted"`])
		assert.Equal(t, before, showSearchPath(t, tx))
		_, err = tx.ExecContext(t.Context(), `INSERT INTO public.uncommitted (z) VALUES (1)`)
		require.NoError(t, err)
		require.NoError(t, tx.Rollback())
	})

	t.Run("connection inside a manual transaction", func(t *testing.T) {
		conn, err := sqlDB.Conn(t.Context())
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(t.Context(), `BEGIN`)
		require.NoError(t, err)
		defer func() { _, _ = conn.ExecContext(context.Background(), `ROLLBACK`) }()
		_, err = conn.ExecContext(t.Context(), `
			SET LOCAL search_path TO pg_temp, public;
			CREATE TABLE public.uncommitted (z int);
		`)
		require.NoError(t, err)
		before := showSearchPath(t, conn)

		s, err := GetSchema(t.Context(), conn)
		require.NoError(t, err)
		var tableNames []string
		for _, table := range s.Tables {
			tableNames = append(tableNames, table.GetName())
		}
		assert.Contains(t, tableNames, `"public"."uncommitted"`)
		assert.Equal(t, before, showSearchPath(t, conn))
		_, err = conn.ExecContext(t.Context(), `INSERT INTO public.uncommitted (z) VALUES (1)`)
		require.NoError(t, err)
	})

	lockTable := func(t *testing.T) *sql.Tx {
		t.Helper()
		locker, err := sqlDB.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = locker.Rollback() })
		_, err = locker.Exec(`LOCK TABLE public.foobar IN ACCESS EXCLUSIVE MODE`)
		require.NoError(t, err)
		return locker
	}

	t.Run("pool after a catalog error", func(t *testing.T) {
		lockTable(t)
		pool := newPool(t, 1)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_, err := pool.ExecContext(ctx, `SET lock_timeout = '100ms'; SET search_path TO pg_temp, public`)
		require.NoError(t, err)
		before := showSearchPath(t, pool)
		_, err = GetSchema(ctx, pool)
		require.ErrorContains(t, err, "55P03")
		require.Zero(t, pool.Stats().InUse)
		assert.Equal(t, before, showSearchPath(t, pool))
	})

	t.Run("caller transaction after a catalog error", func(t *testing.T) {
		lockTable(t)
		tx, err := sqlDB.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer tx.Rollback()
		_, err = tx.Exec(`SET LOCAL lock_timeout = '100ms'; SET LOCAL search_path TO pg_temp, public`)
		require.NoError(t, err)
		before := showSearchPath(t, tx)
		_, err = GetSchema(t.Context(), tx)
		require.ErrorContains(t, err, "55P03")
		assert.Equal(t, before, showSearchPath(t, tx))
	})

	t.Run("cancel blocked read", func(t *testing.T) {
		locker := lockTable(t)
		pool := newPool(t, 1)
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		_, err := GetSchema(ctx, pool)
		require.Error(t, err)
		require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)

		require.NoError(t, locker.Rollback())
		retry, stop := context.WithTimeout(t.Context(), 5*time.Second)
		defer stop()
		_, err = GetSchema(retry, pool)
		require.NoError(t, err)
		assert.Equal(t, defaultSearchPath, showSearchPath(t, pool))
	})
}
