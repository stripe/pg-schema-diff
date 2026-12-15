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

// Postgres omits the schema of objects visible on the search_path when deparsing, so the fetched schema must not
// depend on the caller's search_path.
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

	// Under the default and "public" search_paths, Postgres would omit the schema of public.gen_id().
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

// The queries that fetch the schema call built-ins without a schema. Under the default search_path, a function in
// public with a closer argument match is called instead of the built-in, with the caller's privileges.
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

	// Sanity check: the decoys are called by queries that run with the default search_path.
	ctx := context.Background()
	unpinnedQueries := queries.New(sqlDB)
	_, err = unpinnedQueries.GetSequences(ctx)
	require.ErrorContains(t, err, "decoy called")
	_, err = unpinnedQueries.GetViews(ctx)
	require.ErrorContains(t, err, "decoy called")
	_, err = unpinnedQueries.GetIndexes(ctx)
	require.ErrorContains(t, err, "decoy called")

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

	_, err = sqlDB.Exec(`CREATE TABLE public.foobar(id int)`)
	require.NoError(t, err)

	showSearchPath := func(t *testing.T, q queries.DBTX) string {
		t.Helper()
		var searchPath string
		require.NoError(t, q.QueryRowContext(context.Background(), "SHOW search_path").Scan(&searchPath))
		return searchPath
	}
	defaultSearchPath := showSearchPath(t, sqlDB)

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

	t.Run("pool", func(t *testing.T) {
		const maxConns = 4
		pool, err := sql.Open("pgx", db.GetDSN())
		require.NoError(t, err)
		defer pool.Close()
		pool.SetMaxOpenConns(maxConns)

		_, err = GetSchema(context.Background(), pool)
		require.NoError(t, err)

		// Hold every connection the pool may have opened so each one is checked.
		var conns []*sql.Conn
		for i := 0; i < maxConns; i++ {
			conn, err := pool.Conn(context.Background())
			require.NoError(t, err)
			conns = append(conns, conn)
			assert.Equal(t, defaultSearchPath, showSearchPath(t, conn))
		}
		for _, conn := range conns {
			require.NoError(t, conn.Close())
		}
	})

	t.Run("pool of one connection does not deadlock", func(t *testing.T) {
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

	t.Run("transaction", func(t *testing.T) {
		tx, err := sqlDB.BeginTx(context.Background(), nil)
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
