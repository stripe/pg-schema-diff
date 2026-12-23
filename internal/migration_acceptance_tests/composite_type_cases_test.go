package migration_acceptance_tests

import (
	"testing"

	"github.com/stripe/pg-schema-diff/pkg/diff"
)

var compositeTypeAcceptanceTestCases = []acceptanceTestCase{
	{
		name: "No-op",
		oldSchemaDDL: []string{
			`
            CREATE TYPE point_3d AS (x DOUBLE PRECISION, y DOUBLE PRECISION, z DOUBLE PRECISION);
            CREATE TABLE foo(id INT, p point_3d);
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE TYPE point_3d AS (x DOUBLE PRECISION, y DOUBLE PRECISION, z DOUBLE PRECISION);
            CREATE TABLE foo(id INT, p point_3d);
			`,
		},
		expectEmptyPlan: true,
	},
	{
		name: "Create a composite type used by a table, a function and another schema's enum",
		oldSchemaDDL: []string{
			`
            CREATE TABLE foo(id INT);
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE SCHEMA schema_1;
            CREATE TYPE schema_1.color AS ENUM ('red', 'green');
            CREATE TYPE schema_1.tagged AS (label TEXT COLLATE "C", color schema_1.color, weights INT[], price NUMERIC(10, 2));
            CREATE TABLE foo(id INT, t schema_1.tagged);
            CREATE FUNCTION make_tagged(label TEXT) RETURNS schema_1.tagged
                LANGUAGE SQL
                AS $$ SELECT ROW(label, 'red', ARRAY[1], 1.5)::schema_1.tagged $$;
			`,
		},
	},
	{
		name: "Create a composite type without attributes",
		oldSchemaDDL: []string{
			``,
		},
		newSchemaDDL: []string{
			`
            CREATE TYPE empty_type AS ();
			`,
		},
		expectedPlanDDL: []string{
			`CREATE TYPE "public"."empty_type" AS ()`,
		},
	},
	{
		name: "Drop a composite type and the table column using it",
		oldSchemaDDL: []string{
			`
            CREATE TYPE point_3d AS (x DOUBLE PRECISION, y DOUBLE PRECISION, z DOUBLE PRECISION);
            CREATE TABLE foo(id INT, p point_3d);
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE TABLE foo(id INT);
			`,
		},
		expectedHazardTypes: []diff.MigrationHazardType{
			diff.MigrationHazardTypeDeletesData,
		},
	},
	{
		name: "Add and drop attributes of a type a table uses",
		oldSchemaDDL: []string{
			`
            CREATE TYPE item AS (name TEXT, qty INT, note TEXT);
            CREATE TABLE foo(id INT, i item);
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE TYPE item AS (name TEXT, qty INT, price NUMERIC);
            CREATE TABLE foo(id INT, i item);
			`,
		},
		expectedPlanDDL: []string{
			`ALTER TYPE "public"."item" DROP ATTRIBUTE "note", ADD ATTRIBUTE "price" numeric`,
		},
		expectedHazardTypes: []diff.MigrationHazardType{
			diff.MigrationHazardTypeDeletesData,
		},
	},
	{
		// Postgres refuses to change an attribute's type while a column uses the type, so this case has no table.
		name: "Change an attribute's type",
		oldSchemaDDL: []string{
			`
            CREATE TYPE item AS (name VARCHAR(10), qty INT);
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE TYPE item AS (name VARCHAR(20), qty BIGINT);
			`,
		},
		expectedPlanDDL: []string{
			`ALTER TYPE "public"."item" ALTER ATTRIBUTE "name" SET DATA TYPE character varying(20) COLLATE "pg_catalog"."default", ALTER ATTRIBUTE "qty" SET DATA TYPE bigint`,
		},
	},
	{
		name: "Change an attribute's collation",
		oldSchemaDDL: []string{
			`
            CREATE TYPE item AS (name TEXT);
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE TYPE item AS (name TEXT COLLATE "C");
			`,
		},
		expectedPlanDDL: []string{
			`ALTER TYPE "public"."item" ALTER ATTRIBUTE "name" SET DATA TYPE text COLLATE "pg_catalog"."C"`,
		},
	},
	{
		name: "Reorder attributes re-creates the type",
		oldSchemaDDL: []string{
			`
            CREATE TYPE pair AS (a INT, b TEXT);
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE TYPE pair AS (b TEXT, a INT);
			`,
		},
		expectedPlanDDL: []string{
			`DROP TYPE "public"."pair"`,
			`CREATE TYPE "public"."pair" AS ("b" text COLLATE "pg_catalog"."default", "a" integer)`,
		},
	},
	{
		name: "Insert an attribute before an existing one re-creates the type",
		oldSchemaDDL: []string{
			`
            CREATE TYPE pair AS (a INT);
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE TYPE pair AS (z INT, a INT);
			`,
		},
		expectedPlanDDL: []string{
			`DROP TYPE "public"."pair"`,
			`CREATE TYPE "public"."pair" AS ("z" integer, "a" integer)`,
		},
	},
	{
		name: "Row types of tables and views are not composite types",
		oldSchemaDDL: []string{
			``,
		},
		newSchemaDDL: []string{
			`
            CREATE TABLE foo(id INT);
            CREATE VIEW foo_view AS SELECT id FROM foo;
			`,
		},
		expectedPlanDDL: []string{
			`CREATE TABLE "public"."foo" (
	"id" integer
)`,
			`CREATE VIEW "public"."foo_view" AS
 SELECT id
   FROM foo;`,
		},
	},
}

func TestCompositeTypeTestCases(t *testing.T) {
	runTestCases(t, compositeTypeAcceptanceTestCases)
}
