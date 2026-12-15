package migration_acceptance_tests

import (
	"testing"

	"github.com/stripe/pg-schema-diff/pkg/diff"
)

// The default search_path is "$user", public, so a schema named after the migration role is searched before public.
// If generated SQL leaves out the schema of a function in public, it can resolve to a same-named function in that
// schema and run it with the migration role's privileges. The acceptance tests connect as "postgres".
const shadowSchemaDDL = `
    CREATE SCHEMA postgres;
    CREATE FUNCTION postgres.gen_id() RETURNS int LANGUAGE plpgsql IMMUTABLE AS $$
        BEGIN
            RAISE EXCEPTION 'resolved to the function in the schema named after the migration role';
        END
    $$;
`

var searchPathAcceptanceTestCases = []acceptanceTestCase{
	{
		// Adding a column evaluates its default, so the migration fails if it resolves to the shadowing function.
		name: "Column default function is not shadowed by a schema named after the migration role",
		oldSchemaDDL: []string{
			`
            CREATE FUNCTION public.gen_id() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;
            CREATE TABLE public.foobar(name text);
			`,
			shadowSchemaDDL,
		},
		newSchemaDDL: []string{
			`
            CREATE FUNCTION public.gen_id() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;
            CREATE TABLE public.foobar(name text, id int DEFAULT public.gen_id());
			`,
		},
		planOpts: []diff.PlanOpt{diff.WithIncludeSchemas("public")},
		expectedDBSchemaDDL: []string{
			`
            CREATE FUNCTION public.gen_id() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;
            CREATE TABLE public.foobar(name text, id int DEFAULT public.gen_id());
			`,
			shadowSchemaDDL,
		},
		expectedPlanDDL: []string{
			`ALTER TABLE "public"."foobar" ADD COLUMN "id" integer DEFAULT public.gen_id()`,
		},
	},
	{
		// Creating a view doesn't evaluate the function, so the final schema comparison catches a view bound to the
		// shadowing function.
		name: "View function is not shadowed by a schema named after the migration role",
		oldSchemaDDL: []string{
			`
            CREATE FUNCTION public.gen_id() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;
            CREATE TABLE public.foobar(name text);
			`,
			shadowSchemaDDL,
		},
		newSchemaDDL: []string{
			`
            CREATE FUNCTION public.gen_id() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;
            CREATE TABLE public.foobar(name text);
            CREATE VIEW public.foobar_view AS SELECT name, public.gen_id() AS id FROM public.foobar;
			`,
		},
		planOpts: []diff.PlanOpt{diff.WithIncludeSchemas("public")},
		expectedDBSchemaDDL: []string{
			`
            CREATE FUNCTION public.gen_id() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;
            CREATE TABLE public.foobar(name text);
            CREATE VIEW public.foobar_view AS SELECT name, public.gen_id() AS id FROM public.foobar;
			`,
			shadowSchemaDDL,
		},
	},
	{
		name: "Altering a column default that references a function in public",
		oldSchemaDDL: []string{
			`
            CREATE FUNCTION public.gen_id() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;
            CREATE FUNCTION public.gen_other_id() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 2 $$;
            CREATE TABLE public.foobar(name text, id int DEFAULT public.gen_id());
			`,
			shadowSchemaDDL,
		},
		newSchemaDDL: []string{
			`
            CREATE FUNCTION public.gen_id() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;
            CREATE FUNCTION public.gen_other_id() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 2 $$;
            CREATE TABLE public.foobar(name text, id int DEFAULT public.gen_other_id());
			`,
		},
		planOpts: []diff.PlanOpt{diff.WithIncludeSchemas("public")},
		expectedDBSchemaDDL: []string{
			`
            CREATE FUNCTION public.gen_id() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;
            CREATE FUNCTION public.gen_other_id() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 2 $$;
            CREATE TABLE public.foobar(name text, id int DEFAULT public.gen_other_id());
			`,
			shadowSchemaDDL,
		},
		expectedPlanDDL: []string{
			`ALTER TABLE "public"."foobar" ALTER COLUMN "id" SET DEFAULT public.gen_other_id()`,
		},
	},
}

func TestSearchPathTestCases(t *testing.T) {
	runTestCases(t, searchPathAcceptanceTestCases)
}
