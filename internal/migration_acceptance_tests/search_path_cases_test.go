package migration_acceptance_tests

import (
	"testing"

	"github.com/stripe/pg-schema-diff/pkg/diff"
)

// By default, a session's search_path is "$user", public, so a schema named after the role running the migration is
// searched before public. A role that is allowed to create a schema can use this to shadow a function in public: an
// unqualified reference in the generated SQL then resolves to the function in the attacker's schema, which runs with
// the migration role's privileges. The acceptance tests connect as the "postgres" role.
//
// Postgres omits the schema of an object that is visible on the search_path when it deparses an expression, so the
// generated SQL must not be built from text that was deparsed with the session's search_path.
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
		// Adding a column with a default evaluates the default, so if the default were resolved to the shadowing
		// function, the migration would fail (an attacker's function would run instead).
		name: "Schema-qualified function in a column default is not redirected to a schema named after the migration role",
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
		// The shadowing schema is not part of the schema being managed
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
		// Creating a view does not evaluate the function, but the view would silently be bound to the shadowing
		// function. The acceptance tests compare the migrated database against the target schema, so this fails if the
		// view does not reference public.gen_id().
		name: "Schema-qualified function in a view is not redirected to a schema named after the migration role",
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
		// Changing a default that is already stored qualified must still produce a plan that is qualified.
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
