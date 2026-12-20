package migration_acceptance_tests

import (
	"testing"

	"github.com/stripe/pg-schema-diff/pkg/diff"
)

var textSearchConfigAcceptanceTestCases = []acceptanceTestCase{
	{
		name: "No-op",
		oldSchemaDDL: []string{
			`
            CREATE TEXT SEARCH CONFIGURATION my_simple (COPY = simple);
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE TEXT SEARCH CONFIGURATION my_simple (COPY = simple);
			`,
		},
		expectEmptyPlan: true,
	},
	{
		name: "Create a configuration with an extension's dictionary, used by an index",
		oldSchemaDDL: []string{
			`
            CREATE TABLE msg(id INT, body TEXT);
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE EXTENSION unaccent;
            CREATE TEXT SEARCH CONFIGURATION simple_unaccent (COPY = simple);
            ALTER TEXT SEARCH CONFIGURATION simple_unaccent
                ALTER MAPPING FOR word, hword, hword_part WITH unaccent, simple;
            CREATE TABLE msg(id INT, body TEXT);
            CREATE INDEX msg_body_fts ON msg USING gin (to_tsvector('simple_unaccent'::regconfig, body));
			`,
		},
		expectedHazardTypes: []diff.MigrationHazardType{
			diff.MigrationHazardTypeIndexBuild,
		},
	},
	{
		name: "Create a configuration without mappings, in another schema",
		oldSchemaDDL: []string{
			``,
		},
		newSchemaDDL: []string{
			`
            CREATE SCHEMA schema_1;
            CREATE TEXT SEARCH CONFIGURATION schema_1.bare (PARSER = pg_catalog."default");
			`,
		},
		expectedPlanDDL: []string{
			`CREATE SCHEMA "schema_1"`,
			`CREATE TEXT SEARCH CONFIGURATION "schema_1"."bare" (PARSER = "pg_catalog"."default")`,
		},
	},
	{
		name: "Add, change and drop mappings",
		oldSchemaDDL: []string{
			`
            CREATE TEXT SEARCH CONFIGURATION cfg (PARSER = pg_catalog."default");
            ALTER TEXT SEARCH CONFIGURATION cfg ADD MAPPING FOR word, email WITH simple;
            ALTER TEXT SEARCH CONFIGURATION cfg ADD MAPPING FOR url WITH simple;
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE TEXT SEARCH CONFIGURATION cfg (PARSER = pg_catalog."default");
            ALTER TEXT SEARCH CONFIGURATION cfg ADD MAPPING FOR word WITH english_stem, simple;
            ALTER TEXT SEARCH CONFIGURATION cfg ADD MAPPING FOR email, host WITH simple;
			`,
		},
		expectedPlanDDL: []string{
			`ALTER TEXT SEARCH CONFIGURATION "public"."cfg" DROP MAPPING FOR url`,
			`ALTER TEXT SEARCH CONFIGURATION "public"."cfg" ALTER MAPPING FOR word WITH "pg_catalog"."english_stem", "pg_catalog"."simple"`,
			`ALTER TEXT SEARCH CONFIGURATION "public"."cfg" ADD MAPPING FOR host WITH "pg_catalog"."simple"`,
		},
	},
	{
		name: "Drop a configuration and the index using it",
		oldSchemaDDL: []string{
			`
            CREATE TEXT SEARCH CONFIGURATION my_simple (COPY = simple);
            CREATE TABLE msg(id INT, body TEXT);
            CREATE INDEX msg_body_fts ON msg USING gin (to_tsvector('my_simple'::regconfig, body));
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE TABLE msg(id INT, body TEXT);
			`,
		},
		expectedHazardTypes: []diff.MigrationHazardType{
			diff.MigrationHazardTypeIndexDropped,
		},
	},
}

func TestTextSearchConfigTestCases(t *testing.T) {
	runTestCases(t, textSearchConfigAcceptanceTestCases)
}
