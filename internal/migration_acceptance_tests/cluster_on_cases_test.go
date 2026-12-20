package migration_acceptance_tests

import (
	"testing"

	"github.com/stripe/pg-schema-diff/pkg/diff"
)

var clusterOnAcceptanceTestCases = []acceptanceTestCase{
	{
		name: "No-op",
		oldSchemaDDL: []string{
			`
            CREATE TABLE foo(id INT, bar INT);
            CREATE INDEX foo_bar_idx ON foo(bar);
            ALTER TABLE foo CLUSTER ON foo_bar_idx;
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE TABLE foo(id INT, bar INT);
            CREATE INDEX foo_bar_idx ON foo(bar);
            ALTER TABLE foo CLUSTER ON foo_bar_idx;
			`,
		},
		expectEmptyPlan: true,
	},
	{
		name: "Cluster on an existing index",
		oldSchemaDDL: []string{
			`
            CREATE TABLE foo(id INT, bar INT);
            CREATE INDEX foo_bar_idx ON foo(bar);
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE TABLE foo(id INT, bar INT);
            CREATE INDEX foo_bar_idx ON foo(bar);
            ALTER TABLE foo CLUSTER ON foo_bar_idx;
			`,
		},
		expectedPlanDDL: []string{
			`ALTER TABLE "public"."foo" CLUSTER ON "foo_bar_idx"`,
		},
	},
	{
		name: "Cluster on a new index of a new table",
		oldSchemaDDL: []string{
			``,
		},
		newSchemaDDL: []string{
			`
            CREATE TABLE foo(id INT, bar INT);
            CREATE INDEX foo_bar_idx ON foo(bar);
            ALTER TABLE foo CLUSTER ON foo_bar_idx;
			`,
		},
	},
	{
		name: "Remove the cluster marker",
		oldSchemaDDL: []string{
			`
            CREATE TABLE foo(id INT, bar INT);
            CREATE INDEX foo_bar_idx ON foo(bar);
            ALTER TABLE foo CLUSTER ON foo_bar_idx;
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE TABLE foo(id INT, bar INT);
            CREATE INDEX foo_bar_idx ON foo(bar);
			`,
		},
		expectedPlanDDL: []string{
			`ALTER TABLE "public"."foo" SET WITHOUT CLUSTER`,
		},
	},
	{
		name: "Move the cluster marker to another index",
		oldSchemaDDL: []string{
			`
            CREATE TABLE foo(id INT PRIMARY KEY, bar INT);
            CREATE INDEX foo_bar_idx ON foo(bar);
            ALTER TABLE foo CLUSTER ON foo_bar_idx;
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE TABLE foo(id INT PRIMARY KEY, bar INT);
            CREATE INDEX foo_bar_idx ON foo(bar);
            ALTER TABLE foo CLUSTER ON foo_pkey;
			`,
		},
		expectedPlanDDL: []string{
			`ALTER TABLE "public"."foo" CLUSTER ON "foo_pkey"`,
		},
	},
	{
		name: "Re-create a clustered index",
		oldSchemaDDL: []string{
			`
            CREATE TABLE foo(id INT, bar INT);
            CREATE INDEX foo_bar_idx ON foo(bar);
            ALTER TABLE foo CLUSTER ON foo_bar_idx;
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE TABLE foo(id INT, bar INT);
            CREATE INDEX foo_bar_idx ON foo(bar, id);
            ALTER TABLE foo CLUSTER ON foo_bar_idx;
			`,
		},
		expectedHazardTypes: []diff.MigrationHazardType{
			diff.MigrationHazardTypeIndexBuild,
			diff.MigrationHazardTypeIndexDropped,
		},
	},
	{
		name: "Cluster a materialized view",
		oldSchemaDDL: []string{
			`
            CREATE TABLE foo(id INT, bar INT);
            CREATE MATERIALIZED VIEW foo_mv AS SELECT id, bar FROM foo;
            CREATE INDEX foo_mv_bar_idx ON foo_mv(bar);
			`,
		},
		newSchemaDDL: []string{
			`
            CREATE TABLE foo(id INT, bar INT);
            CREATE MATERIALIZED VIEW foo_mv AS SELECT id, bar FROM foo;
            CREATE INDEX foo_mv_bar_idx ON foo_mv(bar);
            ALTER MATERIALIZED VIEW foo_mv CLUSTER ON foo_mv_bar_idx;
			`,
		},
		expectedPlanDDL: []string{
			`ALTER MATERIALIZED VIEW "public"."foo_mv" CLUSTER ON "foo_mv_bar_idx"`,
		},
	},
}

func TestClusterOnTestCases(t *testing.T) {
	runTestCases(t, clusterOnAcceptanceTestCases)
}
