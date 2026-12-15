package diff

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stripe/pg-schema-diff/internal/schema"
)

var (
	testPartitionName = schema.SchemaQualifiedName{SchemaName: "public", EscapedName: `"foobar_1"`}
	testParentName    = schema.SchemaQualifiedName{SchemaName: "public", EscapedName: `"foobar"`}
)

func newColumnDiff(old, new schema.Column) columnDiff {
	return columnDiff{oldAndNew: oldAndNew[schema.Column]{old: old, new: new}}
}

func TestAlterPartitionColumnDefault(t *testing.T) {
	col := func(def string) schema.Column {
		return schema.Column{Name: "is_admin", Type: "boolean", IsNullable: true, Default: def}
	}

	for _, tc := range []struct {
		name string
		// The default of the partition column before and after the migration.
		oldDefault, newDefault string
		// If set, the column on the parent table has these defaults before and after the migration.
		parent *[2]string

		expectedDDL []string
	}{
		{
			name:       "no change",
			oldDefault: "true", newDefault: "true",
		},
		{
			name:       "set a default",
			oldDefault: "", newDefault: "false",
			expectedDDL: []string{`ALTER TABLE "public"."foobar_1" ALTER COLUMN "is_admin" SET DEFAULT false`},
		},
		{
			name:       "change a default",
			oldDefault: "true", newDefault: "false",
			expectedDDL: []string{`ALTER TABLE "public"."foobar_1" ALTER COLUMN "is_admin" SET DEFAULT false`},
		},
		{
			name:       "drop a default",
			oldDefault: "true", newDefault: "",
			expectedDDL: []string{`ALTER TABLE "public"."foobar_1" ALTER COLUMN "is_admin" DROP DEFAULT`},
		},
		{
			name:       "parent default unchanged and partition default changes",
			oldDefault: "true", newDefault: "false",
			parent:      &[2]string{"'x'", "'x'"},
			expectedDDL: []string{`ALTER TABLE "public"."foobar_1" ALTER COLUMN "is_admin" SET DEFAULT false`},
		},
		{
			name:       "parent default unchanged and differs from the unchanged partition default",
			oldDefault: "true", newDefault: "true",
			parent: &[2]string{"false", "false"},
		},
		{
			// The parent's statement recurses to the partition, so the partition needs no statement of its own.
			name:       "parent default altered to the partition's new default",
			oldDefault: "true", newDefault: "false",
			parent: &[2]string{"true", "false"},
		},
		{
			name:       "parent default dropped and partition no longer has a default",
			oldDefault: "true", newDefault: "",
			parent: &[2]string{"true", ""},
		},
		{
			// The parent's statement overwrites the partition's default, so a default that is local to the
			// partition has to be re-applied even though it did not change.
			name:       "parent default altered and partition keeps a different local default",
			oldDefault: "'local'", newDefault: "'local'",
			parent:      &[2]string{"'parent-old'", "'parent-new'"},
			expectedDDL: []string{`ALTER TABLE "public"."foobar_1" ALTER COLUMN "is_admin" SET DEFAULT 'local'`},
		},
		{
			name:       "parent default dropped and partition keeps a local default",
			oldDefault: "'local'", newDefault: "'local'",
			parent:      &[2]string{"'parent-old'", ""},
			expectedDDL: []string{`ALTER TABLE "public"."foobar_1" ALTER COLUMN "is_admin" SET DEFAULT 'local'`},
		},
		{
			name:       "parent default altered and partition has no default",
			oldDefault: "", newDefault: "",
			parent:      &[2]string{"'parent-old'", "'parent-new'"},
			expectedDDL: []string{`ALTER TABLE "public"."foobar_1" ALTER COLUMN "is_admin" DROP DEFAULT`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var parentColDiff columnDiff
			if tc.parent != nil {
				parentColDiff = newColumnDiff(col(tc.parent[0]), col(tc.parent[1]))
			}

			stmts := alterPartitionColumnDefault(testPartitionName, newColumnDiff(col(tc.oldDefault), col(tc.newDefault)), parentColDiff, tc.parent != nil)

			var ddl []string
			for _, stmt := range stmts {
				ddl = append(ddl, stmt.DDL)
				assert.Equal(t, statementTimeoutDefault, stmt.Timeout)
				assert.Equal(t, lockTimeoutDefault, stmt.LockTimeout)
				assert.Empty(t, stmt.Hazards)
			}
			assert.Equal(t, tc.expectedDDL, ddl)
		})
	}
}

func TestValidatePartitionColumnDiff(t *testing.T) {
	base := schema.Column{Name: "val", Type: "integer", IsNullable: true, Default: "1", Size: 4}
	with := func(modify func(*schema.Column)) schema.Column {
		c := base
		modify(&c)
		return c
	}

	for _, tc := range []struct {
		name     string
		old, new schema.Column
		// If set, the corresponding column of the parent table.
		parentOld, parentNew *schema.Column

		expectedErr bool
	}{
		{
			name: "identical",
			old:  base, new: base,
		},
		{
			name: "nullability and default, which alterPartition resolves",
			old:  base,
			new:  with(func(c *schema.Column) { c.IsNullable = false; c.Default = "2" }),
		},
		{
			name: "storage metadata, which is not a property of the column",
			old:  base,
			new:  with(func(c *schema.Column) { c.Size = 8; c.HasMissingValOptimization = true }),
		},
		{
			name: "type that only differs in case",
			old:  base,
			new:  with(func(c *schema.Column) { c.Type = "INTEGER" }),
		},
		{
			name:        "type changed without the parent changing",
			old:         base,
			new:         with(func(c *schema.Column) { c.Type = "text" }),
			expectedErr: true,
		},
		{
			name:      "type changed along with the parent's type",
			old:       base,
			new:       with(func(c *schema.Column) { c.Type = "text" }),
			parentOld: &schema.Column{Name: "val", Type: "integer", IsNullable: true},
			parentNew: &schema.Column{Name: "val", Type: "text", IsNullable: true},
		},
		{
			name:      "type changed but the parent's column did not change",
			old:       base,
			new:       with(func(c *schema.Column) { c.Type = "text" }),
			parentOld: &schema.Column{Name: "val", Type: "integer", IsNullable: true},
			parentNew: &schema.Column{Name: "val", Type: "integer", IsNullable: true},

			expectedErr: true,
		},
		{
			name: "only the parent's default changed",
			old:  base, new: base,
			parentOld: &schema.Column{Name: "val", Type: "integer", IsNullable: true, Default: "1"},
			parentNew: &schema.Column{Name: "val", Type: "integer", IsNullable: true, Default: "2"},
		},
		{
			name: "collation changed without the parent changing",
			old:  base,
			new: with(func(c *schema.Column) {
				c.Collation = schema.SchemaQualifiedName{SchemaName: "pg_catalog", EscapedName: `"C"`}
			}),
			expectedErr: true,
		},
		{
			name:        "generation expression changed without the parent changing",
			old:         with(func(c *schema.Column) { c.IsGenerated = true; c.GenerationExpression = "(a + 1)" }),
			new:         with(func(c *schema.Column) { c.IsGenerated = true; c.GenerationExpression = "(a + 2)" }),
			expectedErr: true,
		},
		{
			name:        "identity changed without the parent changing",
			old:         base,
			new:         with(func(c *schema.Column) { c.Identity = &schema.ColumnIdentity{} }),
			expectedErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var parentColDiff columnDiff
			if tc.parentOld != nil {
				parentColDiff = newColumnDiff(*tc.parentOld, *tc.parentNew)
			}

			err := validatePartitionColumnDiff(newColumnDiff(tc.old, tc.new), parentColDiff, tc.parentOld != nil)
			if tc.expectedErr {
				assert.ErrorIs(t, err, ErrNotImplemented)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func newPartitionTableDiff(oldCol, newCol schema.Column) tableDiff {
	table := func(col schema.Column) schema.Table {
		return schema.Table{
			SchemaQualifiedName: testPartitionName,
			ParentTable:         &testParentName,
			ForValues:           "FOR VALUES IN ('foo_1')",
			Columns:             []schema.Column{col},
		}
	}
	return tableDiff{
		oldAndNew:   oldAndNew[schema.Table]{old: table(oldCol), new: table(newCol)},
		columnsDiff: listDiff[schema.Column, columnDiff]{alters: []columnDiff{newColumnDiff(oldCol, newCol)}},
	}
}

func TestAlterPartition_ColumnDefault(t *testing.T) {
	gen := &tableSQLVertexGenerator{tableDiffsByName: map[string]tableDiff{}}

	t.Run("changing a partition-local default produces a statement", func(t *testing.T) {
		stmts, err := gen.alterPartition(newPartitionTableDiff(
			schema.Column{Name: "is_admin", Type: "boolean", IsNullable: true, Default: "true"},
			schema.Column{Name: "is_admin", Type: "boolean", IsNullable: true, Default: "false"},
		))
		require.NoError(t, err)
		require.Len(t, stmts, 1)
		assert.Equal(t, `ALTER TABLE "public"."foobar_1" ALTER COLUMN "is_admin" SET DEFAULT false`, stmts[0].DDL)
	})

	t.Run("changing nullability and the default produces both statements", func(t *testing.T) {
		stmts, err := gen.alterPartition(newPartitionTableDiff(
			schema.Column{Name: "is_admin", Type: "boolean", IsNullable: true, Default: "true"},
			schema.Column{Name: "is_admin", Type: "boolean", IsNullable: false, Default: "false"},
		))
		require.NoError(t, err)
		var ddl []string
		for _, stmt := range stmts {
			ddl = append(ddl, stmt.DDL)
		}
		assert.ElementsMatch(t, []string{
			`ALTER TABLE "public"."foobar_1" ALTER COLUMN "is_admin" SET DEFAULT false`,
			`ALTER TABLE "public"."foobar_1" ALTER COLUMN "is_admin" SET NOT NULL`,
		}, ddl)
	})

	t.Run("a column difference that cannot be resolved is an error rather than being dropped from the plan", func(t *testing.T) {
		stmts, err := gen.alterPartition(newPartitionTableDiff(
			schema.Column{Name: "val", Type: "integer", IsNullable: true},
			schema.Column{Name: "val", Type: "text", IsNullable: true},
		))
		assert.ErrorIs(t, err, ErrNotImplemented)
		assert.Empty(t, stmts)
	})

	t.Run("an unchanged column produces no statements", func(t *testing.T) {
		col := schema.Column{Name: "is_admin", Type: "boolean", IsNullable: true, Default: "true", Size: 1}
		stmts, err := gen.alterPartition(newPartitionTableDiff(col, col))
		require.NoError(t, err)
		assert.Empty(t, stmts)
	})
}
