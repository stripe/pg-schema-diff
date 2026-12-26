package diff

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stripe/pg-schema-diff/internal/schema"
)

func TestIsNotNullCCRegex(t *testing.T) {
	for _, tc := range []struct {
		name     string
		input    string
		expected bool
	}{
		{name: "Matching simple string without space that is not null", input: `foo IS NOT NULL`, expected: true},
		{name: "Matching quotes string", input: `"foo bar" IS NOT NULL`, expected: true},
		{name: "Matching string with open and closed parenthesis", input: `("foo" IS NOT NULL)`, expected: true},
		{name: "Not matching on multi-part check constraint", input: `foo IS NOT NULL AND LENGTH(foo) > 0`, expected: false},
		{name: "Not matching on other check constraint", input: `foo IS NULL`, expected: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actual := isNotNullCCRegex.MatchString(tc.input)
			assert.Equal(t, tc.expected, actual)
		})
	}
}

func TestBuildColumnDefinition(t *testing.T) {
	for _, tc := range []struct {
		name     string
		column   schema.Column
		expected string
	}{
		{
			name: "Regular column with default",
			column: schema.Column{
				Name:       "name",
				Type:       "text",
				Default:    "'default value'",
				IsNullable: true,
			},
			expected: `"name" text DEFAULT 'default value'`,
		},
		{
			name: "Generated column",
			column: schema.Column{
				Name:                 "search_vector",
				Type:                 "tsvector",
				IsGenerated:          true,
				GenerationExpression: "to_tsvector('simple', title || ' ' || coalesce(artist, ''))",
				IsNullable:           true,
			},
			expected: `"search_vector" tsvector GENERATED ALWAYS AS (to_tsvector('simple', title || ' ' || coalesce(artist, ''))) STORED`,
		},
		{
			name: "Generated column with NOT NULL",
			column: schema.Column{
				Name:                 "price_with_tax",
				Type:                 "numeric(10,2)",
				IsGenerated:          true,
				GenerationExpression: "price * 1.1",
				IsNullable:           false,
			},
			expected: `"price_with_tax" numeric(10,2) GENERATED ALWAYS AS (price * 1.1) STORED NOT NULL`,
		},
		{
			name: "Regular column with NOT NULL",
			column: schema.Column{
				Name:       "email",
				Type:       "text",
				IsNullable: false,
			},
			expected: `"email" text NOT NULL`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := buildColumnDefinition(tc.column)
			assert.NoError(t, err)
			assert.Equal(t, tc.expected, result)
		})
	}
}

func TestAlterReferencedUniqueIndexColumnTypeRecreatesFK(t *testing.T) {
	parentTableName := schema.SchemaQualifiedName{SchemaName: "public", EscapedName: `"parent"`}
	childTableName := schema.SchemaQualifiedName{SchemaName: "public", EscapedName: `"child"`}

	mkParent := func(payloadType, notesType string) schema.Table {
		return schema.Table{
			SchemaQualifiedName: parentTableName,
			Columns: []schema.Column{
				{Name: "id", Type: "integer", IsNullable: false},
				{Name: "payload", Type: payloadType, IsNullable: true},
				{Name: "notes", Type: notesType, IsNullable: true},
			},
			ReplicaIdentity: schema.ReplicaIdentityDefault,
		}
	}
	childTable := schema.Table{
		SchemaQualifiedName: childTableName,
		Columns: []schema.Column{
			{Name: "parent_id", Type: "integer", IsNullable: true},
		},
		ReplicaIdentity: schema.ReplicaIdentityDefault,
	}
	fk := schema.ForeignKeyConstraint{
		EscapedName:   `"child_parent_id_fkey"`,
		OwningTable:   childTableName,
		ForeignTable:  parentTableName,
		ConstraintDef: "FOREIGN KEY (parent_id) REFERENCES parent(id)",
		IsValid:       true,
	}
	pkWithInclude := schema.Index{
		OwningRelName: parentTableName,
		OwningRelKind: schema.RelKindOrdinaryTable,
		Name:          "parent_pkey",
		Columns:       []string{"id", "payload"},
		IsUnique:      true,
		Constraint: &schema.IndexConstraint{
			EscapedConstraintName: `"parent_pkey"`,
			Type:                  schema.PkIndexConstraintType,
			ConstraintDef:         "PRIMARY KEY (id) INCLUDE (payload)",
			IsLocal:               true,
		},
		GetIndexDefStmt: "CREATE UNIQUE INDEX parent_pkey ON public.parent USING btree (id) INCLUDE (payload)",
	}
	uniqueIdxWithInclude := schema.Index{
		OwningRelName:   parentTableName,
		OwningRelKind:   schema.RelKindOrdinaryTable,
		Name:            "parent_id_uidx",
		Columns:         []string{"id", "payload"},
		IsUnique:        true,
		GetIndexDefStmt: "CREATE UNIQUE INDEX parent_id_uidx ON public.parent USING btree (id) INCLUDE (payload)",
	}
	nonUniqueIdx := schema.Index{
		OwningRelName:   parentTableName,
		OwningRelKind:   schema.RelKindOrdinaryTable,
		Name:            "parent_notes_idx",
		Columns:         []string{"notes"},
		IsUnique:        false,
		GetIndexDefStmt: "CREATE INDEX parent_notes_idx ON public.parent USING btree (notes)",
	}

	extractDDLs := func(t *testing.T, oldSchema, newSchema schema.Schema) []string {
		t.Helper()
		sd, _, err := buildSchemaDiff(oldSchema, newSchema)
		require.NoError(t, err)
		stmts, err := newSchemaSQLGenerator(&deterministicRandReader{}, &planOptions{}).Alter(sd)
		require.NoError(t, err)
		ddls := make([]string, len(stmts))
		for i, s := range stmts {
			ddls[i] = s.DDL
		}
		return ddls
	}

	t.Run("PK INCLUDE column type change recreates dependent FK around ALTER COLUMN", func(t *testing.T) {
		oldSchema := schema.Schema{
			Tables:                []schema.Table{mkParent("integer", "text"), childTable},
			Indexes:               []schema.Index{pkWithInclude},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{fk},
		}
		newSchema := schema.Schema{
			Tables:                []schema.Table{mkParent("bigint", "text"), childTable},
			Indexes:               []schema.Index{pkWithInclude},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{fk},
		}
		ddls := extractDDLs(t, oldSchema, newSchema)
		assert.Equal(t, []string{
			`ALTER TABLE "public"."child" DROP CONSTRAINT "child_parent_id_fkey"`,
			`ALTER TABLE "public"."parent" ALTER COLUMN "payload" SET DATA TYPE bigint using "payload"::bigint`,
			`ANALYZE "public"."parent" ("payload")`,
			`ALTER TABLE "public"."child" ADD CONSTRAINT "child_parent_id_fkey" FOREIGN KEY (parent_id) REFERENCES parent(id) NOT VALID`,
			`ALTER TABLE "public"."child" VALIDATE CONSTRAINT "child_parent_id_fkey"`,
		}, ddls)
	})

	t.Run("UNIQUE index INCLUDE column type change recreates dependent FK around ALTER COLUMN", func(t *testing.T) {
		oldSchema := schema.Schema{
			Tables:                []schema.Table{mkParent("integer", "text"), childTable},
			Indexes:               []schema.Index{uniqueIdxWithInclude},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{fk},
		}
		newSchema := schema.Schema{
			Tables:                []schema.Table{mkParent("bigint", "text"), childTable},
			Indexes:               []schema.Index{uniqueIdxWithInclude},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{fk},
		}
		ddls := extractDDLs(t, oldSchema, newSchema)
		assert.Equal(t, []string{
			`ALTER TABLE "public"."child" DROP CONSTRAINT "child_parent_id_fkey"`,
			`ALTER TABLE "public"."parent" ALTER COLUMN "payload" SET DATA TYPE bigint using "payload"::bigint`,
			`ANALYZE "public"."parent" ("payload")`,
			`ALTER TABLE "public"."child" ADD CONSTRAINT "child_parent_id_fkey" FOREIGN KEY (parent_id) REFERENCES parent(id) NOT VALID`,
			`ALTER TABLE "public"."child" VALIDATE CONSTRAINT "child_parent_id_fkey"`,
		}, ddls)
	})

	t.Run("Self-referencing FK recreates around PK INCLUDE column type change", func(t *testing.T) {
		selfFK := schema.ForeignKeyConstraint{
			EscapedName:   `"parent_self_fkey"`,
			OwningTable:   parentTableName,
			ForeignTable:  parentTableName,
			ConstraintDef: "FOREIGN KEY (id) REFERENCES parent(id)",
			IsValid:       true,
		}
		oldSchema := schema.Schema{
			Tables:                []schema.Table{mkParent("integer", "text")},
			Indexes:               []schema.Index{pkWithInclude},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{selfFK},
		}
		newSchema := schema.Schema{
			Tables:                []schema.Table{mkParent("bigint", "text")},
			Indexes:               []schema.Index{pkWithInclude},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{selfFK},
		}
		ddls := extractDDLs(t, oldSchema, newSchema)
		assert.Equal(t, []string{
			`ALTER TABLE "public"."parent" DROP CONSTRAINT "parent_self_fkey"`,
			`ALTER TABLE "public"."parent" ALTER COLUMN "payload" SET DATA TYPE bigint using "payload"::bigint`,
			`ANALYZE "public"."parent" ("payload")`,
			`ALTER TABLE "public"."parent" ADD CONSTRAINT "parent_self_fkey" FOREIGN KEY (id) REFERENCES parent(id) NOT VALID`,
			`ALTER TABLE "public"."parent" VALIDATE CONSTRAINT "parent_self_fkey"`,
		}, ddls)
	})

	t.Run("Non-unique indexed column type change does not recreate FK", func(t *testing.T) {
		oldSchema := schema.Schema{
			Tables:                []schema.Table{mkParent("integer", "text"), childTable},
			Indexes:               []schema.Index{pkWithInclude, nonUniqueIdx},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{fk},
		}
		newSchema := schema.Schema{
			Tables:                []schema.Table{mkParent("integer", "character varying(255)"), childTable},
			Indexes:               []schema.Index{pkWithInclude, nonUniqueIdx},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{fk},
		}
		ddls := extractDDLs(t, oldSchema, newSchema)
		assert.Equal(t, []string{
			`ALTER TABLE "public"."parent" ALTER COLUMN "notes" SET DATA TYPE character varying(255) using "notes"::character varying(255)`,
			`ANALYZE "public"."parent" ("notes")`,
		}, ddls)
	})

	t.Run("Unrelated unique index column type change does not recreate FK", func(t *testing.T) {
		unrelatedUniqueIdx := schema.Index{
			OwningRelName:   parentTableName,
			OwningRelKind:   schema.RelKindOrdinaryTable,
			Name:            "parent_notes_uidx",
			Columns:         []string{"notes"},
			IsUnique:        true,
			GetIndexDefStmt: "CREATE UNIQUE INDEX parent_notes_uidx ON public.parent USING btree (notes)",
		}
		compositeUniqueIdx := schema.Index{
			OwningRelName:   parentTableName,
			OwningRelKind:   schema.RelKindOrdinaryTable,
			Name:            "parent_id_notes_uidx",
			Columns:         []string{"id", "notes"},
			IsUnique:        true,
			GetIndexDefStmt: "CREATE UNIQUE INDEX parent_id_notes_uidx ON public.parent USING btree (id, notes)",
		}
		oldSchema := schema.Schema{
			Tables:                []schema.Table{mkParent("integer", "text"), childTable},
			Indexes:               []schema.Index{pkWithInclude, unrelatedUniqueIdx, compositeUniqueIdx},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{fk},
		}
		newSchema := schema.Schema{
			Tables:                []schema.Table{mkParent("integer", "character varying(255)"), childTable},
			Indexes:               []schema.Index{pkWithInclude, unrelatedUniqueIdx, compositeUniqueIdx},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{fk},
		}
		ddls := extractDDLs(t, oldSchema, newSchema)
		assert.Equal(t, []string{
			`ALTER TABLE "public"."parent" ALTER COLUMN "notes" SET DATA TYPE character varying(255) using "notes"::character varying(255)`,
			`ANALYZE "public"."parent" ("notes")`,
		}, ddls)
	})

	t.Run("Referenced key column type change does not recreate FK", func(t *testing.T) {
		mkParentWithID := func(idType string) schema.Table {
			return schema.Table{
				SchemaQualifiedName: parentTableName,
				Columns: []schema.Column{
					{Name: "id", Type: idType, IsNullable: false},
					{Name: "payload", Type: "integer", IsNullable: true},
				},
				ReplicaIdentity: schema.ReplicaIdentityDefault,
			}
		}
		oldSchema := schema.Schema{
			Tables:                []schema.Table{mkParentWithID("integer"), childTable},
			Indexes:               []schema.Index{pkWithInclude},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{fk},
		}
		newSchema := schema.Schema{
			Tables:                []schema.Table{mkParentWithID("bigint"), childTable},
			Indexes:               []schema.Index{pkWithInclude},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{fk},
		}
		ddls := extractDDLs(t, oldSchema, newSchema)
		assert.Equal(t, []string{
			`ALTER TABLE "public"."parent" ALTER COLUMN "id" SET DATA TYPE bigint using "id"::bigint`,
			`ANALYZE "public"."parent" ("id")`,
		}, ddls)
	})

	t.Run("Child column type change runs after FK drop when parent INCLUDE column also changes", func(t *testing.T) {
		mkChild := func(parentIDType string) schema.Table {
			return schema.Table{
				SchemaQualifiedName: childTableName,
				Columns: []schema.Column{
					{Name: "parent_id", Type: parentIDType, IsNullable: true},
				},
				ReplicaIdentity: schema.ReplicaIdentityDefault,
			}
		}
		oldSchema := schema.Schema{
			Tables:                []schema.Table{mkParent("integer", "text"), mkChild("integer")},
			Indexes:               []schema.Index{pkWithInclude},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{fk},
		}
		newSchema := schema.Schema{
			Tables:                []schema.Table{mkParent("bigint", "text"), mkChild("bigint")},
			Indexes:               []schema.Index{pkWithInclude},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{fk},
		}
		ddls := extractDDLs(t, oldSchema, newSchema)
		require.NotEmpty(t, ddls)
		assert.Equal(t, `ALTER TABLE "public"."child" DROP CONSTRAINT "child_parent_id_fkey"`, ddls[0])
		assert.Equal(t, `ALTER TABLE "public"."child" ADD CONSTRAINT "child_parent_id_fkey" FOREIGN KEY (parent_id) REFERENCES parent(id) NOT VALID`, ddls[len(ddls)-2])
		assert.Equal(t, `ALTER TABLE "public"."child" VALIDATE CONSTRAINT "child_parent_id_fkey"`, ddls[len(ddls)-1])
	})

	t.Run("FK referencing partition drops before parent partitioned table ALTER", func(t *testing.T) {
		partitionedParentName := schema.SchemaQualifiedName{SchemaName: "public", EscapedName: `"parent_root"`}
		partitionName := schema.SchemaQualifiedName{SchemaName: "public", EscapedName: `"parent_p0"`}
		mkPartitionedParent := func(payloadType string) schema.Table {
			return schema.Table{
				SchemaQualifiedName: partitionedParentName,
				Columns: []schema.Column{
					{Name: "id", Type: "integer", IsNullable: false},
					{Name: "payload", Type: payloadType, IsNullable: true},
				},
				PartitionKeyDef: "LIST (id)",
				ReplicaIdentity: schema.ReplicaIdentityDefault,
			}
		}
		mkPartition := func(payloadType string) schema.Table {
			return schema.Table{
				SchemaQualifiedName: partitionName,
				ParentTable:         &partitionedParentName,
				Columns: []schema.Column{
					{Name: "id", Type: "integer", IsNullable: false},
					{Name: "payload", Type: payloadType, IsNullable: true},
				},
				ReplicaIdentity: schema.ReplicaIdentityDefault,
			}
		}
		partPK := schema.Index{
			OwningRelName: partitionName,
			OwningRelKind: schema.RelKindOrdinaryTable,
			Name:          "parent_p0_pkey",
			Columns:       []string{"id", "payload"},
			IsUnique:      true,
			Constraint: &schema.IndexConstraint{
				EscapedConstraintName: `"parent_p0_pkey"`,
				Type:                  schema.PkIndexConstraintType,
				ConstraintDef:         "PRIMARY KEY (id) INCLUDE (payload)",
				IsLocal:               true,
			},
			GetIndexDefStmt: "CREATE UNIQUE INDEX parent_p0_pkey ON public.parent_p0 USING btree (id) INCLUDE (payload)",
		}
		partFK := schema.ForeignKeyConstraint{
			EscapedName:   `"child_part_fkey"`,
			OwningTable:   childTableName,
			ForeignTable:  partitionName,
			ConstraintDef: "FOREIGN KEY (parent_id) REFERENCES parent_p0(id)",
			IsValid:       true,
		}
		oldSchema := schema.Schema{
			Tables:                []schema.Table{mkPartitionedParent("integer"), mkPartition("integer"), childTable},
			Indexes:               []schema.Index{partPK},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{partFK},
		}
		newSchema := schema.Schema{
			Tables:                []schema.Table{mkPartitionedParent("bigint"), mkPartition("bigint"), childTable},
			Indexes:               []schema.Index{partPK},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{partFK},
		}
		ddls := extractDDLs(t, oldSchema, newSchema)
		dropIdx := -1
		alterParentIdx := -1
		for i, d := range ddls {
			if d == `ALTER TABLE "public"."child" DROP CONSTRAINT "child_part_fkey"` {
				dropIdx = i
			}
			if strings.HasPrefix(d, `ALTER TABLE "public"."parent_root" ALTER COLUMN "payload"`) {
				alterParentIdx = i
			}
		}
		require.NotEqual(t, -1, dropIdx, "expected FK drop in %v", ddls)
		require.NotEqual(t, -1, alterParentIdx, "expected parent_root ALTER in %v", ddls)
		assert.Less(t, dropIdx, alterParentIdx, "FK drop must run before parent partitioned table ALTER: %v", ddls)
	})

	t.Run("Partial unique index INCLUDE column type change does not recreate FK", func(t *testing.T) {
		pkOnly := schema.Index{
			OwningRelName: parentTableName,
			OwningRelKind: schema.RelKindOrdinaryTable,
			Name:          "parent_pkey",
			Columns:       []string{"id"},
			IsUnique:      true,
			Constraint: &schema.IndexConstraint{
				EscapedConstraintName: `"parent_pkey"`,
				Type:                  schema.PkIndexConstraintType,
				ConstraintDef:         "PRIMARY KEY (id)",
				IsLocal:               true,
			},
			GetIndexDefStmt: "CREATE UNIQUE INDEX parent_pkey ON public.parent USING btree (id)",
		}
		partialUniqueIdxWithInclude := schema.Index{
			OwningRelName:   parentTableName,
			OwningRelKind:   schema.RelKindOrdinaryTable,
			Name:            "parent_id_partial_uidx",
			Columns:         []string{"id", "payload"},
			IsUnique:        true,
			GetIndexDefStmt: "CREATE UNIQUE INDEX parent_id_partial_uidx ON public.parent USING btree (id) INCLUDE (payload) WHERE (notes IS NOT NULL)",
		}
		oldSchema := schema.Schema{
			Tables:                []schema.Table{mkParent("integer", "text"), childTable},
			Indexes:               []schema.Index{pkOnly, partialUniqueIdxWithInclude},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{fk},
		}
		newSchema := schema.Schema{
			Tables:                []schema.Table{mkParent("bigint", "text"), childTable},
			Indexes:               []schema.Index{pkOnly, partialUniqueIdxWithInclude},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{fk},
		}
		ddls := extractDDLs(t, oldSchema, newSchema)
		assert.Equal(t, []string{
			`ALTER TABLE "public"."parent" ALTER COLUMN "payload" SET DATA TYPE bigint using "payload"::bigint`,
			`ANALYZE "public"."parent" ("payload")`,
		}, ddls)
	})

	t.Run("FK referencing nested leaf partition drops before root partitioned table ALTER", func(t *testing.T) {
		rootName := schema.SchemaQualifiedName{SchemaName: "public", EscapedName: `"parent_root"`}
		midName := schema.SchemaQualifiedName{SchemaName: "public", EscapedName: `"parent_mid"`}
		leafName := schema.SchemaQualifiedName{SchemaName: "public", EscapedName: `"parent_leaf"`}
		mkRoot := func(payloadType string) schema.Table {
			return schema.Table{
				SchemaQualifiedName: rootName,
				Columns: []schema.Column{
					{Name: "id", Type: "integer", IsNullable: false},
					{Name: "payload", Type: payloadType, IsNullable: true},
				},
				PartitionKeyDef: "LIST (id)",
				ReplicaIdentity: schema.ReplicaIdentityDefault,
			}
		}
		mkMid := func(payloadType string) schema.Table {
			return schema.Table{
				SchemaQualifiedName: midName,
				ParentTable:         &rootName,
				Columns: []schema.Column{
					{Name: "id", Type: "integer", IsNullable: false},
					{Name: "payload", Type: payloadType, IsNullable: true},
				},
				PartitionKeyDef: "LIST (id)",
				ReplicaIdentity: schema.ReplicaIdentityDefault,
			}
		}
		mkLeaf := func(payloadType string) schema.Table {
			return schema.Table{
				SchemaQualifiedName: leafName,
				ParentTable:         &midName,
				Columns: []schema.Column{
					{Name: "id", Type: "integer", IsNullable: false},
					{Name: "payload", Type: payloadType, IsNullable: true},
				},
				ReplicaIdentity: schema.ReplicaIdentityDefault,
			}
		}
		leafPK := schema.Index{
			OwningRelName: leafName,
			OwningRelKind: schema.RelKindOrdinaryTable,
			Name:          "parent_leaf_pkey",
			Columns:       []string{"id", "payload"},
			IsUnique:      true,
			Constraint: &schema.IndexConstraint{
				EscapedConstraintName: `"parent_leaf_pkey"`,
				Type:                  schema.PkIndexConstraintType,
				ConstraintDef:         "PRIMARY KEY (id) INCLUDE (payload)",
				IsLocal:               true,
			},
			GetIndexDefStmt: "CREATE UNIQUE INDEX parent_leaf_pkey ON public.parent_leaf USING btree (id) INCLUDE (payload)",
		}
		leafFK := schema.ForeignKeyConstraint{
			EscapedName:   `"child_leaf_fkey"`,
			OwningTable:   childTableName,
			ForeignTable:  leafName,
			ConstraintDef: "FOREIGN KEY (parent_id) REFERENCES parent_leaf(id)",
			IsValid:       true,
		}
		oldSchema := schema.Schema{
			Tables:                []schema.Table{mkRoot("integer"), mkMid("integer"), mkLeaf("integer"), childTable},
			Indexes:               []schema.Index{leafPK},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{leafFK},
		}
		newSchema := schema.Schema{
			Tables:                []schema.Table{mkRoot("bigint"), mkMid("bigint"), mkLeaf("bigint"), childTable},
			Indexes:               []schema.Index{leafPK},
			ForeignKeyConstraints: []schema.ForeignKeyConstraint{leafFK},
		}
		ddls := extractDDLs(t, oldSchema, newSchema)
		dropIdx := -1
		alterRootIdx := -1
		for i, d := range ddls {
			if d == `ALTER TABLE "public"."child" DROP CONSTRAINT "child_leaf_fkey"` {
				dropIdx = i
			}
			if strings.HasPrefix(d, `ALTER TABLE "public"."parent_root" ALTER COLUMN "payload"`) {
				alterRootIdx = i
			}
		}
		require.NotEqual(t, -1, dropIdx, "expected FK drop in %v", ddls)
		require.NotEqual(t, -1, alterRootIdx, "expected parent_root ALTER in %v", ddls)
		assert.Less(t, dropIdx, alterRootIdx, "FK drop must run before root partitioned table ALTER: %v", ddls)
	})
}
