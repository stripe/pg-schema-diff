package diff

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stripe/pg-schema-diff/internal/schema"
)

// Postgres ships a single text search parser, so a parser change cannot be exercised by an acceptance test.
func TestTextSearchConfigParserChangeRecreates(t *testing.T) {
	name := schema.SchemaQualifiedName{SchemaName: "public", EscapedName: `"cfg"`}
	mappings := []schema.TextSearchConfigMapping{{
		TokenType:    "word",
		Dictionaries: []schema.SchemaQualifiedName{{SchemaName: "pg_catalog", EscapedName: `"simple"`}},
	}}
	old := schema.TextSearchConfig{
		SchemaQualifiedName: name,
		Parser:              schema.SchemaQualifiedName{SchemaName: "pg_catalog", EscapedName: `"default"`},
		Mappings:            mappings,
	}
	updated := old
	updated.Parser = schema.SchemaQualifiedName{SchemaName: "public", EscapedName: `"my_parser"`}

	stmts, err := (&textSearchConfigSQLGenerator{}).Alter(textSearchConfigDiff{oldAndNew[schema.TextSearchConfig]{old: old, new: updated}})
	require.NoError(t, err)
	var ddl []string
	for _, s := range stmts {
		ddl = append(ddl, s.DDL)
	}
	assert.Equal(t, []string{
		`DROP TEXT SEARCH CONFIGURATION "public"."cfg"`,
		`CREATE TEXT SEARCH CONFIGURATION "public"."cfg" (PARSER = "public"."my_parser")`,
		`ALTER TEXT SEARCH CONFIGURATION "public"."cfg" ADD MAPPING FOR word WITH "pg_catalog"."simple"`,
	}, ddl)
}
