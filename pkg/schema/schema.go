package schema

import (
	"context"
	"fmt"

	internalschema "github.com/stripe/pg-schema-diff/internal/schema"
	"github.com/stripe/pg-schema-diff/pkg/sqldb"
)

type GetSchemaOpt = internalschema.GetSchemaOpt

var (
	WithIncludeSchemas = internalschema.WithIncludeSchemas
	WithExcludeSchemas = internalschema.WithExcludeSchemas
)

// GetSchemaHash returns the schema hash for comparison with a migration plan.
// Pass a *sql.DB, idle *sql.Conn, *sql.Tx, or a wrapper exposing BeginTx as described by [sqldb.Queryable].
func GetSchemaHash(ctx context.Context, queryable sqldb.Queryable, opts ...GetSchemaOpt) (string, error) {
	schema, err := internalschema.GetSchema(ctx, queryable, opts...)
	if err != nil {
		return "", fmt.Errorf("getting public schema: %w", err)
	}
	hash, err := schema.Hash()
	if err != nil {
		return "", fmt.Errorf("hashing schema: %w", err)
	}

	return hash, nil
}
