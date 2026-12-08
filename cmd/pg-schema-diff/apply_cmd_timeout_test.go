package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/stripe/pg-schema-diff/pkg/diff"
)

func TestSessionTimeoutStatements(t *testing.T) {
	statementTimeoutSQL, lockTimeoutSQL := sessionTimeoutStatements(diff.Statement{
		DDL:         "CREATE INDEX CONCURRENTLY foo_idx ON public.foo USING btree (bar)",
		Timeout:     20 * time.Minute,
		LockTimeout: 3 * time.Second,
	})
	assert.Equal(t, "SET SESSION statement_timeout = 1200000", statementTimeoutSQL)
	assert.Equal(t, "SET SESSION lock_timeout = 3000", lockTimeoutSQL)
}
