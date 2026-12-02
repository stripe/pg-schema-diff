package schema

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestEscapeLiteral(t *testing.T) {
	for _, tc := range []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "simple value",
			input:    "red",
			expected: "'red'",
		},
		{
			name:     "value with single quote",
			input:    "it's",
			expected: "'it''s'",
		},
		{
			name:     "value with multiple single quotes",
			input:    "it's a 'test'",
			expected: "'it''s a ''test'''",
		},
		{
			name:     "empty string",
			input:    "",
			expected: "''",
		},
		{
			// A backslash is an escape character inside '...' when standard_conforming_strings=off,
			// so any literal containing one must use E'...' with the backslash doubled. E'...' is
			// interpreted identically regardless of the standard_conforming_strings setting.
			name:     "value with backslash",
			input:    `back\slash`,
			expected: `E'back\\slash'`,
		},
		{
			name:     "value that is only a backslash",
			input:    `\`,
			expected: `E'\\'`,
		},
		{
			name:     "value with trailing backslash",
			input:    `trailing\`,
			expected: `E'trailing\\'`,
		},
		{
			name:     "value with consecutive backslashes",
			input:    `a\\b`,
			expected: `E'a\\\\b'`,
		},
		{
			name:     "value with backslash and single quote",
			input:    `it\'s`,
			expected: `E'it\\''s'`,
		},
		{
			// With standard_conforming_strings=off, `'\'' ...'` is parsed as: string `'` followed by
			// attacker-controlled SQL. The backslash must be doubled so the quote stays inside the literal.
			name:     "SQL injection attempt via backslash-quote",
			input:    `\'); DROP TABLE foo; --`,
			expected: `E'\\''); DROP TABLE foo; --'`,
		},
		{
			name:     "backslash with null byte stripped",
			input:    "a\\\x00b",
			expected: `E'a\\b'`,
		},
		{
			name:     "value with null byte stripped",
			input:    "null\x00byte",
			expected: "'nullbyte'",
		},
		{
			name:     "SQL injection attempt via single quote",
			input:    "x'); DROP TABLE foo; --",
			expected: "'x''); DROP TABLE foo; --'",
		},
		{
			name:     "COPY TO PROGRAM injection attempt",
			input:    "x'); COPY(SELECT 1)TO PROGRAM 'id>/tmp/pwned'; --",
			expected: "'x''); COPY(SELECT 1)TO PROGRAM ''id>/tmp/pwned''; --'",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, EscapeLiteral(tc.input))
		})
	}
}

func TestBuildProcName(t *testing.T) {
	for _, tc := range []struct {
		name            string
		procName        string
		identityArgs    string
		schemaName      string
		expectedEscaped string
	}{
		{
			name:            "simple function",
			procName:        "add",
			identityArgs:    "integer, integer",
			schemaName:      "public",
			expectedEscaped: `"add"(integer, integer)`,
		},
		{
			name:            "function name with embedded double quote",
			procName:        `evil"func`,
			identityArgs:    "integer",
			schemaName:      "public",
			expectedEscaped: `"evil""func"(integer)`,
		},
		{
			name:            "injection attempt via double quote",
			procName:        `x"; DROP TABLE foo; --`,
			identityArgs:    "",
			schemaName:      "public",
			expectedEscaped: `"x""; DROP TABLE foo; --"()`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := buildProcName(tc.procName, tc.identityArgs, tc.schemaName)
			assert.Equal(t, tc.schemaName, result.SchemaName)
			assert.Equal(t, tc.expectedEscaped, result.EscapedName)
		})
	}
}
