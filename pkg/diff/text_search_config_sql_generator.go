package diff

import (
	"fmt"
	"slices"
	"strings"

	"github.com/stripe/pg-schema-diff/internal/schema"
)

// textSearchConfigSQLGenerator is a SQL generator for text search configurations. Like enumSQLGenerator, it is a
// sqlGenerator rather than a sqlVertexGenerator: configurations are created before, and dropped after, every
// statement in the SQL graph. Text search dictionaries and parsers themselves are not managed; they come from
// Postgres or from extensions.
type textSearchConfigSQLGenerator struct{}

func (g *textSearchConfigSQLGenerator) Add(cfg schema.TextSearchConfig) ([]Statement, error) {
	stmts := []Statement{{
		DDL:         fmt.Sprintf("CREATE TEXT SEARCH CONFIGURATION %s (PARSER = %s)", cfg.GetFQEscapedName(), cfg.Parser.GetFQEscapedName()),
		Timeout:     statementTimeoutDefault,
		LockTimeout: lockTimeoutDefault,
	}}
	// A new configuration has no mappings. Token types sharing a dictionary list share a statement, as in pg_dump.
	return append(stmts, buildTextSearchMappingStatements(cfg, "ADD", cfg.Mappings)...), nil
}

func (g *textSearchConfigSQLGenerator) Delete(cfg schema.TextSearchConfig) ([]Statement, error) {
	return []Statement{{
		DDL:         fmt.Sprintf("DROP TEXT SEARCH CONFIGURATION %s", cfg.GetFQEscapedName()),
		Timeout:     statementTimeoutDefault,
		LockTimeout: lockTimeoutDefault,
	}}, nil
}

func (g *textSearchConfigSQLGenerator) Alter(diff textSearchConfigDiff) ([]Statement, error) {
	if diff.old.Parser != diff.new.Parser {
		// The parser cannot be altered. As with enums, re-creating is pushed into the alter statements; it fails if
		// anything still uses the configuration, which plan validation will catch.
		deletes, err := g.Delete(diff.old)
		if err != nil {
			return nil, fmt.Errorf("generating delete statements: %w", err)
		}
		adds, err := g.Add(diff.new)
		if err != nil {
			return nil, fmt.Errorf("generating add statements: %w", err)
		}
		return append(deletes, adds...), nil
	}

	oldByToken := make(map[string]schema.TextSearchConfigMapping)
	for _, m := range diff.old.Mappings {
		oldByToken[m.TokenType] = m
	}
	newTokens := make(map[string]bool)
	var added, changed []schema.TextSearchConfigMapping
	for _, m := range diff.new.Mappings {
		newTokens[m.TokenType] = true
		old, ok := oldByToken[m.TokenType]
		switch {
		case !ok:
			added = append(added, m)
		case !slices.Equal(old.Dictionaries, m.Dictionaries):
			changed = append(changed, m)
		}
	}
	var dropped []string
	for _, m := range diff.old.Mappings {
		if !newTokens[m.TokenType] {
			dropped = append(dropped, m.TokenType)
		}
	}

	var stmts []Statement
	if len(dropped) > 0 {
		stmts = append(stmts, Statement{
			DDL:         fmt.Sprintf("ALTER TEXT SEARCH CONFIGURATION %s DROP MAPPING FOR %s", diff.new.GetFQEscapedName(), strings.Join(dropped, ", ")),
			Timeout:     statementTimeoutDefault,
			LockTimeout: lockTimeoutDefault,
		})
	}
	stmts = append(stmts, buildTextSearchMappingStatements(diff.new, "ALTER", changed)...)
	stmts = append(stmts, buildTextSearchMappingStatements(diff.new, "ADD", added)...)
	return stmts, nil
}

// buildTextSearchMappingStatements returns one "<verb> MAPPING FOR ... WITH ..." per distinct dictionary list.
func buildTextSearchMappingStatements(cfg schema.TextSearchConfig, verb string, mappings []schema.TextSearchConfigMapping) []Statement {
	var order []string
	tokensByDicts := make(map[string][]string)
	for _, m := range mappings {
		var dicts []string
		for _, d := range m.Dictionaries {
			dicts = append(dicts, d.GetFQEscapedName())
		}
		key := strings.Join(dicts, ", ")
		if _, seen := tokensByDicts[key]; !seen {
			order = append(order, key)
		}
		tokensByDicts[key] = append(tokensByDicts[key], m.TokenType)
	}
	var stmts []Statement
	for _, dicts := range order {
		stmts = append(stmts, Statement{
			DDL: fmt.Sprintf("ALTER TEXT SEARCH CONFIGURATION %s %s MAPPING FOR %s WITH %s",
				cfg.GetFQEscapedName(), verb, strings.Join(tokensByDicts[dicts], ", "), dicts),
			Timeout:     statementTimeoutDefault,
			LockTimeout: lockTimeoutDefault,
		})
	}
	return stmts
}
