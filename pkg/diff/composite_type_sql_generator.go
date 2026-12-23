package diff

import (
	"fmt"
	"strings"

	"github.com/stripe/pg-schema-diff/internal/schema"
)

// compositeTypeSQLGenerator is a SQL generator for stand-alone composite types. Like enumSQLGenerator, it is a
// sqlGenerator rather than a sqlVertexGenerator: composite types are created before, and dropped after, every
// statement in the SQL graph. Composite types whose attributes use other composite types are created in name order,
// so such a type must sort after the types it uses.
type compositeTypeSQLGenerator struct{}

func (g *compositeTypeSQLGenerator) Add(compositeType schema.CompositeType) ([]Statement, error) {
	var attrs []string
	for _, attr := range compositeType.Attributes {
		attrs = append(attrs, buildCompositeTypeAttributeDef(attr))
	}
	return []Statement{{
		DDL:         fmt.Sprintf("CREATE TYPE %s AS (%s)", compositeType.GetFQEscapedName(), strings.Join(attrs, ", ")),
		Timeout:     statementTimeoutDefault,
		LockTimeout: lockTimeoutDefault,
	}}, nil
}

func (g *compositeTypeSQLGenerator) Delete(compositeType schema.CompositeType) ([]Statement, error) {
	return []Statement{{
		DDL:         fmt.Sprintf("DROP TYPE %s", compositeType.GetFQEscapedName()),
		Timeout:     statementTimeoutDefault,
		LockTimeout: lockTimeoutDefault,
	}}, nil
}

func (g *compositeTypeSQLGenerator) Alter(diff compositeTypeDiff) ([]Statement, error) {
	oldAttrs := buildCompositeTypeAttributesByName(diff.old.Attributes)
	newAttrs := buildCompositeTypeAttributesByName(diff.new.Attributes)

	if !canAlterCompositeTypeInPlace(diff.old.Attributes, diff.new.Attributes, newAttrs) {
		// ALTER TYPE can only append attributes, so a reordering needs the type re-created. As with enums, this is
		// pushed into the alter statements, and it fails if the type is still in use; plan validation will catch that.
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

	var actions []string
	var hazards []MigrationHazard
	for _, attr := range diff.old.Attributes {
		if _, ok := newAttrs[attr.Name]; !ok {
			actions = append(actions, fmt.Sprintf("DROP ATTRIBUTE %s", schema.EscapeIdentifier(attr.Name)))
			hazards = append(hazards, MigrationHazard{
				Type:    MigrationHazardTypeDeletesData,
				Message: "Deletes the attribute's values wherever the type is used",
			})
		}
	}
	for _, attr := range diff.new.Attributes {
		oldAttr, ok := oldAttrs[attr.Name]
		if !ok {
			actions = append(actions, fmt.Sprintf("ADD ATTRIBUTE %s", buildCompositeTypeAttributeDef(attr)))
			continue
		}
		if oldAttr != attr {
			actions = append(actions, fmt.Sprintf("ALTER ATTRIBUTE %s SET DATA TYPE %s", schema.EscapeIdentifier(attr.Name), buildCompositeTypeAttributeTypeDef(attr)))
		}
	}
	if len(actions) == 0 {
		return nil, nil
	}
	return []Statement{{
		DDL:         fmt.Sprintf("ALTER TYPE %s %s", diff.new.GetFQEscapedName(), strings.Join(actions, ", ")),
		Timeout:     statementTimeoutDefault,
		LockTimeout: lockTimeoutDefault,
		Hazards:     hazards,
	}}, nil
}

// canAlterCompositeTypeInPlace reports whether ALTER TYPE can reach the new attribute list. ADD ATTRIBUTE appends,
// so the attributes kept from the old type must be a prefix of the new list, in their old order.
func canAlterCompositeTypeInPlace(oldAttrs, newAttrs []schema.CompositeTypeAttribute, newByName map[string]schema.CompositeTypeAttribute) bool {
	i := 0
	for _, attr := range oldAttrs {
		if _, kept := newByName[attr.Name]; !kept {
			continue
		}
		if i >= len(newAttrs) || newAttrs[i].Name != attr.Name {
			return false
		}
		i++
	}
	return true
}

func buildCompositeTypeAttributesByName(attrs []schema.CompositeTypeAttribute) map[string]schema.CompositeTypeAttribute {
	out := make(map[string]schema.CompositeTypeAttribute, len(attrs))
	for _, attr := range attrs {
		out[attr.Name] = attr
	}
	return out
}

func buildCompositeTypeAttributeDef(attr schema.CompositeTypeAttribute) string {
	return fmt.Sprintf("%s %s", schema.EscapeIdentifier(attr.Name), buildCompositeTypeAttributeTypeDef(attr))
}

func buildCompositeTypeAttributeTypeDef(attr schema.CompositeTypeAttribute) string {
	if attr.Collation.IsEmpty() {
		return attr.Type
	}
	return fmt.Sprintf("%s COLLATE %s", attr.Type, attr.Collation.GetFQEscapedName())
}
