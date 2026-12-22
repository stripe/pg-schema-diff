package schema

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v4"
	"github.com/mitchellh/hashstructure/v2"
	"github.com/stripe/pg-schema-diff/internal/queries"
)

type (
	// Object represents a resource in a schema (table, column, index...)
	Object interface {
		// GetName is used to identify the old and new versions of a schema object between the old and new schemas
		// If the name is not present in the old schema objects list, then it is added
		// If the name is not present in the new schemas objects list, then it is removed
		// Otherwise, it has persisted across two schemas and is possibly altered
		//
		// GetName should be qualified with the schema name.
		GetName() string
	}

	// SchemaQualifiedName represents a schema object name scoped within a schema
	SchemaQualifiedName struct {
		SchemaName string
		// EscapedName is the name of the object. It should already be escaped
		// We take an escaped name because there are weird exceptions, like functions, where we can't just
		// surround the name in quotes
		EscapedName string
	}
)

func (o SchemaQualifiedName) GetName() string {
	return o.GetFQEscapedName()
}

// GetFQEscapedName gets the fully-qualified, escaped name of the schema object, including the schema name
func (o SchemaQualifiedName) GetFQEscapedName() string {
	return fmt.Sprintf("%s.%s", EscapeIdentifier(o.SchemaName), o.EscapedName)
}

func (o SchemaQualifiedName) IsEmpty() bool {
	return len(o.SchemaName) == 0
}

// Schema is the schema of the database, not just a single Postgres schema.
type Schema struct {
	NamedSchemas          []NamedSchema
	Extensions            []Extension
	Enums                 []Enum
	Tables                []Table
	Indexes               []Index
	ForeignKeyConstraints []ForeignKeyConstraint
	Sequences             []Sequence
	Functions             []Function
	Procedures            []Procedure
	Triggers              []Trigger
	Views                 []View
	MaterializedViews     []MaterializedView
}

// Normalize normalizes the schema (alphabetically sorts tables and columns in tables).
// Useful for hashing and testing.
func (s Schema) Normalize() Schema {
	s.NamedSchemas = sortSchemaObjectsByName(s.NamedSchemas)
	s.Extensions = sortSchemaObjectsByName(s.Extensions)
	s.Enums = sortSchemaObjectsByName(s.Enums)

	var normTables []Table
	for _, t := range sortSchemaObjectsByName(s.Tables) {
		normTables = append(normTables, normalizeTable(t))
	}
	s.Tables = normTables

	s.Indexes = sortSchemaObjectsByName(s.Indexes)
	s.ForeignKeyConstraints = sortSchemaObjectsByName(s.ForeignKeyConstraints)
	s.Sequences = sortSchemaObjectsByName(s.Sequences)

	var normFunctions []Function
	for _, function := range sortSchemaObjectsByName(s.Functions) {
		function.DependsOnFunctions = sortSchemaObjectsByName(function.DependsOnFunctions)
		normFunctions = append(normFunctions, function)
	}
	s.Functions = normFunctions

	s.Procedures = sortSchemaObjectsByName(s.Procedures)
	s.Triggers = sortSchemaObjectsByName(s.Triggers)

	var normViews []View
	for _, v := range sortSchemaObjectsByName(s.Views) {
		normViews = append(normViews, normalizeView(v))
	}
	s.Views = normViews

	var normMaterializedViews []MaterializedView
	for _, mv := range sortSchemaObjectsByName(s.MaterializedViews) {
		normMaterializedViews = append(normMaterializedViews, normalizeMaterializedView(mv))
	}
	s.MaterializedViews = normMaterializedViews

	return s
}

func normalizeTable(t Table) Table {
	// Don't normalize columns order. their order is derived from the postgres catalogs
	// (relevant to data packing)
	var normCheckConstraints []CheckConstraint
	for _, checkConstraint := range sortSchemaObjectsByName(t.CheckConstraints) {
		checkConstraint.DependsOnFunctions = sortSchemaObjectsByName(checkConstraint.DependsOnFunctions)
		checkConstraint.KeyColumns = sortByKey(checkConstraint.KeyColumns, func(s string) string {
			return s
		})
		normCheckConstraints = append(normCheckConstraints, checkConstraint)
	}
	t.CheckConstraints = normCheckConstraints

	var normPolicies []Policy
	for _, p := range sortSchemaObjectsByName(t.Policies) {
		p.AppliesTo = sortByKey(p.AppliesTo, func(s string) string {
			return s
		})
		p.Columns = sortByKey(p.Columns, func(s string) string {
			return s
		})
		normPolicies = append(normPolicies, p)
	}
	t.Policies = normPolicies

	t.Privileges = sortSchemaObjectsByName(t.Privileges)

	return t
}

func normalizeView(v View) View {
	var normTableDeps []TableDependency
	for _, d := range sortSchemaObjectsByName(v.TableDependencies) {
		d.Columns = sortByKey(d.Columns, func(s string) string { return s })
		normTableDeps = append(normTableDeps, d)
	}
	v.TableDependencies = normTableDeps
	return v
}

func normalizeMaterializedView(mv MaterializedView) MaterializedView {
	var normTableDeps []TableDependency
	for _, d := range sortSchemaObjectsByName(mv.TableDependencies) {
		d.Columns = sortByKey(d.Columns, func(s string) string { return s })
		normTableDeps = append(normTableDeps, d)
	}
	mv.TableDependencies = normTableDeps
	return mv
}

// sortSchemaObjectsByName returns a (copied) sorted list of schema objects.
func sortSchemaObjectsByName[S Object](vals []S) []S {
	return sortByKey(vals, func(v S) string {
		return v.GetName()
	})
}

func sortByKey[S any](vals []S, getValFn func(S) string) []S {
	clonedVals := make([]S, len(vals))
	copy(clonedVals, vals)
	sort.Slice(clonedVals, func(i, j int) bool {
		return getValFn(clonedVals[i]) < getValFn(clonedVals[j])
	})
	return clonedVals
}

func (s Schema) Hash() (string, error) {
	// alternatively, we can print the struct as a string and hash it
	hashVal, err := hashstructure.Hash(s.Normalize(), hashstructure.FormatV2, nil)
	if err != nil {
		return "", fmt.Errorf("hashing schema: %w", err)
	}
	return fmt.Sprintf("%x", hashVal), nil
}

type ReplicaIdentity string

const (
	ReplicaIdentityDefault ReplicaIdentity = "d"
	ReplicaIdentityNothing ReplicaIdentity = "n"
	ReplicaIdentityFull    ReplicaIdentity = "f"
	ReplicaIdentityIndex   ReplicaIdentity = "i"
)

// NamedSchema represents a schema in the database. We call it NamedSchema to distinguish it from the Postgres Database
// schema
type NamedSchema struct {
	Name string
}

func (n NamedSchema) GetName() string {
	return n.Name
}

type Extension struct {
	SchemaQualifiedName
	Version string
}

type Enum struct {
	SchemaQualifiedName
	Labels []string
}

type Table struct {
	SchemaQualifiedName
	Columns          []Column
	CheckConstraints []CheckConstraint
	Policies         []Policy
	Privileges       []TablePrivilege
	ReplicaIdentity  ReplicaIdentity
	RLSEnabled       bool
	RLSForced        bool

	// PartitionKeyDef is the output of Pg function pg_get_partkeydef:
	// PARTITION BY $PartitionKeyDef
	// If empty, then the table is not partitioned
	PartitionKeyDef string

	ParentTable *SchemaQualifiedName
	ForValues   string
}

func (t Table) IsPartitioned() bool {
	return len(t.PartitionKeyDef) > 0
}

// IsPartition returns whether the table is a partition.
// It represents a mismatch in modeling because the ForValues and ParentTable are stored separately.
// Instead, the fields should be stored under the same struct as a nilable pointer, and this function should be deleted.
func (t Table) IsPartition() bool {
	return t.ParentTable != nil
}

// TablePrivilege represents a privilege granted on a table
type TablePrivilege struct {
	// Grantee is the role that has the privilege. Empty string means PUBLIC.
	Grantee string
	// Privilege is the type of privilege (SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER)
	Privilege string
	// IsGrantable indicates if the grantee can grant this privilege to others (WITH GRANT OPTION)
	IsGrantable bool
}

func (p TablePrivilege) GetName() string {
	grantee := p.Grantee
	if grantee == "" {
		grantee = "PUBLIC"
	}
	return fmt.Sprintf("%s:%s", grantee, p.Privilege)
}

type ColumnIdentityType string

const (
	ColumnIdentityTypeAlways    = "a"
	ColumnIdentityTypeByDefault = "d"
)

type (
	ColumnIdentity struct {
		Type       ColumnIdentityType
		MinValue   int64
		MaxValue   int64
		StartValue int64
		Increment  int64
		CacheSize  int64
		Cycle      bool
	}

	Column struct {
		Name      string
		Type      string
		Collation SchemaQualifiedName
		// If the column has a default value, this will be a SQL string representing that value.
		// Examples:
		//   ''::text
		//   CURRENT_TIMESTAMP
		// If empty, indicates that there is no default value.
		Default string
		// If the column is a generated column, this will be true.
		IsGenerated bool
		// If the column is a generated column, this will be the generation expression.
		// Examples:
		//   to_tsvector('simple', title || ' ' || coalesce(artist, ''))
		//   (price * 1.1)
		// Only populated if IsGenerated is true.
		GenerationExpression string
		IsNullable           bool
		// HasMissingValOptimization refers to the 'attmissingval' optimization for adding columns with a default.
		HasMissingValOptimization bool
		// Size is the number of bytes required to store the value.
		// It is used for data-packing purposes
		Size     int
		Identity *ColumnIdentity
	}
)

func (c Column) GetName() string {
	return c.Name
}

func (c Column) IsCollated() bool {
	return !c.Collation.IsEmpty()
}

var (
	// The first matching group is the "CREATE [UNIQUE] INDEX ". UNIQUE is an optional match
	// because only UNIQUE indices will have the UNIQUE keyword in their pg_get_indexdef statement
	//
	// The third matching group is the rest of the statement
	idxToConcurrentlyRegex = regexp.MustCompile("^(CREATE (UNIQUE )?INDEX )(.*)$")
)

// GetIndexDefStatement is the output of pg_getindexdef. It is a `CREATE INDEX` statement that will re-create
// the index. This statement does not contain `CONCURRENTLY`.
// For unique indexes, it does contain `UNIQUE`
// For partitioned tables, it does contain `ONLY`
type GetIndexDefStatement string

func (i GetIndexDefStatement) ToCreateIndexConcurrently() (string, error) {
	if !idxToConcurrentlyRegex.MatchString(string(i)) {
		return "", fmt.Errorf("%s follows an unexpected structure", i)
	}
	return idxToConcurrentlyRegex.ReplaceAllString(string(i), "${1}CONCURRENTLY ${3}"), nil
}

type (
	IndexConstraintType string
	RelKind             string

	// IndexConstraint informally represents a constraint that is always 1:1 with an index, i.e.,
	// primary and unique constraints. It's easiest to just treat these like a property of the index rather than
	// a separate entity
	IndexConstraint struct {
		Type                  IndexConstraintType
		EscapedConstraintName string
		ConstraintDef         string
		IsLocal               bool
	}

	Index struct {
		// Name is the name of the index. We don't store the schema because the schema is just the schema of the table.
		// Referencing the name is an anti-pattern because it is not qualified. Use should use GetSchemaQualifiedName instead.
		Name string
		// OwningRelName refers to the owning table or materialized view.
		OwningRelName SchemaQualifiedName
		// OwningRelKind is the relkind of the owning relation.
		OwningRelKind RelKind
		Columns       []string
		IsInvalid     bool
		IsUnique      bool

		Constraint *IndexConstraint

		// GetIndexDefStmt is the output of pg_getindexdef
		GetIndexDefStmt GetIndexDefStatement

		ParentIdx *SchemaQualifiedName
	}
)

const (
	PkIndexConstraintType IndexConstraintType = "p"

	RelKindOrdinaryTable    RelKind = "r"
	RelKindPartitionedTable RelKind = "p"
	RelKindMaterializedView RelKind = "m"
)

func (i Index) GetName() string {
	return i.GetSchemaQualifiedName().GetFQEscapedName()
}

func (i Index) GetSchemaQualifiedName() SchemaQualifiedName {
	return SchemaQualifiedName{
		SchemaName:  i.OwningRelName.SchemaName,
		EscapedName: EscapeIdentifier(i.Name),
	}
}

func (i Index) IsPk() bool {
	return i.Constraint != nil && i.Constraint.Type == PkIndexConstraintType
}

type CheckConstraint struct {
	Name string
	// KeyColumns are the columns that the constraint applies to
	KeyColumns         []string
	Expression         string
	IsValid            bool
	IsInheritable      bool
	DependsOnFunctions []SchemaQualifiedName
}

func (c CheckConstraint) GetName() string {
	return c.Name
}

type ForeignKeyConstraint struct {
	EscapedName   string
	OwningTable   SchemaQualifiedName
	ForeignTable  SchemaQualifiedName
	ConstraintDef string
	IsValid       bool
}

func (f ForeignKeyConstraint) GetName() string {
	return f.OwningTable.GetFQEscapedName() + "-" + f.EscapedName
}

type (
	// SequenceOwner represents the owner of a sequence.
	SequenceOwner struct {
		TableName  SchemaQualifiedName
		ColumnName string
	}

	Sequence struct {
		SchemaQualifiedName
		Owner      *SequenceOwner
		Type       string
		StartValue int64
		Increment  int64
		MaxValue   int64
		MinValue   int64
		CacheSize  int64
		Cycle      bool
	}
)

type Function struct {
	SchemaQualifiedName
	// FunctionDef is the statement required to completely (re)create
	// the function, as returned by `pg_get_functiondef`. It is a CREATE OR REPLACE
	// statement
	FunctionDef string
	// Language is the language of the function. This is relevant in determining if we
	// can track the dependencies of the function (or not)
	Language           string
	DependsOnFunctions []SchemaQualifiedName
}

type Procedure struct {
	SchemaQualifiedName
	// Def is the statement required to completely (re)create
	// the procedure, as returned by `pg_get_functiondef`. It is a CREATE OR REPLACE
	// statement.
	Def string
}

var (
	// The first matching group is the "CREATE ". The second matching group is the rest of the statement
	triggerToOrReplaceRegex = regexp.MustCompile("^(CREATE )(.*)$")
)

// GetTriggerDefStatement is the output of pg_get_triggerdef. It is a `CREATE TRIGGER` statement that will create
// the trigger. This statement does not contain `OR REPLACE`
type GetTriggerDefStatement string

func (g GetTriggerDefStatement) ToCreateOrReplace() (string, error) {
	if !triggerToOrReplaceRegex.MatchString(string(g)) {
		return "", fmt.Errorf("%s follows an unexpected structure", g)
	}
	return triggerToOrReplaceRegex.ReplaceAllString(string(g), "${1}OR REPLACE ${2}"), nil
}

// PolicyCmd represents the polcmd value in the pg_policy system catalog.
// See docs for possible values: https://www.postgresql.org/docs/current/catalog-pg-policy.html#CATALOG-PG-POLICY
type PolicyCmd string

const (
	SelectPolicyCmd PolicyCmd = "r"
	InsertPolicyCmd PolicyCmd = "a"
	UpdatePolicyCmd PolicyCmd = "w"
	DeletePolicyCmd PolicyCmd = "d"
	AllPolicyCmd    PolicyCmd = "*"
)

type Policy struct {
	EscapedName     string
	IsPermissive    bool
	AppliesTo       []string
	Cmd             PolicyCmd
	CheckExpression string
	UsingExpression string
	// Columns are the columns that the policy applies to.
	Columns []string
}

func (p Policy) GetName() string {
	return p.EscapedName
}

type Trigger struct {
	EscapedName string
	OwningTable SchemaQualifiedName
	Function    SchemaQualifiedName
	// GetTriggerDefStmt is the statement required to completely (re)create the trigger, as returned
	// by pg_get_triggerdef
	GetTriggerDefStmt GetTriggerDefStatement
	IsConstraint      bool
}

func (t Trigger) GetName() string {
	return t.OwningTable.GetFQEscapedName() + "-" + t.EscapedName
}

// TableDependency represents a (view's) dependency on a table.
type TableDependency struct {
	SchemaQualifiedName
	Columns []string
}

type View struct {
	SchemaQualifiedName
	// ViewDefinition is the select query that defines the view. It is derived from pg_get_viewdef.
	ViewDefinition string
	// Options represents key value map of view options, i.e., pg_class.reloptions.
	Options map[string]string

	// TableDependencies is a list of tables the view depends on.
	TableDependencies []TableDependency
}

type MaterializedView struct {
	SchemaQualifiedName
	// ViewDefinition is the select query that defines the materialized view. It is derived from pg_get_viewdef.
	ViewDefinition string
	// Options represents key value map of materialized view options, i.e., pg_class.reloptions.
	Options map[string]string
	// Tablespace is the tablespace where the materialized view is stored. Empty string means default tablespace.
	Tablespace string

	// TableDependencies is a list of tables the materialized view depends on.
	TableDependencies []TableDependency
}

type (
	GetSchemaOpt func(*getSchemaOptions)
)

// WithIncludeSchemas filters the schema to only include the given schemas. This unions with any schemas that are already included
// via WithIncludeSchemas. If empty, then all schemas are included.
func WithIncludeSchemas(schemas ...string) GetSchemaOpt {
	return func(o *getSchemaOptions) {
		o.includeSchemas = append(o.includeSchemas, schemas...)
	}
}

// WithExcludeSchemas filters the schema to exclude the given schemas. This unions with any schemas that are already excluded
// via WithExcludeSchemas. If empty, then no schemas are excluded.
func WithExcludeSchemas(schemas ...string) GetSchemaOpt {
	return func(o *getSchemaOptions) {
		o.excludeSchemas = append(o.excludeSchemas, schemas...)
	}
}

type getSchemaOptions struct {
	// includeSchemas is a list of schemas to include in the schema. If empty, then all schemas are included.
	// We could have built a more complex set of options using the nameFilter system (nested unions and intersections);
	// however, I felt it could expose some weird behaviors that we don't want to have to worry about just yet,
	includeSchemas []string
	// excludeSchemas is the exclude analog of includeSchemas.
	excludeSchemas []string
}

// GetSchema reads the catalog in a read-only transaction, or in a savepoint when the caller's
// *sql.Tx or *sql.Conn already has a transaction open.
func GetSchema(ctx context.Context, db queries.DBTX, opts ...GetSchemaOpt) (result Schema, err error) {
	options := getSchemaOptions{}
	for _, opt := range opts {
		opt(&options)
	}

	nameFilter, err := buildNameFilter(options)
	if err != nil {
		return Schema{}, fmt.Errorf("building name filter: %w", err)
	}

	session, rollback, err := beginSchemaRead(ctx, db)
	if err != nil {
		return Schema{}, err
	}
	defer func() {
		if rollbackErr := rollback(); rollbackErr != nil {
			result = Schema{}
			err = errors.Join(err, fmt.Errorf("rolling back schema read: %w", rollbackErr))
		}
	}()

	// PostgreSQL omits schema qualifiers for objects visible on the search path.
	if _, err := session.ExecContext(ctx, `SET LOCAL search_path = ''`); err != nil {
		return Schema{}, fmt.Errorf("setting search_path for schema read: %w", err)
	}
	fetcher := schemaFetcher{q: queries.New(session), nameFilter: nameFilter}
	return fetcher.getSchema(ctx)
}

type transactionStarter interface {
	BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
}

// beginSchemaRead returns a single session on which SET LOCAL and the catalog reads share a transaction.
func beginSchemaRead(ctx context.Context, db queries.DBTX) (queries.DBTX, func() error, error) {
	switch starter := db.(type) {
	case *sql.Tx:
		return beginSavepoint(ctx, db)
	case *sql.DB:
		return beginReadOnlyTx(ctx, starter)
	case transactionStarter:
		// BEGIN inside an open transaction only warns, and the cleanup ROLLBACK would end the caller's transaction.
		inTransaction, err := hasOpenTransaction(ctx, db)
		if err != nil {
			return nil, nil, fmt.Errorf("checking for an open transaction: %w", err)
		}
		if inTransaction {
			return beginSavepoint(ctx, db)
		}
		return beginReadOnlyTx(ctx, starter)
	default:
		return nil, nil, fmt.Errorf("cannot read schema from %T: pass *sql.DB, *sql.Conn, *sql.Tx or a wrapper exposing BeginTx", db)
	}
}

// hasOpenTransaction relies on a transaction-local setting outliving its statement only inside a transaction block.
func hasOpenTransaction(ctx context.Context, db queries.DBTX) (bool, error) {
	const probe = "pg_schema_diff.open_transaction_probe"
	if _, err := db.ExecContext(ctx, `SELECT pg_catalog.set_config($1, 'on', true)`, probe); err != nil {
		return false, err
	}
	var value sql.NullString
	if err := db.QueryRowContext(ctx, `SELECT pg_catalog.current_setting($1, true)`, probe).Scan(&value); err != nil {
		return false, err
	}
	return value.String == "on", nil
}

func beginSavepoint(ctx context.Context, db queries.DBTX) (queries.DBTX, func() error, error) {
	if _, err := db.ExecContext(ctx, `SAVEPOINT pgsd_schema_read`); err != nil {
		return nil, nil, fmt.Errorf("creating schema read savepoint: %w", err)
	}
	return db, func() error {
		// ROLLBACK TO undoes SET LOCAL and recovers from failed catalog queries.
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if _, err := db.ExecContext(cleanupCtx, `ROLLBACK TO SAVEPOINT pgsd_schema_read`); err != nil {
			return err
		}
		_, err := db.ExecContext(cleanupCtx, `RELEASE SAVEPOINT pgsd_schema_read`)
		return err
	}, nil
}

func beginReadOnlyTx(ctx context.Context, db transactionStarter) (queries.DBTX, func() error, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, nil, fmt.Errorf("starting schema read: %w", err)
	}
	return tx, func() error {
		// database/sql rolls the transaction back itself when ctx is cancelled.
		if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			return err
		}
		return nil
	}, nil
}

func buildNameFilter(options getSchemaOptions) (nameFilter, error) {
	if intersection := intersect(options.includeSchemas, options.excludeSchemas); len(intersection) > 0 {
		return nil, fmt.Errorf("schemas %v are both included and excluded", intersection)
	}

	includeSchemasFilter := buildIncludeSchemasFilter(options.includeSchemas)
	excludeSchemasFilter := buildExcludeSchemasFilter(options.excludeSchemas)
	return andNameFilter(includeSchemasFilter, excludeSchemasFilter), nil
}

func intersect(a, b []string) []string {
	inAByA := make(map[string]bool)
	for _, s := range a {
		inAByA[s] = true
	}
	intersection := make([]string, 0, len(b))
	for _, s := range b {
		if inAByA[s] {
			intersection = append(intersection, s)
		}
	}
	return intersection
}

func buildIncludeSchemasFilter(schemas []string) nameFilter {
	if len(schemas) == 0 {
		return func(name SchemaQualifiedName) bool {
			return true
		}
	}

	var filters []nameFilter
	for _, schema := range schemas {
		filters = append(filters, schemaNameFilter(schema))
	}
	return orNameFilter(filters...)
}

func buildExcludeSchemasFilter(schemas []string) nameFilter {
	if len(schemas) == 0 {
		return func(name SchemaQualifiedName) bool {
			return true
		}
	}

	var filters []nameFilter
	for _, schema := range schemas {
		filters = append(filters, notSchemaNameFilter(schema))
	}
	return andNameFilter(filters...)
}

type schemaFetcher struct {
	q *queries.Queries
	// Filters can exclude dependencies, such as a partition's parent table.
	nameFilter nameFilter
}

func (s *schemaFetcher) getSchema(ctx context.Context) (Schema, error) {
	schemas, err := s.fetchNamedSchemas(ctx)
	if err != nil {
		return Schema{}, fmt.Errorf("getting named schemas: %w", err)
	}

	extensions, err := s.fetchExtensions(ctx)
	if err != nil {
		return Schema{}, fmt.Errorf("getting extensions: %w", err)
	}

	enums, err := s.fetchEnums(ctx)
	if err != nil {
		return Schema{}, fmt.Errorf("getting enums: %w", err)
	}

	tables, err := s.fetchTables(ctx)
	if err != nil {
		return Schema{}, fmt.Errorf("getting tables: %w", err)
	}

	indexes, err := s.fetchIndexes(ctx)
	if err != nil {
		return Schema{}, fmt.Errorf("getting indexes: %w", err)
	}

	fkCons, err := s.fetchForeignKeyCons(ctx)
	if err != nil {
		return Schema{}, fmt.Errorf("getting foreign key constraints: %w", err)
	}

	sequences, err := s.fetchSequences(ctx)
	if err != nil {
		return Schema{}, fmt.Errorf("getting sequences: %w", err)
	}

	functions, err := s.fetchFunctions(ctx)
	if err != nil {
		return Schema{}, fmt.Errorf("getting functions: %w", err)
	}

	procedures, err := s.fetchProcedures(ctx)
	if err != nil {
		return Schema{}, fmt.Errorf("getting procedures: %w", err)
	}

	triggers, err := s.fetchTriggers(ctx)
	if err != nil {
		return Schema{}, fmt.Errorf("getting triggers: %w", err)
	}

	views, err := s.fetchViews(ctx)
	if err != nil {
		return Schema{}, fmt.Errorf("getting views: %w", err)
	}

	materializedViews, err := s.fetchMaterializedViews(ctx)
	if err != nil {
		return Schema{}, fmt.Errorf("getting materialized views: %w", err)
	}

	return Schema{
		NamedSchemas:          schemas,
		Extensions:            extensions,
		Enums:                 enums,
		Tables:                tables,
		Indexes:               indexes,
		ForeignKeyConstraints: fkCons,
		Sequences:             sequences,
		Functions:             functions,
		Procedures:            procedures,
		Triggers:              triggers,
		Views:                 views,
		MaterializedViews:     materializedViews,
	}, nil
}

func (s *schemaFetcher) fetchNamedSchemas(ctx context.Context) ([]NamedSchema, error) {
	schemaNames, err := s.q.GetSchemas(ctx)
	if err != nil {
		return nil, fmt.Errorf("GetSchemas(): %w", err)
	}

	var schemas []NamedSchema
	for _, schemaName := range schemaNames {
		schemas = append(schemas, NamedSchema{
			Name: schemaName,
		})
	}

	schemas = filterSliceByName(
		schemas,
		func(s NamedSchema) SchemaQualifiedName {
			return SchemaQualifiedName{
				SchemaName:  s.Name,
				EscapedName: EscapeIdentifier(s.Name),
			}
		},
		s.nameFilter,
	)

	return schemas, nil
}

func (s *schemaFetcher) fetchExtensions(ctx context.Context) ([]Extension, error) {
	rawExtensions, err := s.q.GetExtensions(ctx)
	if err != nil {
		return nil, fmt.Errorf("GetExtensions(): %w", err)
	}

	var extensions []Extension
	for _, e := range rawExtensions {
		extensions = append(extensions, Extension{
			SchemaQualifiedName: SchemaQualifiedName{
				EscapedName: EscapeIdentifier(e.ExtensionName),
				SchemaName:  e.SchemaName,
			},
			Version: e.ExtensionVersion,
		})
	}

	extensions = filterSliceByName(
		extensions,
		func(e Extension) SchemaQualifiedName {
			return e.SchemaQualifiedName
		},
		s.nameFilter,
	)

	return extensions, nil
}

func (s *schemaFetcher) fetchEnums(ctx context.Context) ([]Enum, error) {
	rawEnums, err := s.q.GetEnums(ctx)
	if err != nil {
		return nil, fmt.Errorf("GetEnums: %w", err)
	}

	var enums []Enum
	for _, rawEnum := range rawEnums {
		enums = append(enums, Enum{
			SchemaQualifiedName: SchemaQualifiedName{
				SchemaName:  rawEnum.EnumSchemaName,
				EscapedName: EscapeIdentifier(rawEnum.EnumName),
			},
			Labels: rawEnum.EnumLabels,
		})
	}

	enums = filterSliceByName(
		enums,
		func(enum Enum) SchemaQualifiedName {
			return enum.SchemaQualifiedName
		},
		s.nameFilter,
	)

	return enums, nil
}

func (s *schemaFetcher) fetchTables(ctx context.Context) ([]Table, error) {
	rawTables, err := s.q.GetTables(ctx)
	if err != nil {
		return nil, fmt.Errorf("GetTables(): %w", err)
	}
	if len(rawTables) == 0 {
		return nil, nil
	}

	tableOIDs := make([]int64, len(rawTables))
	for i, table := range rawTables {
		tableOIDs[i] = table.TableOid
	}
	rawColumns, err := s.q.GetColumnsForTables(ctx, tableOIDs)
	if err != nil {
		return nil, fmt.Errorf("GetColumnsForTables(): %w", err)
	}
	columnsByTable := make(map[int64][]queries.GetColumnsForTablesRow, len(rawTables))
	for _, col := range rawColumns {
		columnsByTable[col.TableOid] = append(columnsByTable[col.TableOid], col)
	}

	checkCons, err := s.fetchCheckCons(ctx)
	if err != nil {
		return nil, fmt.Errorf("fetchCheckCons(): %w", err)
	}
	checkConsByTable := make(map[string][]CheckConstraint)
	for _, cc := range checkCons {
		checkConsByTable[cc.table.GetFQEscapedName()] = append(checkConsByTable[cc.table.GetFQEscapedName()], cc.checkConstraint)
	}

	policies, err := s.fetchPolicies(ctx)
	if err != nil {
		return nil, fmt.Errorf("fetchPolicies(): %w", err)
	}
	policiesByTable := make(map[string][]Policy)
	for _, p := range policies {
		policiesByTable[p.table.GetFQEscapedName()] = append(policiesByTable[p.table.GetFQEscapedName()], p.policy)
	}

	privileges, err := s.fetchPrivileges(ctx)
	if err != nil {
		return nil, fmt.Errorf("fetchPrivileges(): %w", err)
	}
	privilegesByTable := make(map[string][]TablePrivilege)
	for _, p := range privileges {
		privilegesByTable[p.table.GetFQEscapedName()] = append(privilegesByTable[p.table.GetFQEscapedName()], p.privilege)
	}

	tables := make([]Table, 0, len(rawTables))
	for _, table := range rawTables {
		tables = append(tables, buildTable(table, columnsByTable[table.TableOid], checkConsByTable, policiesByTable, privilegesByTable))
	}

	tables = filterSliceByName(
		tables,
		func(t Table) SchemaQualifiedName {
			return t.SchemaQualifiedName
		},
		s.nameFilter,
	)

	return tables, nil
}

func buildTable(
	table queries.GetTablesRow,
	rawColumns []queries.GetColumnsForTablesRow,
	checkConsByTable map[string][]CheckConstraint,
	policiesByTable map[string][]Policy,
	privilegesByTable map[string][]TablePrivilege,
) Table {
	var columns []Column
	for _, column := range rawColumns {
		collation := SchemaQualifiedName{}
		if len(column.CollationName) > 0 {
			collation = SchemaQualifiedName{
				EscapedName: EscapeIdentifier(column.CollationName),
				SchemaName:  column.CollationSchemaName,
			}
		}

		var identity *ColumnIdentity
		if len(column.IdentityType) > 0 && table.ParentTableName == "" {
			// Exclude identity columns from table partitions because they are owned by the parent.
			identity = &ColumnIdentity{
				Type:       ColumnIdentityType(column.IdentityType),
				StartValue: column.StartValue.Int64,
				Increment:  column.IncrementValue.Int64,
				MaxValue:   column.MaxValue.Int64,
				MinValue:   column.MinValue.Int64,
				CacheSize:  column.CacheSize.Int64,
				Cycle:      column.IsCycle.Bool,
			}
		}

		columns = append(columns, Column{
			Name:                      column.ColumnName,
			Type:                      column.ColumnType,
			Collation:                 collation,
			IsNullable:                !column.IsNotNull,
			HasMissingValOptimization: column.HasMissingValOptimization,
			// If the column has a default value, this will be a SQL string representing that value.
			// Examples:
			//   ''::text
			//   CURRENT_TIMESTAMP
			// If empty, indicates that there is no default value.
			Default:              column.DefaultValue,
			IsGenerated:          column.IsGenerated,
			GenerationExpression: column.GenerationExpression,
			Size:                 int(column.ColumnSize),
			Identity:             identity,
		})
	}

	var parentTable *SchemaQualifiedName
	if table.ParentTableName != "" {
		parentTable = &SchemaQualifiedName{
			SchemaName:  table.ParentTableSchemaName,
			EscapedName: EscapeIdentifier(table.ParentTableName),
		}
	}
	schemaQualifiedName := SchemaQualifiedName{
		SchemaName:  table.TableSchemaName,
		EscapedName: EscapeIdentifier(table.TableName),
	}
	return Table{
		SchemaQualifiedName: schemaQualifiedName,
		Columns:             columns,
		CheckConstraints:    checkConsByTable[schemaQualifiedName.GetFQEscapedName()],
		Policies:            policiesByTable[schemaQualifiedName.GetFQEscapedName()],
		Privileges:          privilegesByTable[schemaQualifiedName.GetFQEscapedName()],
		ReplicaIdentity:     ReplicaIdentity(table.ReplicaIdentity),
		RLSEnabled:          table.RlsEnabled,
		RLSForced:           table.RlsForced,

		PartitionKeyDef: table.PartitionKeyDef,

		ParentTable: parentTable,
		ForValues:   table.PartitionForValues,
	}
}

type checkConstraintAndTable struct {
	checkConstraint CheckConstraint
	table           SchemaQualifiedName
}

// fetchCheckCons fetches the check constraints
func (s *schemaFetcher) fetchCheckCons(ctx context.Context) ([]checkConstraintAndTable, error) {
	rawCheckCons, err := s.q.GetCheckConstraints(ctx)
	if err != nil {
		return nil, fmt.Errorf("GetCheckConstraints: %w", err)
	}

	ccOIDs := make([]int64, len(rawCheckCons))
	for i, rawCC := range rawCheckCons {
		ccOIDs[i] = rawCC.Oid
	}
	dependsOnFunctionsByCC, err := s.fetchDependsOnFunctions(ctx, "pg_constraint", ccOIDs)
	if err != nil {
		return nil, fmt.Errorf("fetching check constraint function dependencies: %w", err)
	}

	ccs := make([]checkConstraintAndTable, 0, len(rawCheckCons))
	for _, rawCC := range rawCheckCons {
		ccs = append(ccs, checkConstraintAndTable{
			checkConstraint: buildCheckConstraint(rawCC, dependsOnFunctionsByCC[rawCC.Oid]),
			table:           buildNameFromUnescaped(rawCC.TableName, rawCC.TableSchemaName),
		})
	}

	ccs = filterSliceByName(
		ccs,
		func(cc checkConstraintAndTable) SchemaQualifiedName {
			return SchemaQualifiedName{
				SchemaName:  cc.table.SchemaName,
				EscapedName: EscapeIdentifier(cc.checkConstraint.Name),
			}
		},
		s.nameFilter,
	)

	return ccs, nil
}

func buildCheckConstraint(cc queries.GetCheckConstraintsRow, dependsOnFunctions []SchemaQualifiedName) CheckConstraint {
	return CheckConstraint{
		Name:               cc.ConstraintName,
		KeyColumns:         cc.ColumnNames,
		Expression:         cc.ConstraintExpression,
		IsValid:            cc.IsValid,
		IsInheritable:      !cc.IsNotInheritable,
		DependsOnFunctions: dependsOnFunctions,
	}
}

// fetchIndexes fetches the indexes. We fetch all the indexes at once to minimize the number of queries.
func (s *schemaFetcher) fetchIndexes(ctx context.Context) ([]Index, error) {
	rawIndexes, err := s.q.GetIndexes(ctx)
	if err != nil {
		return nil, fmt.Errorf("GetIndexes: %w", err)
	}

	var idxs []Index
	for _, idx := range rawIndexes {
		idxs = append(idxs, s.buildIndex(idx))
	}

	idxs = filterSliceByName(
		idxs,
		func(idx Index) SchemaQualifiedName {
			return idx.GetSchemaQualifiedName()
		},
		s.nameFilter,
	)

	return idxs, nil
}

func (s *schemaFetcher) buildIndex(rawIndex queries.GetIndexesRow) Index {
	var indexConstraint *IndexConstraint
	if rawIndex.ConstraintName != "" {
		indexConstraint = &IndexConstraint{
			Type:                  IndexConstraintType(rawIndex.ConstraintType),
			EscapedConstraintName: EscapeIdentifier(rawIndex.ConstraintName),
			ConstraintDef:         rawIndex.ConstraintDef,
			IsLocal:               rawIndex.ConstraintIsLocal,
		}
	}

	var parentIdx *SchemaQualifiedName
	if rawIndex.ParentIndexName != "" {
		parentIdx = &SchemaQualifiedName{
			SchemaName:  rawIndex.ParentIndexSchemaName,
			EscapedName: EscapeIdentifier(rawIndex.ParentIndexName),
		}
	}

	return Index{
		OwningRelName: SchemaQualifiedName{
			SchemaName:  rawIndex.TableSchemaName,
			EscapedName: EscapeIdentifier(rawIndex.TableName),
		},
		OwningRelKind:   RelKind(rawIndex.OwningTableRelkind),
		Name:            rawIndex.IndexName,
		Columns:         rawIndex.ColumnNames,
		GetIndexDefStmt: GetIndexDefStatement(rawIndex.DefStmt),
		IsInvalid:       !rawIndex.IndexIsValid,
		IsUnique:        rawIndex.IndexIsUnique,

		Constraint: indexConstraint,

		ParentIdx: parentIdx,
	}
}

func (s *schemaFetcher) fetchForeignKeyCons(ctx context.Context) ([]ForeignKeyConstraint, error) {
	rawFkCons, err := s.q.GetForeignKeyConstraints(ctx)
	if err != nil {
		return nil, fmt.Errorf("GetForeignKeyConstraints: %w", err)
	}

	var fkCons []ForeignKeyConstraint
	for _, rawFkCon := range rawFkCons {
		fkCons = append(fkCons, ForeignKeyConstraint{
			EscapedName: EscapeIdentifier(rawFkCon.ConstraintName),
			OwningTable: SchemaQualifiedName{
				SchemaName:  rawFkCon.OwningTableSchemaName,
				EscapedName: EscapeIdentifier(rawFkCon.OwningTableName),
			},
			ForeignTable: SchemaQualifiedName{
				SchemaName:  rawFkCon.ForeignTableSchemaName,
				EscapedName: EscapeIdentifier(rawFkCon.ForeignTableName),
			},
			ConstraintDef: rawFkCon.ConstraintDef,
			IsValid:       rawFkCon.IsValid,
		})
	}

	fkCons = filterSliceByName(
		fkCons,
		func(fkCon ForeignKeyConstraint) SchemaQualifiedName {
			return SchemaQualifiedName{
				SchemaName:  fkCon.OwningTable.SchemaName,
				EscapedName: fkCon.EscapedName,
			}
		},
		s.nameFilter,
	)

	return fkCons, nil
}

func (s *schemaFetcher) fetchSequences(ctx context.Context) ([]Sequence, error) {
	rawSeqs, err := s.q.GetSequences(ctx)
	if err != nil {
		return nil, fmt.Errorf("GetSequences: %w", err)
	}

	var seqs []Sequence
	for _, rawSeq := range rawSeqs {
		var owner *SequenceOwner
		if len(rawSeq.OwnerColumnName) > 0 {
			owner = &SequenceOwner{
				TableName: SchemaQualifiedName{
					SchemaName:  rawSeq.OwnerSchemaName,
					EscapedName: EscapeIdentifier(rawSeq.OwnerTableName),
				},
				ColumnName: rawSeq.OwnerColumnName,
			}
		}
		seqs = append(seqs, Sequence{
			SchemaQualifiedName: SchemaQualifiedName{
				SchemaName:  rawSeq.SequenceSchemaName,
				EscapedName: EscapeIdentifier(rawSeq.SequenceName),
			},
			Owner:      owner,
			Type:       rawSeq.DataType,
			StartValue: rawSeq.StartValue,
			Increment:  rawSeq.IncrementValue,
			MaxValue:   rawSeq.MaxValue,
			MinValue:   rawSeq.MinValue,
			CacheSize:  rawSeq.CacheSize,
			Cycle:      rawSeq.IsCycle,
		})
	}

	seqs = filterSliceByName(
		seqs,
		func(seq Sequence) SchemaQualifiedName {
			return SchemaQualifiedName{
				SchemaName:  seq.SchemaName,
				EscapedName: seq.EscapedName,
			}
		},
		s.nameFilter,
	)

	return seqs, nil
}

func (s *schemaFetcher) fetchFunctions(ctx context.Context) ([]Function, error) {
	rawFunctions, err := s.q.GetProcs(ctx, 'f')
	if err != nil {
		return nil, fmt.Errorf("GetProcs: %w", err)
	}

	functionOIDs := make([]int64, len(rawFunctions))
	for i, rawFunction := range rawFunctions {
		functionOIDs[i] = rawFunction.Oid
	}
	dependsOnFunctionsByFunction, err := s.fetchDependsOnFunctions(ctx, "pg_proc", functionOIDs)
	if err != nil {
		return nil, fmt.Errorf("fetching function dependencies: %w", err)
	}

	functions := make([]Function, 0, len(rawFunctions))
	for _, rawFunction := range rawFunctions {
		functions = append(functions, buildFunction(rawFunction, dependsOnFunctionsByFunction[rawFunction.Oid]))
	}

	functions = filterSliceByName(
		functions,
		func(function Function) SchemaQualifiedName {
			return function.SchemaQualifiedName
		},
		s.nameFilter,
	)

	return functions, nil
}

func buildFunction(rawFunction queries.GetProcsRow, dependsOnFunctions []SchemaQualifiedName) Function {
	return Function{
		SchemaQualifiedName: buildProcName(rawFunction.FuncName, rawFunction.FuncIdentityArguments, rawFunction.FuncSchemaName),
		FunctionDef:         rawFunction.FuncDef,
		Language:            rawFunction.FuncLang,
		DependsOnFunctions:  dependsOnFunctions,
	}
}

// fetchDependsOnFunctions returns the functions each object in systemCatalog depends on, keyed by object OID.
func (s *schemaFetcher) fetchDependsOnFunctions(ctx context.Context, systemCatalog string, oids []int64) (map[int64][]SchemaQualifiedName, error) {
	if len(oids) == 0 {
		return nil, nil
	}
	rawDependencies, err := s.q.GetDependsOnFunctions(ctx, queries.GetDependsOnFunctionsParams{
		SystemCatalog: systemCatalog,
		ObjectIds:     oids,
	})
	if err != nil {
		return nil, fmt.Errorf("GetDependsOnFunctions(%s): %w", systemCatalog, err)
	}

	functionsByObject := make(map[int64][]SchemaQualifiedName)
	for _, dep := range rawDependencies {
		functionsByObject[dep.ObjectID] = append(functionsByObject[dep.ObjectID], buildProcName(dep.FuncName, dep.FuncIdentityArguments, dep.FuncSchemaName))
	}
	return functionsByObject, nil
}

func (s *schemaFetcher) fetchProcedures(ctx context.Context) ([]Procedure, error) {
	rawProcedures, err := s.q.GetProcs(ctx, 'p')
	if err != nil {
		return nil, fmt.Errorf("GetProcs: %w", err)
	}

	var procedures []Procedure
	for _, rawProcedure := range rawProcedures {
		p := Procedure{
			SchemaQualifiedName: buildProcName(rawProcedure.FuncName, rawProcedure.FuncIdentityArguments, rawProcedure.FuncSchemaName),
			Def:                 rawProcedure.FuncDef,
		}
		procedures = append(procedures, p)
	}

	procedures = filterSliceByName(
		procedures,
		func(function Procedure) SchemaQualifiedName {
			return function.SchemaQualifiedName
		},
		s.nameFilter,
	)

	return procedures, nil
}

type policyAndTable struct {
	policy Policy
	table  SchemaQualifiedName
}

type privilegeAndTable struct {
	privilege TablePrivilege
	table     SchemaQualifiedName
}

func (s *schemaFetcher) fetchPolicies(ctx context.Context) ([]policyAndTable, error) {
	rawPolicies, err := s.q.GetPolicies(ctx)
	if err != nil {
		return nil, fmt.Errorf("GetPolicies: %w", err)
	}

	var policies []policyAndTable
	for _, rp := range rawPolicies {
		policies = append(policies, policyAndTable{
			policy: Policy{
				EscapedName:     EscapeIdentifier(rp.PolicyName),
				IsPermissive:    rp.IsPermissive,
				AppliesTo:       rp.AppliesTo,
				Cmd:             PolicyCmd(rp.Cmd),
				CheckExpression: rp.CheckExpression,
				UsingExpression: rp.UsingExpression,
				Columns:         rp.ColumnNames,
			},
			table: buildNameFromUnescaped(rp.OwningTableName, rp.OwningTableSchemaName),
		})
	}

	policies = filterSliceByName(
		policies,
		func(p policyAndTable) SchemaQualifiedName {
			return SchemaQualifiedName{
				SchemaName:  p.table.SchemaName,
				EscapedName: p.policy.EscapedName,
			}
		},
		s.nameFilter,
	)

	return policies, nil
}

func (s *schemaFetcher) fetchPrivileges(ctx context.Context) ([]privilegeAndTable, error) {
	rawPrivileges, err := s.q.GetTablePrivileges(ctx)
	if err != nil {
		return nil, fmt.Errorf("GetTablePrivileges: %w", err)
	}

	var privileges []privilegeAndTable
	for _, rp := range rawPrivileges {
		// Handle the is_grantable field which may be returned as interface{}
		isGrantable := false
		if rp.IsGrantable != nil {
			if b, ok := rp.IsGrantable.(bool); ok {
				isGrantable = b
			}
		}

		privileges = append(privileges, privilegeAndTable{
			privilege: TablePrivilege{
				Grantee:     rp.Grantee,
				Privilege:   rp.Privilege,
				IsGrantable: isGrantable,
			},
			table: buildNameFromUnescaped(rp.PaTableName, rp.PaTableSchemaName),
		})
	}

	privileges = filterSliceByName(
		privileges,
		func(p privilegeAndTable) SchemaQualifiedName {
			return p.table
		},
		s.nameFilter,
	)

	return privileges, nil
}

func (s *schemaFetcher) fetchTriggers(ctx context.Context) ([]Trigger, error) {
	rawTriggers, err := s.q.GetTriggers(ctx)
	if err != nil {
		return nil, fmt.Errorf("GetTriggers: %w", err)
	}

	var triggers []Trigger
	for _, rawTrigger := range rawTriggers {
		triggers = append(triggers, Trigger{
			EscapedName:       EscapeIdentifier(rawTrigger.TriggerName),
			OwningTable:       buildNameFromUnescaped(rawTrigger.OwningTableName, rawTrigger.OwningTableSchemaName),
			Function:          buildProcName(rawTrigger.FuncName, rawTrigger.FuncIdentityArguments, rawTrigger.FuncSchemaName),
			GetTriggerDefStmt: GetTriggerDefStatement(rawTrigger.TriggerDef),
			IsConstraint:      rawTrigger.IsConstraint,
		})
	}

	triggers = filterSliceByName(
		triggers,
		func(trigger Trigger) SchemaQualifiedName {
			return SchemaQualifiedName{
				SchemaName:  trigger.OwningTable.SchemaName,
				EscapedName: trigger.EscapedName,
			}
		},
		s.nameFilter,
	)

	return triggers, nil
}

func (s *schemaFetcher) fetchViews(ctx context.Context) ([]View, error) {
	rawViews, err := s.q.GetViews(ctx)
	if err != nil {
		return nil, fmt.Errorf("GetViews: %w", err)
	}

	var views []View
	for _, v := range rawViews {
		options, err := relOptionsToMap(v.RelOptions)
		if err != nil {
			return nil, fmt.Errorf("view (%q): %w", v.ViewName, err)
		}

		tableDependencies, err := parseJSONTableDependencies(v.TableDependencies)
		if err != nil {
			return nil, fmt.Errorf("parsing schema qualified names JSON: %w", err)
		}

		views = append(views, View{
			SchemaQualifiedName: buildNameFromUnescaped(v.ViewName, v.SchemaName),
			ViewDefinition:      v.ViewDefinition,
			Options:             options,

			TableDependencies: tableDependencies,
		})
	}

	views = filterSliceByName(
		views,
		func(view View) SchemaQualifiedName {
			return view.SchemaQualifiedName
		},
		s.nameFilter,
	)

	return views, nil
}

func (s *schemaFetcher) fetchMaterializedViews(ctx context.Context) ([]MaterializedView, error) {
	rawMaterializedViews, err := s.q.GetMaterializedViews(ctx)
	if err != nil {
		return nil, fmt.Errorf("GetMaterializedViews: %w", err)
	}

	var materializedViews []MaterializedView
	for _, mv := range rawMaterializedViews {
		options, err := relOptionsToMap(mv.RelOptions)
		if err != nil {
			return nil, fmt.Errorf("materialized view (%q): %w", mv.ViewName, err)
		}

		tableDependencies, err := parseJSONTableDependencies(mv.TableDependencies)
		if err != nil {
			return nil, fmt.Errorf("parsing schema qualified names JSON: %w", err)
		}

		materializedViews = append(materializedViews, MaterializedView{
			SchemaQualifiedName: buildNameFromUnescaped(mv.ViewName, mv.SchemaName),
			ViewDefinition:      mv.ViewDefinition,
			Options:             options,
			Tablespace:          mv.TablespaceName,

			TableDependencies: tableDependencies,
		})
	}

	materializedViews = filterSliceByName(
		materializedViews,
		func(materializedView MaterializedView) SchemaQualifiedName {
			return materializedView.SchemaQualifiedName
		},
		s.nameFilter,
	)

	return materializedViews, nil
}

// parseViewJSONTableDependencies takes an slice of JSON values with schema,
// `schema: string; table: string, columns: []string` and unmarshals them into a go struct.
func parseJSONTableDependencies(vals []string) ([]TableDependency, error) {
	var out []TableDependency
	for _, v := range vals {
		var s struct {
			Schema  string   `json:"schema"`
			Name    string   `json:"name"`
			Columns []string `json:"columns"`
		}
		if err := json.Unmarshal([]byte(v), &s); err != nil {
			return nil, fmt.Errorf("json.Unmarshal(%q, SchemaQualifiedName): %w", string(v), err)
		}
		out = append(out, TableDependency{
			SchemaQualifiedName: buildNameFromUnescaped(s.Name, s.Schema),
			Columns:             s.Columns,
		})
	}
	return out, nil
}

// buildProcName is used to build the schema qualified name for a proc (function, procedure), i.e., anything
// identified by a name AND its arguments.
func buildProcName(name, identityArguments, schemaName string) SchemaQualifiedName {
	return SchemaQualifiedName{
		SchemaName:  schemaName,
		EscapedName: fmt.Sprintf("%s(%s)", EscapeIdentifier(name), identityArguments),
	}
}

func buildNameFromUnescaped(unescapedName, schemaName string) SchemaQualifiedName {
	return SchemaQualifiedName{
		EscapedName: EscapeIdentifier(unescapedName),
		SchemaName:  schemaName,
	}
}

// FQEscapedColumnName builds a fully-qualified escape column name
func FQEscapedColumnName(table SchemaQualifiedName, columnName string) string {
	return fmt.Sprintf("%s.%s", table.GetFQEscapedName(), EscapeIdentifier(columnName))
}

func EscapeIdentifier(name string) string {
	return pgx.Identifier{name}.Sanitize()
}

// EscapeLiteral returns a safely escaped SQL string literal, enclosed in single
// quotes. Single quotes within the value are doubled per the SQL standard, and
// null bytes are stripped as they are not valid in PostgreSQL string literals.
//
// The result is interpreted identically regardless of the session's
// standard_conforming_strings setting. When that setting is off, a backslash in a
// plain '...' literal is an escape character (so `\'` does not terminate the
// literal), which would let a value break out of the literal. To avoid this, a
// value containing a backslash is emitted using the escape string syntax
// (E'...') with each backslash doubled. This mirrors libpq's PQescapeLiteral.
func EscapeLiteral(val string) string {
	val = strings.ReplaceAll(val, string([]byte{0}), "")
	val = strings.ReplaceAll(val, "'", "''")
	if !strings.Contains(val, `\`) {
		return "'" + val + "'"
	}
	return "E'" + strings.ReplaceAll(val, `\`, `\\`) + "'"
}

// relOptionsToMap converts pg_catalog.pg_class.reloptions to a map.
func relOptionsToMap(vals []string) (map[string]string, error) {
	out := make(map[string]string)
	for i, v := range vals {
		kv := strings.SplitN(v, "=", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("val[%d] (%q): expected 2 values when splitting by \"=\" but found %d", i, v, len(kv))
		}
		out[kv[0]] = kv[1]
	}
	return out, nil
}
