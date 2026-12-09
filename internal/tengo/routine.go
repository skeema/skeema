package tengo

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// Routine represents a stored procedure or function.
type Routine struct {
	Name              string     `json:"name"`
	Type              ObjectType `json:"type"`                     // Will be ObjectTypeProcedure or ObjectTypeFunction
	Body              string     `json:"body"`                     // Has correct escaping despite I_S mutilating it
	ParamString       string     `json:"paramString"`              // Formatted as per original CREATE
	ReturnDataType    string     `json:"returnDataType,omitempty"` // Includes charset/collation when relevant
	Definer           Definer    `json:"definer"`
	DatabaseCollation string     `json:"dbCollation"` // from creation time
	Comment           string     `json:"comment,omitempty"`
	Deterministic     bool       `json:"deterministic,omitempty"`
	SQLDataAccess     string     `json:"sqlDataAccess,omitempty"`
	SecurityType      string     `json:"securityType"`
	SQLMode           string     `json:"sqlMode"`    // sql_mode in effect at creation time
	CreateStatement   string     `json:"showCreate"` // complete SHOW CREATE obtained from an instance
}

// ObjectKey returns a value useful for uniquely refering to a Routine within a
// single Schema, for example as a map key.
func (r *Routine) ObjectKey() ObjectKey {
	if r == nil {
		return ObjectKey{}
	}
	return ObjectKey{
		Type: r.Type,
		Name: r.Name,
	}
}

// Def returns the routine's CREATE statement as a string.
func (r *Routine) Def() string {
	return r.CreateStatement
}

// DefinerUser returns the routine's DEFINER, implementing the StoredObject
// interface.
func (r *Routine) DefinerUser() string {
	return r.Definer.String()
}

// Definition generates and returns a canonical CREATE PROCEDURE or CREATE
// FUNCTION statement based on the Routine's Go field values.
func (r *Routine) Definition(flavor Flavor) string {
	return r.head(flavor) + r.Body
}

// head returns the portion of a CREATE statement prior to the body.
func (r *Routine) head(_ Flavor) string {
	var definer, returnClause, characteristics string

	if r.Definer != "" {
		definer = r.Definer.Clause() + " "
	}
	if r.Type == ObjectTypeFunc {
		returnClause = " RETURNS " + r.ReturnDataType
	}

	clauses := []string{}
	if r.SQLDataAccess != "CONTAINS SQL" {
		clauses = append(clauses, r.SQLDataAccess)
	}
	if r.Deterministic {
		clauses = append(clauses, "DETERMINISTIC")
	}
	if r.SecurityType != "DEFINER" {
		clauses = append(clauses, "SQL SECURITY "+r.SecurityType)
	}
	if r.Comment != "" {
		clauses = append(clauses, "COMMENT '"+EscapeValueForCreateTable(r.Comment)+"'")
	}
	if len(clauses) > 0 {
		characteristics = "    " + strings.Join(clauses, "\n    ") + "\n"
	}

	return fmt.Sprintf("CREATE %s%s %s(%s)%s\n%s",
		definer,
		r.Type.Caps(),
		EscapeIdentifier(r.Name),
		r.ParamString,
		returnClause,
		characteristics)
}

// Equals returns true if two routines are identical, false otherwise.
func (r *Routine) Equals(other *Routine) bool {
	// shortcut if both nil pointers, or both pointing to same underlying struct
	if r == other {
		return true
	}
	// if one is nil, but the two pointers aren't equal, then one is non-nil
	if r == nil || other == nil {
		return false
	}

	// All fields are simple scalars, so we can just use equality check once we
	// know neither is nil
	return *r == *other
}

// equalsIgnoringCharacteristics returns true if two routines are identical,
// or only differ by characteristics which can be adjusted in-place using ALTER:
// SQLDataAccess, SecurityType, or Comment.
func (r *Routine) equalsIgnoringCharacteristics(other *Routine) bool {
	// shortcut if both nil pointers, or both pointing to same underlying struct
	if r == other {
		return true
	}
	// if one is nil, but the two pointers aren't equal, then one is non-nil
	if r == nil || other == nil {
		return false
	}

	if r.Name != other.Name || r.Type != other.Type || r.Body != other.Body || r.Definer != other.Definer {
		return false
	}
	if r.Deterministic != other.Deterministic {
		return false // arguably a characteristic, but nonetheless not supported for ALTER...
	}
	if r.ParamString != other.ParamString || r.ReturnDataType != other.ReturnDataType {
		return false
	}
	if r.DatabaseCollation != other.DatabaseCollation || r.SQLMode != other.SQLMode {
		return false
	}
	return true
}

// DropStatement returns a SQL statement that, if run, would drop this routine.
func (r *Routine) DropStatement() string {
	return fmt.Sprintf("DROP %s %s", r.Type.Caps(), EscapeIdentifier(r.Name))
}

///// Diff logic ///////////////////////////////////////////////////////////////

// RoutineDiff represents a difference between two routines. For diffs modifying
// an existing routine, if it is a characteristic-only change, this will be
// represented as a single RoutineDiff with DiffTypeAlter. Otherwise a
// modification including non-characteristic changes will be represented as
// two separate RoutineDiffs: one DiffTypeDrop and one DiffTypeCreate. This is
// needed to handle flavors which don't support CREATE OR REPLACE syntax.
// Flavors that *do* support CREATE OR REPLACE will simply blank-out the DROP
// portion of the pair.
type RoutineDiff struct {
	Type DiffType
	From *Routine
	To   *Routine
}

// ObjectKey returns a value representing the type and name of the routine being
// diff'ed. The type will be either ObjectTypeFunc or ObjectTypeProc. The name
// will be the From side routine, unless this is a Create, in which case the To
// side routine name is used.
func (rd *RoutineDiff) ObjectKey() ObjectKey {
	if rd != nil && rd.From != nil {
		return rd.From.ObjectKey()
	} else if rd != nil && rd.To != nil {
		return rd.To.ObjectKey()
	}
	return ObjectKey{}
}

// DiffType returns the type of diff operation.
func (rd *RoutineDiff) DiffType() DiffType {
	if rd == nil {
		return DiffTypeNone
	}
	return rd.Type
}

// Statement returns the full DDL statement corresponding to the RoutineDiff. A
// blank string may be returned if the mods indicate the statement should be
// skipped. If the mods indicate the statement should be disallowed, it will
// still be returned as-is, but the error will be non-nil. Be sure not to
// ignore the error value of this method.
func (rd *RoutineDiff) Statement(mods StatementModifiers) (stmt string, err error) {
	if rd == nil {
		return "", nil
	}

	// MySQL and MariaDB both support ALTER only for a limited set of changes.
	// Handle this first since it's the simplest case.
	if rd.Type == DiffTypeAlter {
		return rd.alterStatement(mods)
	}

	// It's not an ALTER, so it's either a DROP or CREATE. This may be a related
	// pair if it represents a non-characteristic modification to an existing
	// routine. Detect some special-case types of replacements.
	var metadataOnlyReplace, mariaReplace, clearCommentReplace bool
	if rd.From != nil && rd.To != nil { // related pair for a replacement
		if rd.From.CreateStatement == rd.To.CreateStatement {
			// If we're replacing a routine only because its creation-time sql_mode or
			// db collation has changed, only proceed if mods indicate we should. (This
			// type of replacement is effectively opt-in because it is counter-intuitive
			// and obscure.)
			if !mods.CompareMetadata {
				return "", nil
			}
			metadataOnlyReplace = true
		} else if rd.From.Comment != rd.To.Comment && rd.From.equalsIgnoringCharacteristics(rd.To) {
			// Setting a comment to a blank string requires a DROP/CREATE pair in MySQL
			// 8.0+ due to a server bug, so compareRoutines() always emits a DROP/CREATE
			// pair since the flavor is not known at that time. For non-MySQL8+ flavors,
			// we then convert this pair back into a single ALTER.
			clearCommentReplace = true

			// However, if *only* the comment has changed, suppress the diff entirely
			// if mods indicate not to generate comment-only changes
			if mods.LaxComments && rd.From.SQLDataAccess == rd.To.SQLDataAccess && rd.From.SecurityType == rd.To.SecurityType {
				return "", nil
			}
		}

		// MariaDB can use CREATE OR REPLACE to modify routines in a single statement
		mariaReplace = mods.Flavor.IsMariaDB()
	}

	if rd.Type == DiffTypeDrop {
		// Omit the DROP part of the pair entirely in cases where we're doing an atomic replacement or alter
		// TODOv2: MySQL 5.x will be dropped, update conditional accordingly
		if mariaReplace || (clearCommentReplace && !mods.Flavor.MinMySQL(8)) {
			return "", nil
		}
		stmt = rd.From.DropStatement()
		if metadataOnlyReplace {
			stmt = "# Dropping and re-creating " + rd.ObjectKey().String() + " to update metadata\n" + stmt
		}
		if !mods.AllowUnsafe {
			if rd.To == nil { // pure DROP, always unsafe
				err = &UnsafeDiffError{
					Reason: "Desired drop of " + rd.ObjectKey().String() + " is risky, since you must first ensure that it is not used in any application queries, or referenced by other routines.",
				}
			} else { // DROP just ahead of re-CREATE to replace routine in MySQL
				err = &UnsafeDiffError{
					Reason: "Desired modification to " + rd.ObjectKey().String() + " requires dropping and re-creating it, and application queries may fail if they attempt to call the routine during the brief moment after the DROP but before the re-CREATE.",
				}
			}
		}
		return stmt, err

	} else if rd.Type == DiffTypeCreate {
		// TODOv2: MySQL 5.x will be dropped, so replace with IsMySQL(), but also
		// ensure this has integration coverage in case MySQL ever fixes the relevant
		// bug preventing clearing a COMMENT clause
		if clearCommentReplace && !mods.Flavor.MinMySQL(8) {
			return rd.alterStatement(mods)
		}
		stmt = rd.To.CreateStatement
		if mariaReplace {
			stmt = strings.Replace(stmt, "CREATE ", "CREATE OR REPLACE ", 1)
			if metadataOnlyReplace {
				stmt = "# Replacing " + rd.ObjectKey().String() + " to update metadata\n" + stmt
			}
		}

		// If modifying a routine to adjust the params or return, mark the CREATE as
		// unsafe, even in MariaDB. In MySQL, this intentionally overwrites the
		// general-purpose Reason set above.
		if rd.From != nil && !mods.AllowUnsafe && (rd.From.ParamString != rd.To.ParamString || rd.From.ReturnDataType != rd.To.ReturnDataType) {
			err = &UnsafeDiffError{
				Reason: "Desired modification to " + rd.ObjectKey().String() + " affects its parameters or return type, which may break call-sites in application queries, or in other routines. There is no way to simultaneously deploy application and routine changes in an atomic fashion.",
			}
		}
		return stmt, err
	}

	// DiffTypeRename not used, no equivalent syntax
	return "", fmt.Errorf("Unsupported diff type %d", rd.DiffType())
}

func (rd *RoutineDiff) alterStatement(mods StatementModifiers) (stmt string, err error) {
	var clauses []string
	if rd.From.SQLDataAccess != rd.To.SQLDataAccess {
		clauses = append(clauses, rd.To.SQLDataAccess)
	}
	if rd.From.SecurityType != rd.To.SecurityType {
		clauses = append(clauses, "SQL SECURITY "+rd.To.SecurityType)
	}
	if rd.From.Comment != rd.To.Comment && (len(clauses) > 0 || !mods.LaxComments) {
		clauses = append(clauses, fmt.Sprintf("COMMENT '%s'", EscapeValueForCreateTable(rd.To.Comment)))
	}
	if len(clauses) > 0 {
		stmt = "ALTER " + rd.To.Type.Caps() + " " + EscapeIdentifier(rd.To.Name) + " " + strings.Join(clauses, " ")
	}
	return stmt, nil
}

// IsCompoundStatement returns true if the diff is a compound CREATE statement,
// requiring special delimiter handling.
func (rd *RoutineDiff) IsCompoundStatement() bool {
	return rd.Type == DiffTypeCreate && ParseStatementInString(rd.To.CreateStatement).Compound
}

func compareRoutines(from, to *Schema) []*RoutineDiff {
	routineDiffs := compareRoutinesByName(from.ProceduresByName(), to.ProceduresByName())
	routineDiffs = append(routineDiffs, compareRoutinesByName(from.FunctionsByName(), to.FunctionsByName())...)
	return routineDiffs
}

// compareRoutinesByName is a helper function for comparing maps of procs or
// funcs, keyed by name. Both maps should only contain the same type of routine.
// In other words, both fromByName and toByName should only contain procs, or
// both only contain funcs. No validation of this is performed here.
func compareRoutinesByName(fromByName map[string]*Routine, toByName map[string]*Routine) (routineDiffs []*RoutineDiff) {
	for name, from := range fromByName {
		to, stillExists := toByName[name]
		if !stillExists {
			routineDiffs = append(routineDiffs, &RoutineDiff{Type: DiffTypeDrop, From: from})
		} else if !from.Equals(to) {
			// Determine if the only difference is in characteristics which can be
			// adjusted in-place using an ALTER. One special-case is needed to work
			// around a MySQL 8.0+ bug, where ALTER cannot be used to remove a COMMENT
			// clause; this means we must *always* avoid ALTER in that situation because
			// the DB flavor is not known at this point in time
			if from.equalsIgnoringCharacteristics(to) && (from.Comment == "" || to.Comment != "") {
				routineDiffs = append(routineDiffs, &RoutineDiff{Type: DiffTypeAlter, From: from, To: to})
			} else {
				routineDiffs = append(routineDiffs,
					&RoutineDiff{Type: DiffTypeDrop, From: from, To: to},
					&RoutineDiff{Type: DiffTypeCreate, From: from, To: to},
				)
			}
		}
	}
	for name, to := range toByName {
		if _, alreadyExists := fromByName[name]; !alreadyExists {
			routineDiffs = append(routineDiffs, &RoutineDiff{Type: DiffTypeCreate, To: to})
		}
	}
	return
}

///// Introspection logic //////////////////////////////////////////////////////

func init() {
	primaryIntrospectorTasks = append(primaryIntrospectorTasks, introspectRoutines)
}

func introspectRoutines(ctx context.Context, insp *introspector) error {
	schema := insp.schema.Name
	flavor := insp.instance.Flavor()

	// MariaDB 10.11+ releases from May 2025 onwards seem to have odd behavior
	// with mixed-case schema names in information_schema.routines when using
	// lower_case_table_names=2. In this situation, the schema names come back
	// only in lower-case now, and WHERE only matches them lower-case. This is
	// likely an unexpected side-effect of MDEV-14432. As a workaround, we force
	// a case-insensitive comparison using a COLLATE clause.
	var lctn2Collation string
	if insp.instance.NameCaseMode() == NameCaseInsensitive && flavor.MinMariaDB(10, 11, 13) {
		lctn2Collation = " COLLATE utf8mb3_general_ci"
	}

	// When querying routines from information_schema, we exclude routines that the
	// user can call, but not examine -- e.g. user has EXECUTE priv but missing
	// other vital privs. In this case, routine_definition will be NULL.
	// In all situations though, we don't actually obtain routine_definition here.
	// The value is mangled in MySQL e.g. escaping of single quotes, so we must
	// query it elsewhere separately. The value is correct in MariaDB, but we still
	// must obtain the param list and return type elsewhere, so the body is queried
	// at that time.
	query := `
		SELECT SQL_BUFFER_RESULT
		       routine_name, routine_type, definer, database_collation,
		       routine_comment, UPPER(is_deterministic), UPPER(sql_data_access),
		       UPPER(security_type), sql_mode
		FROM   information_schema.routines
		WHERE  routine_schema` + lctn2Collation + ` = ? AND
		       routine_definition IS NOT NULL`
	rows, err := insp.db.QueryContext(ctx, query, schema)
	if err != nil {
		return fmt.Errorf("Error querying information_schema.routines for schema %s: %v", schema, err)
	}
	defer rows.Close()
	var routines []*Routine
	dict := make(map[ObjectKey]*Routine)
	for rows.Next() {
		var name, rtype, definer, collation, comment, deterministic, sqlData, sec, sqlMode string
		err := rows.Scan(&name, &rtype, &definer, &collation, &comment, &deterministic, &sqlData, &sec, &sqlMode)
		if err != nil {
			return fmt.Errorf("Error querying information_schema.routines for schema %s: %v", schema, err)
		}
		r := &Routine{
			Name:              name,
			Type:              ObjectType(strings.ToLower(rtype)),
			Definer:           Definer(definer),
			DatabaseCollation: collation,
			Comment:           comment,
			Deterministic:     deterministic == "YES",
			SQLDataAccess:     sqlData,
			SecurityType:      sec,
			SQLMode:           sqlMode,
		}
		if r.Type != ObjectTypeProc && r.Type != ObjectTypeFunc {
			return fmt.Errorf("Unsupported routine type %s found in %s.%s", r.Type, schema, r.Name)
		}
		routines = append(routines, r)
		dict[r.ObjectKey()] = r
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("Error querying information_schema.routines for schema %s: %v", schema, err)
	}

	if len(routines) == 0 {
		return nil
	}

	// Obtain param string, return type string, and full create statement:
	// We can't rely only on information_schema, since it doesn't have the param
	// string formatted in the same way as the original CREATE, nor does
	// routines.body handle strings/charsets correctly for re-runnable SQL.
	// In flavors without the new data dictionary, we first try querying mysql.proc
	// to bulk-fetch sufficient info to rebuild the CREATE without needing to run
	// a SHOW CREATE per routine.
	// If mysql.proc doesn't exist or that query errors in any way, we then run a
	// SHOW CREATE per routine, using multiple goroutines for performance reasons.
	var alreadyObtained int
	// TODOv2: MySQL 5.x will be dropped, so only MariaDB will have mysql.proc; replace with IsMariaDB()
	if !flavor.MinMySQL(8) {
		query := `
			SELECT name, type, body, param_list, returns
			FROM   mysql.proc
			WHERE  db = ?`
		if rows, err := insp.db.QueryContext(ctx, query, schema); err == nil {
			defer rows.Close()
			for rows.Next() {
				var name, rtype, body, params, returns string
				if err := rows.Scan(&name, &rtype, &body, &params, &returns); err != nil {
					break // See comment above re: error handling
				}
				key := ObjectKey{Type: ObjectType(strings.ToLower(rtype)), Name: name}
				if routine, ok := dict[key]; ok {
					routine.ParamString = strings.ReplaceAll(params, "\r\n", "\n")
					routine.ReturnDataType = returns
					routine.Body = strings.TrimSuffix(strings.ReplaceAll(body, "\r\n", "\n"), ";")
					routine.CreateStatement = routine.Definition(flavor)
					alreadyObtained++
				}
			}
			// No need to check rows.Err(); see comment above re: error handling
		}
	}

	insp.schema.Routines = routines

	// Unless mysql.proc was available, run subtasks for obtaining and processing
	// SHOW CREATE statements
	if alreadyObtained < len(routines) {
		for _, r := range routines {
			if r.CreateStatement == "" {
				insp.Go(ctx, r.introspectShowCreate)
			}
		}
	}

	return nil
}

func (r *Routine) introspectShowCreate(ctx context.Context, insp *introspector) (err error) {
	schema := insp.schema.Name
	r.CreateStatement, err = showCreateRoutine(ctx, insp.db, schema, r.Type, r.Name)
	if err != nil {
		return fmt.Errorf("Error executing SHOW CREATE %s for %s.%s: %w", r.Type.Caps(), EscapeIdentifier(schema), EscapeIdentifier(r.Name), err)
	}

	// Find matching parens around arg list
	argStart := strings.IndexRune(r.CreateStatement, '(')
	var argEnd int
	nestCount := 1
	for pos, r := range r.CreateStatement {
		if nestCount == 0 {
			argEnd = pos
			break
		} else if pos <= argStart {
			continue
		} else if r == '(' {
			nestCount++
		} else if r == ')' {
			nestCount--
		}
	}
	if argStart <= 0 || argEnd <= 0 {
		return fmt.Errorf("Failed to parse args in SHOW CREATE %s %s.%s: %s", r.Type.Caps(), EscapeIdentifier(schema), EscapeIdentifier(r.Name), r.CreateStatement)
	}
	r.ParamString = r.CreateStatement[argStart+1 : argEnd-1]

	if r.Type == ObjectTypeFunc {
		retStart := argEnd + len(" RETURNS ")
		retEnd := retStart + strings.IndexRune(r.CreateStatement[retStart:], '\n')
		if retEnd <= 0 {
			return fmt.Errorf("Failed to parse return data type in SHOW CREATE %s %s.%s: %s", r.Type.Caps(), EscapeIdentifier(schema), EscapeIdentifier(r.Name), r.CreateStatement)
		}
		r.ReturnDataType = r.CreateStatement[retStart:retEnd]
	}

	// Populate r.Body by extracting it from SHOW CREATE, rather than obtaining
	// from information_schema which has character conversion problems. This is
	// tricky in one edge case: DEFINERs with empty host in information_schema
	// may or may not be a role name, and these show up differently in MariaDB's
	// SHOW CREATE.
	// TODOv2 switch to using lexer/parser for this; it's more robust (but will
	// require a fair bit of new code...)
	header := r.head(insp.instance.Flavor())
	if strings.Contains(r.CreateStatement, "@``") && !strings.Contains(header, "@``") {
		definerClause := r.Definer.Clause()
		header = strings.Replace(header, definerClause, definerClause+"@``", 1)
	}
	if strings.HasPrefix(r.CreateStatement, header) {
		r.Body = r.CreateStatement[len(header):]
		return nil
	}
	return fmt.Errorf("Failed to parse body in SHOW CREATE %s %s.%s: %s", r.Type.Caps(), EscapeIdentifier(schema), EscapeIdentifier(r.Name), r.CreateStatement)
}

func showCreateRoutine(ctx context.Context, db *sql.DB, schema string, typ ObjectType, routine string) (string, error) {
	return showCreateObject(ctx, db, schema, typ, routine)
}
