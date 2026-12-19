package tengo

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
)

// Sequence represents a MariaDB sequence object.
type Sequence struct {
	Name      string     `json:"name"`
	Type      ColumnType `json:"type"` // default is bigint (signed), but can be overridden in MariaDB 11.5+
	Increment int64      `json:"increment"`
	Minimum   string     `json:"minimum"`    // string due to valid range being from math.MinInt64 to math.MaxUint64
	Maximum   string     `json:"maximum"`    // string due to valid range being from math.MinInt64 to math.MaxUint64
	Start     string     `json:"start"`      // string due to valid range being from math.MinInt64 to math.MaxUint64
	CacheSize uint64     `json:"cache_size"` // 0 for no cache
	Cycle     bool       `json:"cycle,omitempty"`
	Engine    string     `json:"storageEngine"`
	Comment   string     `json:"comment,omitempty"`
}

// ObjectKey returns a value useful for uniquely refering to a Sequence within a
// single Schema, for example as a map key.
func (seq *Sequence) ObjectKey() ObjectKey {
	if seq == nil {
		return ObjectKey{}
	}
	return ObjectKey{
		Type: ObjectTypeSequence,
		Name: seq.Name,
	}
}

// Def returns the sequence's CREATE statement, as generated based on its
// introspected Go field values.
func (seq *Sequence) Def() string {
	clauses := make([]string, 1, 10)
	clauses[0] = "CREATE SEQUENCE " + EscapeIdentifier(seq.Name)
	if seq.Type.Base != "bigint" || seq.Type.Unsigned {
		clauses = append(clauses, "as "+seq.Type.String())
	}
	clauses = append(clauses,
		"start with "+seq.Start,
		"minvalue "+seq.Minimum,
		"maxvalue "+seq.Maximum,
		"increment by "+strconv.FormatInt(seq.Increment, 10))
	if seq.CacheSize == 0 {
		clauses = append(clauses, "nocache")
	} else {
		clauses = append(clauses, "cache "+strconv.FormatUint(seq.CacheSize, 10))
	}
	if seq.Cycle {
		clauses = append(clauses, "cycle")
	} else {
		clauses = append(clauses, "nocycle")
	}
	clauses = append(clauses, "ENGINE="+seq.Engine)
	if seq.Comment != "" {
		clauses = append(clauses, "COMMENT='"+EscapeValueForCreateTable(seq.Comment)+"'")
	}
	return strings.Join(clauses, " ")
}

// DropStatement returns a SQL statement that, if run, would drop this sequence.
func (seq *Sequence) DropStatement() string {
	return "DROP SEQUENCE " + EscapeIdentifier(seq.Name)
}

///// Diff logic ///////////////////////////////////////////////////////////////

// SequenceDiff represents a difference between two sequences. Depending on its
// field values, it will map to one of ADD SEQUENCE (From is nil), DROP SEQUENCE
// (To is nil), ALTER SEQUENCE (From and To both non-nil and AlterTableOptions
// is false), or ALTER TABLE (From/To non-nil and AlterTableOptions is true).
type SequenceDiff struct {
	From              *Sequence
	To                *Sequence
	AlterTableOptions bool // If true, change in ENGINE and/or COMMENT, which cannot be altered by ALTER SEQUENCE
}

// ObjectKey returns a value representing the type and name of the sequence being
// diff'ed.
func (sd *SequenceDiff) ObjectKey() ObjectKey {
	if sd != nil && sd.From != nil {
		return sd.From.ObjectKey()
	} else if sd != nil && sd.To != nil {
		return sd.To.ObjectKey()
	}
	return ObjectKey{}
}

// DiffType returns the type of diff operation.
func (sd *SequenceDiff) DiffType() DiffType {
	if sd == nil || (sd.To == nil && sd.From == nil) {
		return DiffTypeNone
	} else if sd.To == nil {
		return DiffTypeDrop
	} else if sd.From == nil {
		return DiffTypeCreate
	}
	return DiffTypeAlter
}

// Statement returns the full DDL statement corresponding to the SequenceDiff. A
// blank string may be returned if the mods indicate the statement should be
// skipped. If the mods indicate the statement should be disallowed, it will
// still be returned as-is, but the error will be non-nil. Be sure not to
// ignore the error value of this method.
func (sd *SequenceDiff) Statement(mods StatementModifiers) (string, error) {
	if sd == nil {
		return "", nil
	}
	switch sd.DiffType() {
	case DiffTypeCreate:
		return sd.To.Def(), nil
	case DiffTypeDrop:
		var err error
		if !mods.AllowUnsafe {
			err = &UnsafeDiffError{
				Reason: "Desired drop of " + sd.ObjectKey().String() + " is risky if accidental, as it can break INSERTs to any tables with column default values referencing it.",
			}
		}
		return sd.From.DropStatement(), err
	case DiffTypeAlter:
		return sd.alterStatement(mods), nil
	default: // DiffTypeRename not supported
		return "", fmt.Errorf("Unsupported diff type %d", sd.DiffType())
	}
}

func (sd *SequenceDiff) alterStatement(mods StatementModifiers) string {
	var clauses []string

	if sd.AlterTableOptions {
		if sd.From.Engine != sd.To.Engine {
			clauses = append(clauses, "ENGINE="+sd.To.Engine)
		}
		if sd.From.Comment != sd.To.Comment && (!mods.LaxComments || len(clauses) > 0) {
			// LaxComments prevents COMMENT-only changes, but keeps the change if other
			// fields are also being altered
			clauses = append(clauses, "COMMENT '"+EscapeValueForCreateTable(sd.To.Comment)+"'")
		}
		if len(clauses) == 0 {
			return ""
		}
		return "ALTER TABLE " + EscapeIdentifier(sd.From.Name) + " " + strings.Join(clauses, " ")
	}

	if sd.From.Type != sd.To.Type {
		clauses = append(clauses, "AS "+sd.To.Type.String())
	}
	if sd.From.Increment != sd.To.Increment {
		clauses = append(clauses, fmt.Sprintf("INCREMENT BY %d", sd.To.Increment))
	}
	if sd.From.Minimum != sd.To.Minimum {
		clauses = append(clauses, "MINVALUE "+sd.To.Minimum)
	}
	if sd.From.Maximum != sd.To.Maximum {
		clauses = append(clauses, "MAXVALUE "+sd.To.Maximum)
	}
	if sd.From.Start != sd.To.Start {
		clauses = append(clauses, "START WITH "+sd.To.Start)
	}
	if sd.From.CacheSize != sd.To.CacheSize {
		if sd.To.CacheSize == 0 {
			clauses = append(clauses, "NOCACHE")
		} else {
			clauses = append(clauses, fmt.Sprintf("CACHE %d", sd.To.CacheSize))
		}
	}
	if sd.From.Cycle != sd.To.Cycle {
		if sd.To.Cycle {
			clauses = append(clauses, "CYCLE")
		} else {
			clauses = append(clauses, "NOCYCLE")
		}
	}
	if len(clauses) == 0 {
		return ""
	}
	return "ALTER SEQUENCE " + EscapeIdentifier(sd.From.Name) + " " + strings.Join(clauses, " ")
}

func compareSequences(from, to *Schema) (result []*SequenceDiff) {
	fromByName, toByName := from.SequencesByName(), to.SequencesByName()
	if from != nil {
		for _, fromSequence := range from.Sequences {
			if toByName[fromSequence.Name] == nil { // sequence existed in "from", but not in "to"
				result = append(result, diffSequence(fromSequence, nil)...)
			}
		}
	}
	if to != nil {
		for _, toSequence := range to.Sequences {
			result = append(result, diffSequence(fromByName[toSequence.Name], toSequence)...)
		}
	}
	return result
}

// diffSequence compares two versions of a sequence object, returning up to 2
// SequenceDiffs because there are some edge cases where both an ALTER SEQUENCE
// *and* an ALTER TABLE must be emitted, since the former doesn't permit
// changing the ENGINE or COMMENT options.
func diffSequence(from, to *Sequence) (result []*SequenceDiff) {
	if from == to || *from == *to {
		return nil
	} else if from == nil || to == nil {
		result = append(result, &SequenceDiff{From: from, To: to})
	} else {
		if from.Type != to.Type || from.Increment != to.Increment ||
			from.Minimum != to.Minimum || from.Maximum != to.Maximum || from.Start != to.Start ||
			from.CacheSize != to.CacheSize || from.Cycle != to.Cycle {
			result = append(result, &SequenceDiff{From: from, To: to})
		}
		if from.Engine != to.Engine || from.Comment != to.Comment {
			result = append(result, &SequenceDiff{From: from, To: to, AlterTableOptions: true})
		}
	}
	return result
}

///// Introspection logic //////////////////////////////////////////////////////

func init() {
	altTableTypeTasks["SEQUENCE"] = introspectSequences
}

func introspectSequences(ctx context.Context, insp *introspector) error {
	// schema.Sequences gets populated with initial values in introspectTables, but
	// many fields aren't populated there. The rest gets filled in by running a
	// SELECT on the sequence (which works across all server versions, whereas
	// information_schema.sequences is only 11.5+ and lacks the CacheSize anyway),
	// via one concurrent subtask per sequence.
	for _, seq := range insp.schema.Sequences {
		insp.Go(ctx, seq.introspect)
	}

	// This task only spawns subtasks, it doesn't query anything itself
	return nil
}

// introspect gets called as a subtask (one per sequence) from introspectTables,
// which initially populates schema.Sequences from rows in I_S.tables. That only
// fills in the Name, Engine, and Comment fields though; the rest get populated
// here by running a SELECT on the sequence. This approach works across all
// server versions, instead of querying I_S.sequences which only exists in
// MariaDB 11.5+ anyway.
func (seq *Sequence) introspect(ctx context.Context, insp *introspector) error {
	// This SELECT always returns just a single row, but we can't use
	// QueryRowContext here because its return type *sql.Row can't expose result
	// column types like *sql.Rows does. That information allows us to determine
	// the sequence counter's data type (which can vary in MariaDB 11.5+) without
	// needing a separate query on information_schema.sequences (which lacks cache
	// size data, so it wouldn't allow skipping this SELECT anyway...)
	qualifiedName := EscapeIdentifier(insp.schema.Name) + "." + EscapeIdentifier(seq.Name)
	query := `SELECT minimum_value, maximum_value, start_value, increment, cache_size, cycle_option FROM ` + qualifiedName
	rows, err := insp.db.QueryContext(ctx, query)
	if err != nil {
		return fmt.Errorf("Error querying sequence %s: %v", qualifiedName, err)
	}
	defer rows.Close()
	columnTypes, err := rows.ColumnTypes()
	if err != nil {
		return fmt.Errorf("Error querying sequence %s: %v", qualifiedName, err)
	}
	// minimum_value, maximum_value, start_value all match the sequence data type;
	// we arbitrarily use minimum_value (col [0]) here
	dataType := strings.ToLower(columnTypes[0].DatabaseTypeName())
	if baseType, isUnsigned := strings.CutPrefix(dataType, "unsigned "); isUnsigned {
		// driver annoyingly puts unsigned modifier BEFORE base. Fix it to be after.
		dataType = baseType + " unsigned"
	}
	seq.Type = ParseColumnType(dataType)
	for rows.Next() {
		err := rows.Scan(&seq.Minimum, &seq.Maximum, &seq.Start, &seq.Increment, &seq.CacheSize, &seq.Cycle)
		if err != nil {
			return fmt.Errorf("Error querying sequence %s: %v", qualifiedName, err)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("Error querying sequence %s: %v", qualifiedName, err)
	}
	return nil
}

// This is currently only used in tests; we don't obtain the server SHOW CREATE
// SEQUENCE during introspection, as all values can be obtained without parsing.
func showCreateSequence(ctx context.Context, db *sql.DB, schema, sequence string) (create string, err error) {
	return showCreateObject(ctx, db, schema, ObjectTypeSequence, sequence)
}
