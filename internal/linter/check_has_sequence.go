package linter

import (
	"github.com/skeema/skeema/internal/tengo"
)

func init() {
	RegisterRule(Rule{
		CheckerFunc:     SequenceChecker(hasSequenceChecker),
		Name:            "has-sequence",
		Description:     "Flag any use of MariaDB sequences; intended for environments that restrict their presence",
		DefaultSeverity: SeverityIgnore,
	})
}

func hasSequenceChecker(seq *tengo.Sequence, _ string, _ *tengo.Schema, _ *Options) *Note {
	return &Note{
		Summary: "Sequence present",
		Message: seq.ObjectKey().String() + " found. Some environments restrict use of sequences due to operational complexity, and lack of portability to mainline MySQL.",
	}
}

// SequenceChecker is a function that looks for problems in an sequence. Sequence checks
// are always strictly binary: either a single note is found, or no note is
// found.
type SequenceChecker func(seq *tengo.Sequence, createStatement string, schema *tengo.Schema, opts *Options) *Note

// CheckObject provides arg conversion in order for SequenceChecker functions to
// satisfy the ObjectChecker interface.
func (sc SequenceChecker) CheckObject(object tengo.DefKeyer, createStatement string, schema *tengo.Schema, opts *Options) []Note {
	if sequence, ok := object.(*tengo.Sequence); ok {
		if note := sc(sequence, createStatement, schema, opts); note != nil {
			return []Note{*note}
		}
	}
	return nil
}
