package applier

import (
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	"github.com/skeema/mybase"
	"github.com/skeema/skeema/internal/tengo"
)

// Printer formats and displays a statement, ideally in a manner that is
// readable even if called concurrently from multiple goroutines.
type Printer interface {
	Print(ps PlannedStatement)

	// ExternalOutput returns the STDOUT and STDERR writers to use for an
	// external command run on behalf of the supplied instance.
	ExternalOutput(instanceName string) (stdout, stderr io.Writer)
}

// Finisher is an interface for printers that have cleanup output when finished
// operating on a given Target.
type Finisher interface {
	Printer
	Finish(*Target)
}

// standardPrinter displays full output for each statement.
type standardPrinter struct {
	lastStdoutInstance  string
	lastStdoutSchema    string
	lastStdoutDelimiter string
	concurrent          bool
	stdout              io.Writer
	stderr              io.Writer
	m                   sync.Mutex
}

// instanceDiffPrinter displays instances that have schema differences, rather
// than full output of each statement. Each differing instance is printed only
// once, even if multiple schema differences are present among one or more
// distinct schemas.
type instanceDiffPrinter struct {
	seenInstance map[string]bool
	m            sync.Mutex
}

// NewPrinter returns a standard printer (displaying all generated SQL), unless
// the supplied configuration requests only outputting names of instances that
// have differences.
func NewPrinter(cfg *mybase.Config) Printer {
	if cfg.GetBool("brief") {
		return &instanceDiffPrinter{
			seenInstance: make(map[string]bool),
		}
	}
	concurrency, _ := cfg.GetInt("concurrent-servers")
	return &standardPrinter{
		lastStdoutDelimiter: ";",
		concurrent:          concurrency > 1,
		stdout:              os.Stdout,
		stderr:              os.Stderr,
	}
}

// Print outputs stmt to STDOUT, in a way that prevents interleaving of output
// from multiple goroutines.
func (p *standardPrinter) Print(stmt PlannedStatement) {
	p.m.Lock()
	defer p.m.Unlock()
	cs := stmt.ClientState()

	// If using a nonstandard delimiter and about to switch to a new instance or
	// schema, restore standard delimiter first to avoid USE with nonstandard delim
	if p.lastStdoutDelimiter != ";" && (cs.InstanceName != p.lastStdoutInstance || cs.SchemaName != p.lastStdoutSchema) {
		fmt.Fprint(p.stdout, "DELIMITER ;\n")
		p.lastStdoutDelimiter = ";"
	}

	if cs.InstanceName != p.lastStdoutInstance {
		fmt.Fprintln(p.stdout, "-- server:", displayInstanceName(cs.InstanceName))
		p.lastStdoutInstance = cs.InstanceName
		p.lastStdoutSchema = ""
	}
	if cs.SchemaName != p.lastStdoutSchema && cs.SchemaName != "" {
		fmt.Fprintf(p.stdout, "USE %s;\n", tengo.EscapeIdentifier(cs.SchemaName))
		p.lastStdoutSchema = cs.SchemaName
	}
	if cs.Delimiter != p.lastStdoutDelimiter && cs.Delimiter != "" {
		fmt.Fprintf(p.stdout, "DELIMITER %s\n", cs.Delimiter)
		p.lastStdoutDelimiter = cs.Delimiter
	}
	fmt.Fprint(p.stdout, stmt.Statement(), cs.Delimiter, "\n")
}

// Finish restores the standard semicolon delimiter, if the previous statement
// was for the supplied target and it used a nonstandard delimiter.
func (p *standardPrinter) Finish(t *Target) {
	p.m.Lock()
	defer p.m.Unlock()
	if p.lastStdoutDelimiter != ";" && t.Instance.String() == p.lastStdoutInstance && t.SchemaName == p.lastStdoutSchema {
		fmt.Fprint(p.stdout, "DELIMITER ;\n")
		p.lastStdoutDelimiter = ";"
	}
}

// ExternalOutput returns the writers to use for an external command's STDOUT
// and STDERR. When operating on multiple servers concurrently, each line is
// prefixed with the server name, and writes are serialized to prevent lines
// from concurrent commands from being interleaved.
func (p *standardPrinter) ExternalOutput(instanceName string) (stdout, stderr io.Writer) {
	if !p.concurrent {
		return p.stdout, p.stderr
	}
	prefix := "-- server: " + displayInstanceName(instanceName) + " - "
	return &prefixedLineWriter{m: &p.m, out: p.stdout, prefix: prefix},
		&prefixedLineWriter{m: &p.m, out: p.stderr, prefix: prefix}
}

// Print outputs distinct instances that have statements.
func (idp *instanceDiffPrinter) Print(stmt PlannedStatement) {
	idp.m.Lock()
	defer idp.m.Unlock()
	instString := stmt.ClientState().InstanceName
	if !idp.seenInstance[instString] {
		fmt.Println(instString)
		idp.seenInstance[instString] = true
	}
}

// ExternalOutput satisfies the Printer interface. Brief mode is only used for
// dry-runs, so external commands are never executed in this mode.
func (idp *instanceDiffPrinter) ExternalOutput(instanceName string) (stdout, stderr io.Writer) {
	return os.Stdout, os.Stderr
}

// displayInstanceName formats an instance name for output, omitting the
// default port if present.
func displayInstanceName(instanceName string) string {
	return strings.TrimSuffix(instanceName, ":3306")
}

// prefixedLineWriter wraps an io.Writer, prepending a fixed prefix to each
// line of output. Lines are terminated by \n, \r\n, or \r; the latter is used
// by progress bars of tools such as pt-online-schema-change. A mutex shared
// among all writers for a Printer serializes output, preventing lines from
// concurrent external commands from being interleaved.
type prefixedLineWriter struct {
	m       *sync.Mutex
	out     io.Writer
	prefix  string
	buf     []byte
	afterCR bool
}

func (w *prefixedLineWriter) Write(p []byte) (int, error) {
	w.m.Lock()
	defer w.m.Unlock()
	for _, b := range p {
		switch b {
		case '\r':
			if len(w.buf) > 0 {
				w.flushLocked()
			}
			w.afterCR = true
		case '\n':
			if !w.afterCR {
				w.flushLocked()
			}
			w.afterCR = false
		default:
			w.afterCR = false
			w.buf = append(w.buf, b)
		}
	}
	return len(p), nil
}

// Flush writes any buffered partial line to the underlying writer.
func (w *prefixedLineWriter) Flush() error {
	w.m.Lock()
	defer w.m.Unlock()
	if len(w.buf) > 0 {
		w.flushLocked()
	}
	w.afterCR = false
	return nil
}

func (w *prefixedLineWriter) flushLocked() {
	fmt.Fprintf(w.out, "%s%s\n", w.prefix, w.buf)
	w.buf = w.buf[:0]
}
