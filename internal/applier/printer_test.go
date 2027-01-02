package applier

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/skeema/mybase"
	"github.com/skeema/skeema/internal/fs"
	"github.com/skeema/skeema/internal/shellout"
	"github.com/skeema/skeema/internal/tengo"
)

func TestPrefixedLineWriter(t *testing.T) {
	testCases := []struct {
		name     string
		writes   []string
		flush    bool
		expected string
	}{
		{
			name:     "complete lines",
			writes:   []string{"hello\nworld\n"},
			expected: "P: hello\nP: world\n",
		},
		{
			name:     "partial lines across writes",
			writes:   []string{"hel", "lo\nwor", "ld\n"},
			expected: "P: hello\nP: world\n",
		},
		{
			name:     "carriage return progress updates",
			writes:   []string{"Copying: 10%\rCopying: 20%\rDone\n"},
			expected: "P: Copying: 10%\nP: Copying: 20%\nP: Done\n",
		},
		{
			name:     "CRLF line endings",
			writes:   []string{"a\r\nb\r\n"},
			expected: "P: a\nP: b\n",
		},
		{
			name:     "blank lines preserved",
			writes:   []string{"a\n\nb\n"},
			expected: "P: a\nP: \nP: b\n",
		},
		{
			name:     "unterminated line flushed",
			writes:   []string{"no newline"},
			flush:    true,
			expected: "P: no newline\n",
		},
		{
			name:     "flush with empty buffer",
			writes:   []string{"a\n"},
			flush:    true,
			expected: "P: a\n",
		},
		{
			name:     "CRLF blank line between lines preserved",
			writes:   []string{"x\r\n\r\ny\r\n"},
			expected: "P: x\nP: \nP: y\n",
		},
		{
			name:     "leading CRLF blank line preserved",
			writes:   []string{"\r\nHello\n"},
			expected: "P: \nP: Hello\n",
		},
		{
			name:     "CR and LF split across separate writes",
			writes:   []string{"abc\r", "\ndef\n"},
			expected: "P: abc\nP: def\n",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			w := &prefixedLineWriter{m: &sync.Mutex{}, out: &buf, prefix: "P: "}
			for _, s := range tc.writes {
				if n, err := w.Write([]byte(s)); err != nil || n != len(s) {
					t.Fatalf("Write(%q) returned (%d, %v), expected (%d, nil)", s, n, err, len(s))
				}
			}
			if tc.flush {
				if err := w.Flush(); err != nil {
					t.Fatalf("Unexpected error from Flush(): %v", err)
				}
			}
			if actual := buf.String(); actual != tc.expected {
				t.Errorf("Expected output %q, instead found %q", tc.expected, actual)
			}
		})
	}
}

func TestPrefixedLineWriterConcurrent(t *testing.T) {
	var buf bytes.Buffer
	m := &sync.Mutex{}
	servers := []string{"db1", "db2"}
	const linesPerServer = 100
	var wg sync.WaitGroup
	for _, server := range servers {
		w := &prefixedLineWriter{m: m, out: &buf, prefix: "-- server: " + server + " - "}
		wg.Add(1)
		go func(server string, w *prefixedLineWriter) {
			defer wg.Done()
			for n := 0; n < linesPerServer; n++ {
				// Write each line in two parts, to verify that partial lines are
				// buffered per-writer and never interleaved with another writer's output
				fmt.Fprintf(w, "copying %s table %d: ", server, n)
				fmt.Fprint(w, "done\n")
			}
		}(server, w)
	}
	wg.Wait()

	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != len(servers)*linesPerServer {
		t.Fatalf("Expected %d lines of output, instead found %d", len(servers)*linesPerServer, len(lines))
	}
	seen := make(map[string]bool, len(lines))
	for _, line := range lines {
		seen[line] = true
	}
	for _, server := range servers {
		for n := 0; n < linesPerServer; n++ {
			expected := fmt.Sprintf("-- server: %s - copying %s table %d: done", server, server, n)
			if !seen[expected] {
				t.Errorf("Missing expected output line %q", expected)
			}
		}
	}
}

func TestExternalOutput(t *testing.T) {
	newPrinter := func(concurrency string) (*standardPrinter, *bytes.Buffer, *bytes.Buffer) {
		t.Helper()
		cfg := mybase.SimpleConfig(map[string]string{
			"brief":              "0",
			"concurrent-servers": concurrency,
		})
		printer := NewPrinter(cfg)
		sp, ok := printer.(*standardPrinter)
		if !ok {
			t.Fatalf("Expected NewPrinter to return *standardPrinter, instead found %T", printer)
		}
		stdout, stderr := &bytes.Buffer{}, &bytes.Buffer{}
		sp.stdout, sp.stderr = stdout, stderr
		return sp, stdout, stderr
	}

	t.Run("sequential", func(t *testing.T) {
		printer, stdout, stderr := newPrinter("1")
		outWriter, errWriter := printer.ExternalOutput("db1.example.com:3306")
		if outWriter != stdout || errWriter != stderr {
			t.Errorf("Expected sequential mode to return raw writers, instead found %T and %T", outWriter, errWriter)
		}
	})

	t.Run("concurrent", func(t *testing.T) {
		printer, stdout, stderr := newPrinter("2")
		outWriter, errWriter := printer.ExternalOutput("db1.example.com:3306")
		if _, ok := outWriter.(*prefixedLineWriter); !ok {
			t.Errorf("Expected prefixed STDOUT writer, instead found %T", outWriter)
		}
		if _, ok := errWriter.(*prefixedLineWriter); !ok {
			t.Errorf("Expected prefixed STDERR writer, instead found %T", errWriter)
		}
		fmt.Fprint(outWriter, "line 1\nline 2\n")
		fmt.Fprint(errWriter, "err 1\n")
		expectedOut := "-- server: db1.example.com - line 1\n-- server: db1.example.com - line 2\n"
		if stdout.String() != expectedOut {
			t.Errorf("Expected STDOUT %q, instead found %q", expectedOut, stdout.String())
		}
		expectedErr := "-- server: db1.example.com - err 1\n"
		if stderr.String() != expectedErr {
			t.Errorf("Expected STDERR %q, instead found %q", expectedErr, stderr.String())
		}
	})

	t.Run("nonstandard port preserved", func(t *testing.T) {
		printer, stdout, _ := newPrinter("2")
		outWriter, _ := printer.ExternalOutput("db1.example.com:3307")
		fmt.Fprint(outWriter, "hello\n")
		expected := "-- server: db1.example.com:3307 - hello\n"
		if stdout.String() != expected {
			t.Errorf("Expected STDOUT %q, instead found %q", expected, stdout.String())
		}
	})
}

func TestPlanRunExternalOutput(t *testing.T) {
	testCases := []struct {
		name        string
		concurrency string
		expectedOut string
		expectedErr string
	}{
		{
			name:        "sequential",
			concurrency: "1",
			expectedOut: "line 1\nline 2\n",
			expectedErr: "err 1\n",
		},
		{
			name:        "concurrent",
			concurrency: "2",
			expectedOut: "-- server: db1.example.com - line 1\n-- server: db1.example.com - line 2\n",
			expectedErr: "-- server: db1.example.com - err 1\n",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := mybase.SimpleConfig(map[string]string{
				"brief":              "0",
				"concurrent-servers": tc.concurrency,
				"dry-run":            "0",
			})
			printer := NewPrinter(cfg).(*standardPrinter)
			stdout, stderr := &bytes.Buffer{}, &bytes.Buffer{}
			printer.stdout, printer.stderr = stdout, stderr

			instance := &tengo.Instance{Host: "db1.example.com", Port: 3306}
			target := &Target{
				Instance:   instance,
				SchemaName: "testdb",
				Dir:        &fs.Dir{Config: cfg},
			}
			ddl := &DDLStatement{
				shellOut:   shellout.New(`printf 'line 1\nline 2\n'; printf 'err 1\n' 1>&2`),
				instance:   instance,
				schemaName: "testdb",
			}
			plan := &Plan{Target: target, Statements: []PlannedStatement{ddl}}
			if skipCount := plan.Run(printer); skipCount != 0 {
				t.Errorf("Expected skipCount 0, instead found %d", skipCount)
			}
			if !strings.Contains(stdout.String(), tc.expectedOut) {
				t.Errorf("Expected STDOUT to contain %q, instead found %q", tc.expectedOut, stdout.String())
			}
			if !strings.Contains(stderr.String(), tc.expectedErr) {
				t.Errorf("Expected STDERR to contain %q, instead found %q", tc.expectedErr, stderr.String())
			}
			if tc.concurrency == "1" && strings.Contains(stdout.String(), "-- server: db1.example.com - ") {
				t.Errorf("Did not expect prefixed output in sequential mode, instead found %q", stdout.String())
			}
		})
	}
}

func TestPlanRunConcurrentOutput(t *testing.T) {
	cfg := mybase.SimpleConfig(map[string]string{
		"brief":              "0",
		"concurrent-servers": "2",
		"dry-run":            "0",
	})
	printer := NewPrinter(cfg).(*standardPrinter)
	stdout, stderr := &bytes.Buffer{}, &bytes.Buffer{}
	printer.stdout, printer.stderr = stdout, stderr

	hosts := []string{"db1.example.com", "db2.example.com"}
	const linesPerHost = 50
	var wg sync.WaitGroup
	for _, host := range hosts {
		wg.Add(1)
		go func(host string) {
			defer wg.Done()
			instance := &tengo.Instance{Host: host, Port: 3306}
			target := &Target{Instance: instance, SchemaName: "testdb", Dir: &fs.Dir{Config: cfg}}
			command := fmt.Sprintf(
				`for i in $(seq 1 %d); do echo "%s line $i"; done; echo "%s error" 1>&2`,
				linesPerHost, host, host,
			)
			ddl := &DDLStatement{shellOut: shellout.New(command), instance: instance, schemaName: "testdb"}
			plan := &Plan{Target: target, Statements: []PlannedStatement{ddl}}
			if skipCount := plan.Run(printer); skipCount != 0 {
				t.Errorf("Expected skipCount 0 for %s, instead found %d", host, skipCount)
			}
		}(host)
	}
	wg.Wait()

	for _, host := range hosts {
		prefix := "-- server: " + host + " - "
		for i := 1; i <= linesPerHost; i++ {
			expected := fmt.Sprintf("%s%s line %d\n", prefix, host, i)
			if !strings.Contains(stdout.String(), expected) {
				t.Errorf("Missing expected STDOUT line %q", expected)
			}
		}
		expectedErr := prefix + host + " error\n"
		if !strings.Contains(stderr.String(), expectedErr) {
			t.Errorf("Missing expected STDERR line %q", expectedErr)
		}
	}
	for _, line := range strings.Split(stdout.String(), "\n") {
		if strings.Contains(line, "db1.example.com") && strings.Contains(line, "db2.example.com") {
			t.Errorf("Found interleaved STDOUT line %q", line)
		}
	}
}
