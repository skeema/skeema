// Package workspace provides functions for interacting with a temporary MySQL
// schema. It manages creating a schema on a desired location (either an
// existing MySQL instance, or a dynamically-controlled Docker instance),
// running SQL DDL or DML, introspecting the resulting schema, and cleaning
// up the schema when it is no longer needed. Callers primarily interact with
// workspaces using the ExecLogicalSchema function.
package workspace

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"
	log "github.com/sirupsen/logrus"
	"github.com/skeema/skeema/internal/fs"
	"github.com/skeema/skeema/internal/tengo"
	"golang.org/x/sync/errgroup"
)

// Workspace represents a "scratch space" for DDL operations and schema
// introspection.
type Workspace interface {
	// ConnectionPool returns a *sql.DB representing a connection pool for
	// interacting with the workspace. The pool should already be using the
	// correct default database for interacting with the workspace schema.
	ConnectionPool(params string) (*sql.DB, error)

	// IntrospectSchema returns a struct containing the current state of the
	// workspace schema, along with other metadata about the workspace's
	// execution environment.
	IntrospectSchema() (IntrospectionResult, error)

	// Cleanup cleans up the workspace, leaving it in a state where it could be
	// re-used/re-initialized as needed. Repeated calls to Cleanup() may error.
	// The arg may be nil, and/or the implementation may ignore the arg; it is
	// supplied to optionally improve performance where relevant.
	Cleanup(schema *tengo.Schema) error
}

// IntrospectionResult bundles a tengo.Schema with metadata from the workspace's
// underlying tengo.Instance.
type IntrospectionResult struct {
	Schema  *tengo.Schema
	Flavor  tengo.Flavor
	SQLMode string
	Info    string // human-readable text describing workspace config
}

// New returns a pointer to a ready-to-use Workspace, using the configuration
// specified in opts.
func New(opts Options) (Workspace, error) {
	switch opts.Type {
	case TypeTempSchema:
		return NewTempSchema(opts)
	case TypeLocalDocker:
		return NewLocalDocker(opts)
	}
	return nil, fmt.Errorf("Unsupported workspace type %v", opts.Type)
}

// ShutdownFunc is a function that manages final cleanup of a Workspace upon
// completion of a request or process. It may optionally use args, passed
// through by Shutdown(), to determine whether or not a Workspace needs to be
// cleaned up. It should return true if cleanup occurred (meaning that the
// ShutdownFunc should be de-registered from future calls to Shutdown()), or
// false otherwise.
type ShutdownFunc func(...any) bool

var shutdownFuncs []ShutdownFunc
var shutdownFuncMutex sync.Mutex

// Shutdown performs any necessary cleanup operations prior to the program
// exiting. For example, if containers need to be stopped or destroyed, it is
// most efficient to do so at program exit, rather than needlessly doing so
// for each workspace invocation.
// It is recommended that programs importing this package call Shutdown as a
// deferred function in main().
func Shutdown(args ...any) {
	shutdownFuncMutex.Lock()
	defer shutdownFuncMutex.Unlock()
	retainedFuncs := make([]ShutdownFunc, 0, len(shutdownFuncs))
	for _, f := range shutdownFuncs {
		if deregister := f(args...); !deregister {
			retainedFuncs = append(retainedFuncs, f)
		}
	}
	shutdownFuncs = retainedFuncs
}

// RegisterShutdownFunc registers a function to be executed by Shutdown.
// Structs satisfying the Workspace interface may optionally use this function
// to track actions to perform at shutdown time, such as stopping or destroying
// containers.
func RegisterShutdownFunc(f ShutdownFunc) {
	shutdownFuncMutex.Lock()
	defer shutdownFuncMutex.Unlock()
	shutdownFuncs = append(shutdownFuncs, f)
}

// StatementError represents a problem that occurred when executing a specific
// tengo.Statement in a Workspace.
type StatementError struct {
	*tengo.Statement
	Err error
}

// Error satisfies the builtin error interface.
func (se *StatementError) Error() string {
	loc := se.Location()
	if loc == "" {
		return fmt.Sprintf("%s [Full SQL: %s]", se.Err.Error(), se.Body())
	}
	return fmt.Sprintf("%s: %s", loc, se.Err.Error())
}

func (se *StatementError) String() string {
	return se.Error()
}

// ErrorNumber returns the server error code corresponding to Err if it is a
// driver-provided error. Otherwise, it returns 0.
func (se *StatementError) ErrorNumber() uint16 {
	if merr, ok := errors.AsType[*mysql.MySQLError](se.Err); ok {
		return merr.Number
	}
	return 0
}

// Timers describes execution time for different stages of ExecLogicalSchema's
// operation.
type Timers struct {
	Init       time.Duration // Create or start container (if applicable), create database
	Populate   time.Duration // Create objects (tables, procs, etc)
	Introspect time.Duration // Introspect objects
	Cleanup    time.Duration // Drop tables (separately for breaks in lock time), drop database
}

func (timers Timers) Total() time.Duration {
	// Pre-round the individual durations so that the numbers in String() add up
	ms := timers.Init.Milliseconds() + timers.Populate.Milliseconds() + timers.Introspect.Milliseconds() + timers.Cleanup.Milliseconds()
	return time.Duration(ms) * time.Millisecond
}

func (timers Timers) String() string {
	return fmt.Sprintf(
		"Init=%dms Populate=%dms Introspect=%dms Cleanup=%dms -> Total=%s",
		timers.Init.Milliseconds(),
		timers.Populate.Milliseconds(),
		timers.Introspect.Milliseconds(),
		timers.Cleanup.Milliseconds(),
		timers.Total().Round(time.Millisecond),
	)
}

// Schema captures the result of executing the SQL from an fs.LogicalSchema
// in a workspace, and then introspecting the resulting schema. It wraps the
// introspected tengo.Schema, alongside the original fs.LogicalSchema, the
// Flavor of the workspace used, and any SQL errors that occurred.
type Schema struct {
	*tengo.Schema
	LogicalSchema *fs.LogicalSchema
	Flavor        tengo.Flavor
	Failures      []*StatementError
	Info          string // human-readable info on execution environment used for workspace
	Timers        Timers // performance timing for each stage of workspace execution
}

// FailedKeys returns a slice of tengo.ObjectKey values corresponding to
// statements that had SQL errors when executed.
func (wsSchema *Schema) FailedKeys() (result []tengo.ObjectKey) {
	for _, statementError := range wsSchema.Failures {
		result = append(result, statementError.ObjectKey())
	}
	return result
}

// ExecLogicalSchema converts a LogicalSchema into a workspace.Schema. It
// obtains a Workspace, executes the creation DDL contained in a LogicalSchema
// there, introspects it into a *tengo.Schema, cleans up the Workspace, and then
// returns a value containing the introspected schema and any SQL errors (e.g.
// tables that could not be created). Such individual statement errors are not
// fatal and are not included in the error return value. The error return value
// only represents fatal errors that prevented the entire process.
// Note that if opts.NameCaseMode > tengo.NameCaseAsIs, logicalSchema may be
// modified in-place to force some identifiers to lowercase.
func ExecLogicalSchema(logicalSchema *fs.LogicalSchema, opts Options) (_ *Schema, retErr error) {
	if opts.CreateThreads <= 1 {
		opts.CreateThreads = 1
		opts.CreateChunkSize = 1
	} else if opts.CreateChunkSize > opts.CreateThreads {
		opts.CreateChunkSize = opts.CreateThreads
	}
	if logicalSchema.CharSet != "" {
		opts.DefaultCharacterSet = logicalSchema.CharSet
	}
	if logicalSchema.Collation != "" {
		opts.DefaultCollation = logicalSchema.Collation
	}
	if opts.NameCaseMode > tengo.NameCaseAsIs {
		if err := logicalSchema.LowerCaseNames(opts.NameCaseMode); err != nil {
			return nil, err
		}
	}

	timerStart := time.Now()
	ws, err := New(opts)
	if err != nil {
		return nil, err
	}

	// ExecLogicalSchema names its error return so that a deferred func can check
	// if an error occurred, but otherwise intentionally does not use named return
	// variables, and instead declares new local vars for all other usage. This is
	// to avoid mistakes with variable shadowing, nil pointer panics, etc which are
	// common when dealing with named returns and deferred anonymous functions.
	wsSchema := &Schema{
		LogicalSchema: logicalSchema,
		Failures:      []*StatementError{},
	}
	defer func() {
		cleanupTimerStart := time.Now()
		cleanupErr := ws.Cleanup(wsSchema.Schema)
		wsSchema.Timers.Cleanup = time.Since(cleanupTimerStart)
		// We only care about a cleanup error if the original returned error was nil
		if retErr == nil && cleanupErr != nil {
			retErr = cleanupErr
		}
	}()

	// Warn if poor performance expected due to combination of instance latency and
	// object count
	if opts.Type == TypeTempSchema && opts.CreateThreads <= 6 && int(opts.Instance.BaseLatency())*len(logicalSchema.Creates) > 5*int(time.Second) {
		log.Warn("With current settings, workspace performance may be poor due to combination of network latency and the number of CREATE statements. Consider tuning workspace options. For more information, visit https://www.skeema.io/docs/features/workspaces/")
	}

	// If CREATE chunking is requested (sending batches of multiple CREATE TABLEs
	// in one round-trip), tables must be separated from non-tables, since
	// multiStatements isn't ever safe with stored programs. Typos in compound
	// statements could cause parser differentials between client and server: the
	// client bases statement termination on use of the current DELIMITER string,
	// whereas the server parses BEGIN...END blocks (which can be nested) to
	// determine where a compound statement ends. So an accidental early END would
	// cause subsequent statements to be executed individually under
	// multiStatements, when the user's intention was for them to be part of a
	// stored program body as per DELIMITER usage.
	var creates, chunkableCreates, createSequences []*tengo.Statement
	expectedObjectCount := len(logicalSchema.Creates)
	for key, stmt := range logicalSchema.Creates {
		// Separate out sequences since they must all be created prior to any tables
		if key.Type == tengo.ObjectTypeSequence {
			createSequences = append(createSequences, stmt)
		} else if opts.CreateChunkSize > 1 && key.Type == tengo.ObjectTypeTable {
			chunkableCreates = append(chunkableCreates, stmt)
		} else {
			creates = append(creates, stmt)
		}
	}

	// Create up to 2 connection pools: if CREATE chunking is enabled, a separate
	// pool with multiStatements is created. And since each new pool actually
	// establishes a connection, these are created concurrently. If the "regular"
	// pool fails, this is fatal; if only the chunking pool fails (which can happen
	// due to proxies lacking multi-statement support), just disable chunking.
	params := "foreign_key_checks=0"
	if opts.SkipBinlog {
		params += "&sql_log_bin=0"
	}
	var db, dbChunk *sql.DB
	var errChunk error
	var connGroup errgroup.Group
	needRegularPool := (expectedObjectCount > len(chunkableCreates))
	if needRegularPool {
		connGroup.Go(func() (err error) {
			db, err = ws.ConnectionPool(params)
			return err
		})
	}
	if len(chunkableCreates) > 0 {
		connGroup.Go(func() (err error) {
			dbChunk, errChunk = ws.ConnectionPool(params + "&multiStatements=true")
			if errChunk != nil {
				// Disable chunking and move everything over to the non-chunked slice
				opts.CreateChunkSize = 1
				creates = append(creates, chunkableCreates...)
				chunkableCreates = []*tengo.Statement{}
				if !needRegularPool {
					// If we didn't have any non-tables, we would normally skip creation of the
					// non-chunked connection pool, so try making one now...
					db, err = ws.ConnectionPool(params)
					if err != nil {
						return err // couldn't create a non-multiStatement pool either!
					}
				}
			} else if !needRegularPool {
				// If we ONLY have tables, and the chunk pool succeeded, we can safely use
				// that same pool for individual table retries as well
				db = dbChunk
			}
			return nil
		})
	}
	if err := connGroup.Wait(); err != nil {
		return nil, fmt.Errorf("Cannot connect to workspace: %w", err)
	}
	if errChunk != nil { // only log warning if the non-chunked conn succeeded
		log.Warnf("Unable to improve workspace performance using multi-statement support: %s\nThis might be caused by a proxy server which doesn't support multi-statements. If so, consider reconfiguring Skeema to bypass the proxy in order to improve performance.", errChunk)
	}
	if db != nil {
		db.SetMaxIdleConns(opts.CreateThreads)
	}
	if dbChunk != nil {
		dbChunk.SetMaxIdleConns(opts.CreateThreads)
	}
	wsSchema.Timers.Init = time.Since(timerStart)
	timerStart = time.Now()

	// Create any sequences (MariaDB-only) first, so that any tables referencing
	// them in DEFAULT clauses won't fail. For simplicity's sake, these are run
	// sequentially, under the assumption it's rare to have a huge number of
	// sequence objects. (If this isn't the case in your environment, please open a
	// feature request issue so that this can be reevaluated!)
	for _, stmt := range createSequences {
		_, err := db.Exec(stmt.Body())
		if err != nil {
			wsSchema.Failures = append(wsSchema.Failures, wrapFailure(stmt, err))
			expectedObjectCount--
		}
	}

	// metaGroup coordinates spawning of two top-level goroutines: one for handling
	// chunked CREATEs, and one for handling non-chunked CREATEs
	var metaGroup sync.WaitGroup

	// execGroup coordinates execution/completion of statements in the workspace.
	// It uses an errgroup instead of a WaitGroup for purpose of limiting
	// concurrency, but not error propagation. Errors are sent to the main
	// goroutine for collection, so they can be retried if appropriate.
	var execGroup errgroup.Group
	execGroup.SetLimit(opts.CreateThreads)

	failuresChan := make(chan *StatementError)

	execSingleCreate := func(stmt *tengo.Statement, ifNotExists bool) {
		var body string
		if ifNotExists {
			body = stmt.IdempotentBody()
		} else {
			body = stmt.Body()
		}
		_, err := db.Exec(body)
		if err != nil {
			failuresChan <- wrapFailure(stmt, err)
		}
	}

	// Non-chunked creates
	metaGroup.Go(func() {
		for _, stmt := range creates {
			execGroup.Go(func() error {
				execSingleCreate(stmt, false)
				return nil
			})
		}
	})

	// Chunked creates: in addition to execGroup's concurrency limit, we further
	// limit how many chunked CREATEs can be sent at once, to avoid overwhelming
	// the server (which could potentially interfere with other workloads)
	var sem chan struct{}
	if len(chunkableCreates) > 0 { // implies opts.CreateThreads and opts.CreateChunkSize are both at least 2
		sem = make(chan struct{}, opts.CreateThreads/opts.CreateChunkSize)
		metaGroup.Go(func() {
			for chunk := range slices.Chunk(chunkableCreates, opts.CreateChunkSize) {
				execGroup.Go(func() error {
					if len(chunk) == 1 { // single-statement leftovers: handle like non-chunked case
						execSingleCreate(chunk[0], false)
						return nil
					}
					chunkStrings := make([]string, 0, len(chunk))
					for _, stmt := range chunk {
						chunkStrings = append(chunkStrings, stmt.Body())
					}
					query := strings.Join(chunkStrings, ";") + ";"
					sem <- struct{}{}
					_, err := dbChunk.Exec(query)
					<-sem
					if err != nil {
						// We don't know which statement in the chunk errored, so retry them
						// individually, using IF NOT EXISTS to avoid erroring on ones that
						// previously succeeded
						for _, stmt := range chunk {
							execSingleCreate(stmt, true)
						}
					}
					return nil
				})
			}
		})
	}

	// Close channels once we're done spawning goroutines (metaGroup) *and* they
	// have all completed (execGroup). This double-group setup avoids races.
	go func() {
		metaGroup.Wait()
		execGroup.Wait()
		close(failuresChan)
		if sem != nil {
			close(sem)
		}
	}()

	// Main goroutine: move failed CREATEs from channel into a slice. This will
	// loop until failuresChan is closed from the logic directly above.
	var createErrors []*StatementError
	for stmtErr := range failuresChan {
		createErrors = append(createErrors, stmtErr)
	}

	// At this point we know all concurrenct execution has completed. It is now
	// safe to examine the failed CREATEs, and sequentially retry any that were
	// caused by deadlocks or metadata lock wait timeouts, which are common with
	// concurrent creation when FKs are present. We also retry errors from CREATE
	// TABLE...LIKE being run out-of-order (only once though; nested chains of
	// CREATE TABLE...LIKE are intentionally not handled.)
	for _, stmtErr := range createErrors {
		if tengo.IsLockConflictError(stmtErr.Err) || tengo.IsObjectNotFoundError(stmtErr.Err) {
			if _, err := db.Exec(stmtErr.Statement.Body()); err == nil {
				continue // retry was successful, don't append to Failures or decrement expectedObjectCount
			} else {
				stmtErr = wrapFailure(stmtErr.Statement, err)
			}
		}
		wsSchema.Failures = append(wsSchema.Failures, stmtErr)
		expectedObjectCount--
	}

	// Run additional sequential statements without concurrency.
	// This includes any ALTER statements, which have concurrency issues with FKs.
	var sequentialStatements []*tengo.Statement
	sequentialStatements = append(sequentialStatements, logicalSchema.Alters...)
	for _, stmt := range sequentialStatements {
		if _, err := db.Exec(stmt.Body()); err != nil {
			wsSchema.Failures = append(wsSchema.Failures, wrapFailure(stmt, err))
			if stmt.Type == tengo.StatementTypeCreate {
				expectedObjectCount--
			}
		}
	}
	wsSchema.Timers.Populate = time.Since(timerStart)

	timerStart = time.Now()
	result, err := ws.IntrospectSchema()
	wsSchema.Schema = result.Schema
	wsSchema.Flavor = result.Flavor
	wsSchema.Info = result.Info
	wsSchema.Timers.Introspect = time.Since(timerStart)
	if err == nil && expectedObjectCount != wsSchema.Schema.ObjectCount() {
		err = fmt.Errorf("Expected workspace to contain %d objects, but instead found %d", expectedObjectCount, wsSchema.Schema.ObjectCount())
	}

	return wsSchema, err
}

func wrapFailure(statement *tengo.Statement, err error) *StatementError {
	stmtErr := &StatementError{
		Statement: statement,
	}
	if tengo.IsSyntaxError(err) {
		stmtErr.Err = fmt.Errorf("SQL syntax error: %w", err)
	} else {
		stmtErr.Err = fmt.Errorf("Error executing DDL in workspace: %w", err)
	}
	return stmtErr
}

// releaseFunc is a function to release a lock obtained by getLock
type releaseFunc func()

func getLock(instance *tengo.Instance, lockName string, maxWait time.Duration) (releaseFunc, error) {
	db, err := instance.CachedConnectionPool("", "")
	if err != nil {
		return nil, err
	}
	lockConn, err := db.Conn(context.Background())
	if err != nil {
		return nil, err
	}

	done := make(chan struct{})
	release := func() {
		close(done)
	}
	connMaintainer := func() {
		var result int
		defer lockConn.Close()
		for {
			select {
			case <-done:
				err := lockConn.QueryRowContext(context.Background(), "SELECT RELEASE_LOCK(?)", lockName).Scan(&result)
				if err != nil || result != 1 {
					log.Warnf("%s: Failed to release workspace lock, or lock released early due to connection being dropped: %s [%d]", instance, err, result)
				}
				return
			case <-time.After(750 * time.Millisecond):
				err := lockConn.QueryRowContext(context.Background(), "SELECT 1").Scan(&result)
				if err != nil {
					log.Warnf("%s: Workspace lock released early due to connection being dropped: %s", instance, err)
					return
				}
			}
		}
	}

	var getLockResult, attempts int
	start := time.Now()
	for time.Since(start) < maxWait {
		// Only using a timeout of 1 sec on each query to avoid potential issues with
		// query killers, spurious slow query logging, etc
		err := lockConn.QueryRowContext(context.Background(), "SELECT GET_LOCK(?, 1)", lockName).Scan(&getLockResult)
		if err == nil && getLockResult == 1 {
			// Launch a goroutine to keep the connection active, and release the lock
			// once the ReleaseFunc is called
			go connMaintainer()
			return release, nil
		}
		if attempts++; attempts == 3 {
			log.Warnf("Obtaining a workspace lock on %s is taking longer than expected. Some other Skeema process or thread may be holding the lock already. This operation will be re-attempted for up to %s total.", instance, maxWait)
		}
	}
	return nil, errors.New("Unable to acquire lock before timeout")
}
