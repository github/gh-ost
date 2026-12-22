/*
   Copyright 2025 GitHub Inc.
	 See https://github.com/github/gh-ost/blob/master/LICENSE
*/

package logic

import (
	"crypto/sha1"
	gosql "database/sql"
	"encoding/hex"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/github/gh-ost/go/base"
	"github.com/github/gh-ost/go/binlog"
	"github.com/github/gh-ost/go/metrics"
	"github.com/github/gh-ost/go/sql"

	"context"
	"database/sql/driver"

	"errors"
	"sync"

	"github.com/github/gh-ost/go/mysql"
	drivermysql "github.com/go-sql-driver/mysql"
	"github.com/openark/golib/sqlutils"
)

const (
	GhostChangelogTableComment = "gh-ost changelog"
	atomicCutOverMagicHint     = "ghost-cut-over-sentry"
	moveTablesSourceLockName   = "gh-ost-move-tables"

	moveTablesCutOverCheckpointTimeout = 10 * time.Second
)

// ErrNoCheckpointFound is returned when an empty checkpoint table is queried.
var ErrNoCheckpointFound = errors.New("no checkpoint found in _ghk table")

type dmlBuildResult struct {
	query     string
	args      []interface{}
	rowsDelta int64
	err       error
}

func newDmlBuildResult(query string, args []interface{}, rowsDelta int64, err error) *dmlBuildResult {
	return &dmlBuildResult{
		query:     query,
		args:      args,
		rowsDelta: rowsDelta,
		err:       err,
	}
}

func newDmlBuildResultError(err error) *dmlBuildResult {
	return &dmlBuildResult{
		err: err,
	}
}

// Applier connects and writes the applier-server, which is the server where migration
// happens. This is typically the master, but could be a replica when `--test-on-replica` or
// `--execute-on-replica` are given.
// Applier is the one to actually write row data and apply binlog events onto the ghost table.
// It is where the ghost & changelog tables get created. It is where the cut-over phase happens.
type Applier struct {
	connectionConfig  *mysql.ConnectionConfig
	db                *gosql.DB
	singletonDB       *gosql.DB
	migrationContext  *base.MigrationContext
	finishedMigrating int64
	name              string

	CurrentCoordinatesMutex       sync.Mutex
	CurrentCoordinates            mysql.BinlogCoordinates
	AppliedTransactionCoordinates mysql.BinlogCoordinates

	LastIterationRangeMutex     sync.Mutex
	LastIterationRangeMinValues *sql.ColumnValues
	LastIterationRangeMaxValues *sql.ColumnValues

	dmlDeleteQueryBuilder        *sql.DMLDeleteQueryBuilder
	dmlInsertQueryBuilder        *sql.DMLInsertQueryBuilder
	dmlUpdateQueryBuilder        *sql.DMLUpdateQueryBuilder
	checkpointInsertQueryBuilder *sql.CheckpointInsertQueryBuilder

	migrationLockConn *gosql.Conn
	migrationLockDB   *gosql.DB
	migrationLockName string
	migrationLockStop chan struct{}
	migrationLockDone chan struct{}

	moveTablesTargetDB         *gosql.DB
	moveTablesConnectionConfig *mysql.ConnectionConfig

	// moveTablesBuilders holds the per-table query builders, keyed by source
	// table name. In move-tables mode there is one entry per migrated table; DML
	// is routed to the right set at apply time using the TableName already on each
	// binlog DML event. Empty in standard (single-table) mode.
	moveTablesBuilders map[string]*moveTableBuilders
}

// moveTableBuilders holds the query builders and schema needed to copy and apply
// DML for a single migrated table in move-tables mode. One instance exists per
// table; the applier selects the right instance by source table name.
type moveTableBuilders struct {
	uniqueKey                   *sql.UniqueKey
	originalTableColumns        *sql.ColumnList
	dmlDeleteQueryBuilder       *sql.DMLDeleteQueryBuilder
	dmlInsertQueryBuilder       *sql.DMLInsertQueryBuilder
	dmlUpdateQueryBuilder       *sql.DMLUpdateQueryBuilder
	copySelectFirstQueryBuilder *sql.MoveTableCopySelectQueryBuilder
	copySelectNextQueryBuilder  *sql.MoveTableCopySelectQueryBuilder
	copyInsertQueryBuilder      *sql.MoveTableCopyInsertQueryBuilder
}

func NewApplier(migrationContext *base.MigrationContext) *Applier {
	return &Applier{
		connectionConfig:  migrationContext.ApplierConnectionConfig,
		migrationContext:  migrationContext,
		finishedMigrating: 0,
		name:              "applier",

		moveTablesConnectionConfig: migrationContext.MoveTables.ConnectionConfig,
	}
}

func (apl *Applier) checkpointDB() *gosql.DB {
	if apl.migrationContext.IsMoveTablesMode() && apl.moveTablesTargetDB != nil {
		return apl.moveTablesTargetDB
	}
	return apl.db
}

func (apl *Applier) checkpointDatabaseName() string {
	if apl.migrationContext.IsMoveTablesMode() {
		return apl.migrationContext.GetTargetDatabaseName()
	}
	return apl.migrationContext.DatabaseName
}

func (apl *Applier) checkpointDrainGTIDString(chk *Checkpoint) string {
	if chk == nil || chk.MoveTablesCutOverDrainGTID == nil || chk.MoveTablesCutOverDrainGTID.IsEmpty() {
		return ""
	}
	return chk.MoveTablesCutOverDrainGTID.String()
}

func (apl *Applier) checkpointRangeColumnNames() (minColumnNames []string, maxColumnNames []string) {
	for _, col := range apl.migrationContext.UniqueKey.Columns.Columns() {
		minColumnNames = append(minColumnNames, sql.TruncateColumnName(col.Name, sql.MaxColumnNameLength-4)+"_min")
		maxColumnNames = append(maxColumnNames, sql.TruncateColumnName(col.Name, sql.MaxColumnNameLength-4)+"_max")
	}
	return minColumnNames, maxColumnNames
}

// compileMigrationKeyWarningRegex compiles a regex pattern that matches duplicate key warnings
// for the migration's unique key. Duplicate warnings are formatted differently across MySQL versions,
// hence the optional table name prefix. Metacharacters in table/index names are escaped to avoid
// regex syntax errors.
func (apl *Applier) compileMigrationKeyWarningRegex() (*regexp.Regexp, error) {
	if apl.migrationContext.IsMoveTablesMode() {
		return apl.compileMoveTablesKeyWarningRegex()
	}
	return compileKeyWarningRegex(apl.migrationContext.GetGhostTableName(), apl.migrationContext.UniqueKey.NameInGhostTable)
}

// compileMoveTablesKeyWarningRegex builds one duplicate-key warning regex
// covering every migrated table's unique key. A duplicate on any migrated
// table's key is an expected artifact of binlog replay after bulk copy, so a
// combined alternation is sufficient and avoids singling out a representative
// table (a DML batch may interleave statements for several tables).
func (apl *Applier) compileMoveTablesKeyWarningRegex() (*regexp.Regexp, error) {
	var alternatives []string
	for _, mt := range apl.migrationContext.OrderedMoveTables() {
		if mt.UniqueKey == nil {
			continue
		}
		escapedTable := regexp.QuoteMeta(mt.TargetTableName)
		escapedKey := regexp.QuoteMeta(mt.UniqueKey.NameInGhostTable)
		alternatives = append(alternatives, fmt.Sprintf(`(%s\.)?%s`, escapedTable, escapedKey))
	}
	if len(alternatives) == 0 {
		return regexp.Compile(`$.^`) // matches nothing
	}
	pattern := fmt.Sprintf(`for key '(%s)'`, strings.Join(alternatives, "|"))
	migrationKeyRegex, err := regexp.Compile(pattern)
	if err != nil {
		return nil, fmt.Errorf("failed to compile move-tables key pattern: %w", err)
	}
	return migrationKeyRegex, nil
}

// compileKeyWarningRegex compiles the duplicate-key warning regex for a specific
// target table + unique key name. In move-tables mode each table has its own
// unique key, so the duplicate-key filter must be compiled per table.
func compileKeyWarningRegex(targetTableName, uniqueKeyName string) (*regexp.Regexp, error) {
	escapedTable := regexp.QuoteMeta(targetTableName)
	escapedKey := regexp.QuoteMeta(uniqueKeyName)
	migrationUniqueKeyPattern := fmt.Sprintf(`for key '(%s\.)?%s'`, escapedTable, escapedKey)
	migrationKeyRegex, err := regexp.Compile(migrationUniqueKeyPattern)
	if err != nil {
		return nil, fmt.Errorf("failed to compile migration key pattern: %w", err)
	}
	return migrationKeyRegex, nil
}

func (apl *Applier) InitDBConnections() (err error) {
	applierUri := apl.connectionConfig.GetDBUri(apl.migrationContext.GetTargetDatabaseName())
	uriWithMulti := fmt.Sprintf("%s&multiStatements=true", applierUri)
	if apl.db, _, err = mysql.GetDB(apl.migrationContext.Uuid, uriWithMulti); err != nil {
		return err
	}
	singletonApplierUri := fmt.Sprintf("%s&timeout=0", applierUri)
	if apl.singletonDB, _, err = mysql.GetDB(apl.migrationContext.Uuid, singletonApplierUri); err != nil {
		return err
	}
	apl.singletonDB.SetMaxOpenConns(1)
	version, err := base.ValidateConnection(apl.db, apl.connectionConfig, apl.migrationContext, apl.name)
	if err != nil {
		return err
	}
	if apl.migrationContext.IsMoveTablesMode() && apl.migrationContext.InspectorMySQLVersion != "" && mysql.FlavorFor(version) != mysql.FlavorFor(apl.migrationContext.InspectorMySQLVersion) {
		return fmt.Errorf("move-tables target flavor %s does not match source read host flavor %s", mysql.FlavorFor(version), mysql.FlavorFor(apl.migrationContext.InspectorMySQLVersion))
	}
	if _, err := base.ValidateConnection(apl.singletonDB, apl.connectionConfig, apl.migrationContext, apl.name); err != nil {
		return err
	}
	apl.migrationContext.ApplierMySQLVersion = version
	if err := apl.validateAndReadGlobalVariables(); err != nil {
		return err
	}
	if !apl.migrationContext.AliyunRDS && !apl.migrationContext.GoogleCloudPlatform && !apl.migrationContext.AzureMySQL {
		if impliedKey, err := mysql.GetInstanceKey(apl.db); err != nil {
			return err
		} else {
			apl.connectionConfig.ImpliedKey = impliedKey
		}
	}
	if !apl.migrationContext.IsMoveTablesMode() {
		// read target table columns from applier
		if err := apl.readTableColumns(); err != nil {
			return err
		}
	}
	if apl.moveTablesConnectionConfig != nil {
		moveTablesURI := apl.moveTablesConnectionConfig.GetDBUri(apl.migrationContext.GetTargetDatabaseName()) + "&multiStatements=true"
		if apl.moveTablesTargetDB, _, err = mysql.GetDB(apl.migrationContext.Uuid, moveTablesURI); err != nil {
			return err
		}
		if _, err := base.ValidateConnection(apl.moveTablesTargetDB, apl.moveTablesConnectionConfig, apl.migrationContext, apl.name); err != nil {
			return err
		}
		// Fail fast if the move-tables target is not a writable primary. All target
		// work (table create, row-copy INSERT, checkpoint writes, checkpoint DROP)
		// requires a writable host; catching read_only here turns a confusing
		// mid-run write failure into a clear startup error.
		if err := assertConnectionWritable(apl.moveTablesTargetDB, apl.moveTablesConnectionConfig.Key, "target"); err != nil {
			return err
		}
	}
	apl.migrationContext.Log.Infof("Applier initiated on %+v, version %+v", apl.connectionConfig.ImpliedKey, apl.migrationContext.ApplierMySQLVersion)
	return nil
}

// buildMigrationLockName returns a deterministic MySQL user-level lock name
// for the given database and table, hashed if longer than MySQL's 64-char limit.
func buildMigrationLockName(db, table string) string {
	name := fmt.Sprintf("gh-ost::%s.%s", db, table)
	if len(name) <= 64 {
		return name
	}
	sum := sha1.Sum([]byte(name))
	return "gh-ost::" + hex.EncodeToString(sum[:])
}

// AcquireMigrationLock holds a lock on a dedicated session until teardown.
func (apl *Applier) AcquireMigrationLock(ctx context.Context) (err error) {
	lockConfig := apl.connectionConfig
	lockDatabase := apl.migrationContext.GetTargetDatabaseName()
	var lockName, lockSubject string
	if apl.migrationContext.IsMoveTablesMode() {
		lockConfig = apl.migrationContext.MoveTables.SourcePrimaryConnectionConfig
		lockDatabase = apl.migrationContext.DatabaseName
		lockName = moveTablesSourceLockName
		lockSubject = "move-tables source"
	} else {
		lockName = buildMigrationLockName(lockDatabase, apl.originalTableName())
		lockSubject = fmt.Sprintf("`%s`.`%s`", apl.migrationContext.DatabaseName, apl.originalTableName())
	}
	if lockConfig == nil {
		return fmt.Errorf("%s connection is not configured", lockSubject)
	}

	// Use a dedicated *sql.DB so the pinned connection does not consume a
	// slot in apl.db's small pool (mysql.MaxDBPoolConnections).
	lockURI := lockConfig.GetDBUri(lockDatabase)
	lockDB, err := mysql.OpenDB(lockURI)
	if err != nil {
		return fmt.Errorf("failed to open migration lock DB: %w", err)
	}
	lockDB.SetMaxOpenConns(1)
	lockDB.SetMaxIdleConns(1)

	conn, err := lockDB.Conn(ctx)
	if err != nil {
		return fmt.Errorf("failed to obtain pinned connection for migration lock: %w", errors.Join(err, lockDB.Close()))
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, conn.Close(), lockDB.Close())
		}
	}()
	// Keep a low global wait_timeout from closing this session between keepalive pings.
	if _, err := conn.ExecContext(ctx, "set session wait_timeout = 120"); err != nil {
		return fmt.Errorf("set %s lock wait timeout: %w", lockSubject, err)
	}

	var lockResult gosql.NullInt64
	if err := conn.QueryRowContext(ctx, `select /* gh-ost */ get_lock(?, 0)`, lockName).Scan(&lockResult); err != nil {
		return fmt.Errorf("failed to execute GET_LOCK for migration lock %s: %w", lockName, err)
	}

	if !lockResult.Valid {
		return fmt.Errorf("GET_LOCK returned NULL while acquiring migration lock %s", lockName)
	}

	if lockResult.Int64 != 1 {
		var holderID gosql.NullInt64
		if err := conn.QueryRowContext(ctx, `select /* gh-ost */ is_used_lock(?)`, lockName).Scan(&holderID); err != nil {
			return fmt.Errorf("migration lock %s is held; unable to identify holder: %w", lockName, err)
		}
		if holderID.Valid {
			return fmt.Errorf("another gh-ost process is already migrating %s: migration lock %s held by connection id %d",
				lockSubject, lockName, holderID.Int64)
		}
		return fmt.Errorf("another gh-ost process is already migrating %s: migration lock %s is held",
			lockSubject, lockName)
	}

	apl.migrationLockConn = conn
	apl.migrationLockDB = lockDB
	apl.migrationLockName = lockName
	apl.migrationLockStop = make(chan struct{})
	apl.migrationLockDone = make(chan struct{})
	go apl.keepMigrationLockAlive(ctx)
	apl.migrationContext.Log.Infof("Acquired migration lock %s", lockName)
	return nil
}

// keepMigrationLockAlive pings the pinned migration-lock connection. If the
// ping fails the lock is considered lost and the migration is aborted via
// PanicAbort.
func (apl *Applier) keepMigrationLockAlive(ctx context.Context) {
	defer close(apl.migrationLockDone)
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-apl.migrationLockStop:
			return
		case <-ticker.C:
		}
		if err := apl.pingMigrationLockConn(ctx); err != nil {
			// Shutdown may have started mid-ping; don't abort if so.
			select {
			case <-apl.migrationLockStop:
				return
			default:
			}
			if ctx.Err() != nil {
				return
			}
			select {
			case apl.migrationContext.PanicAbort <- fmt.Errorf("migration lock %s connection lost: %w", apl.migrationLockName, err):
			case <-ctx.Done():
			case <-apl.migrationLockStop:
			}
			return
		}
	}
}

// pingMigrationLockConn pings the pinned connection with a bounded timeout
// and propagates migrationLockStop as an early cancel so a teardown can
// interrupt a stuck ping.
func (apl *Applier) pingMigrationLockConn(parent context.Context) error {
	pingCtx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-apl.migrationLockStop:
			cancel()
		case <-done:
		}
	}()
	return apl.migrationLockConn.PingContext(pingCtx)
}

// releaseMigrationLock stops the keepalive goroutine, releases the user-level
// lock and closes the dedicated lock DB. Safe to call when no lock is held.
func (apl *Applier) releaseMigrationLock() {
	if apl.migrationLockConn == nil {
		return
	}
	// Stop keepalive before touching the pinned connection.
	close(apl.migrationLockStop)
	<-apl.migrationLockDone
	releaseCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := apl.migrationLockConn.ExecContext(releaseCtx, `select /* gh-ost */ release_lock(?)`, apl.migrationLockName); err != nil {
		apl.migrationContext.Log.Warningf("failed to release migration lock %s: %v", apl.migrationLockName, err)
	}
	if err := apl.migrationLockConn.Close(); err != nil {
		apl.migrationContext.Log.Warningf("failed to close migration lock connection: %v", err)
	}
	if err := apl.migrationLockDB.Close(); err != nil {
		apl.migrationContext.Log.Warningf("failed to close migration lock database: %v", err)
	}
	apl.migrationLockConn = nil
	apl.migrationLockDB = nil
}

func (apl *Applier) prepareQueries() (err error) {
	targetDatabaseName := apl.migrationContext.GetTargetDatabaseName()

	if !apl.migrationContext.IsMoveTablesMode() {
		targetTableName := apl.migrationContext.GetGhostTableName()
		if apl.dmlDeleteQueryBuilder, err = sql.NewDMLDeleteQueryBuilder(
			targetDatabaseName,
			targetTableName,
			apl.migrationContext.OriginalTableColumns,
			&apl.migrationContext.UniqueKey.Columns,
		); err != nil {
			return err
		}
		if apl.dmlInsertQueryBuilder, err = sql.NewDMLInsertQueryBuilder(
			targetDatabaseName,
			targetTableName,
			apl.migrationContext.OriginalTableColumns,
			apl.migrationContext.SharedColumns,
			apl.migrationContext.MappedSharedColumns,
		); err != nil {
			return err
		}
		if apl.dmlUpdateQueryBuilder, err = sql.NewDMLUpdateQueryBuilder(
			targetDatabaseName,
			targetTableName,
			apl.migrationContext.OriginalTableColumns,
			apl.migrationContext.SharedColumns,
			apl.migrationContext.MappedSharedColumns,
			&apl.migrationContext.UniqueKey.Columns,
		); err != nil {
			return err
		}
		if apl.migrationContext.Checkpoint {
			if apl.checkpointInsertQueryBuilder, err = sql.NewCheckpointQueryBuilder(
				apl.checkpointDatabaseName(),
				apl.migrationContext.GetCheckpointTableName(),
				&apl.migrationContext.UniqueKey.Columns,
				false,
			); err != nil {
				return err
			}
		}
		return nil
	}

	// Move-tables mode: build one set of query builders per migrated table. DML is
	// routed to the right set at apply time by source table name (see
	// doc/move-tables-design.md). There is no representative/primary table: every
	// table is handled identically through its own builders, and the checkpoint
	// uses a table-agnostic schema written by WriteMoveTableCheckpoints (no
	// checkpointInsertQueryBuilder).
	apl.moveTablesBuilders = make(map[string]*moveTableBuilders, len(apl.migrationContext.MoveTables.TableNames))
	for _, mt := range apl.migrationContext.OrderedMoveTables() {
		if mt.UniqueKey == nil {
			return fmt.Errorf("move-table %s.%s has no unique key; cannot prepare queries", mt.SourceDatabaseName, mt.SourceTableName)
		}
		b := &moveTableBuilders{
			uniqueKey:            mt.UniqueKey,
			originalTableColumns: mt.OriginalTableColumns,
		}
		if b.dmlDeleteQueryBuilder, err = sql.NewDMLDeleteQueryBuilder(
			mt.TargetDatabaseName,
			mt.TargetTableName,
			mt.OriginalTableColumns,
			&mt.UniqueKey.Columns,
		); err != nil {
			return err
		}
		if b.dmlInsertQueryBuilder, err = sql.NewDMLInsertQueryBuilder(
			mt.TargetDatabaseName,
			mt.TargetTableName,
			mt.OriginalTableColumns,
			mt.SharedColumns,
			mt.MappedSharedColumns,
		); err != nil {
			return err
		}
		if b.dmlUpdateQueryBuilder, err = sql.NewDMLUpdateQueryBuilder(
			mt.TargetDatabaseName,
			mt.TargetTableName,
			mt.OriginalTableColumns,
			mt.SharedColumns,
			mt.MappedSharedColumns,
			&mt.UniqueKey.Columns,
		); err != nil {
			return err
		}
		if b.copySelectFirstQueryBuilder, err = sql.NewMoveTableCopySelectQueryBuilder(
			mt.SourceDatabaseName,
			mt.SourceTableName,
			mt.SharedColumns,
			mt.UniqueKey.Name,
			&mt.UniqueKey.Columns,
			true, // <-- include start range values for first select query
		); err != nil {
			return err
		}
		if b.copySelectNextQueryBuilder, err = sql.NewMoveTableCopySelectQueryBuilder(
			mt.SourceDatabaseName,
			mt.SourceTableName,
			mt.SharedColumns,
			mt.UniqueKey.Name,
			&mt.UniqueKey.Columns,
			false,
		); err != nil {
			return err
		}
		if b.copyInsertQueryBuilder, err = sql.NewMoveTableCopyInsertQueryBuilder(
			mt.TargetDatabaseName,
			mt.TargetTableName,
			mt.SharedColumns,
		); err != nil {
			return err
		}
		apl.moveTablesBuilders[mt.SourceTableName] = b
	}
	return nil
}

// validateAndReadGlobalVariables potentially reads server global variables, such as the time_zone and wait_timeout.
func (apl *Applier) validateAndReadGlobalVariables() error {
	query := `select /* gh-ost */ @@global.time_zone, @@global.wait_timeout`
	if err := apl.db.QueryRow(query).Scan(
		&apl.migrationContext.ApplierTimeZone,
		&apl.migrationContext.ApplierWaitTimeout,
	); err != nil {
		return err
	}

	apl.migrationContext.Log.Infof("will use time_zone='%s' on applier", apl.migrationContext.ApplierTimeZone)
	return nil
}

// generateSqlModeQuery return a `sql_mode = ...` query, to be wrapped with a `set session` or `set global`,
// based on gh-ost configuration:
// - User may skip strict mode
// - User may allow zero dats or zero in dates
func (apl *Applier) generateSqlModeQuery() string {
	sqlModeAddendum := []string{`NO_AUTO_VALUE_ON_ZERO`}
	if !apl.migrationContext.SkipStrictMode {
		sqlModeAddendum = append(sqlModeAddendum, `STRICT_ALL_TABLES`)
	}
	sqlModeQuery := fmt.Sprintf("CONCAT(@@session.sql_mode, ',%s')", strings.Join(sqlModeAddendum, ","))
	if apl.migrationContext.AllowZeroInDate {
		sqlModeQuery = fmt.Sprintf("REPLACE(REPLACE(%s, 'NO_ZERO_IN_DATE', ''), 'NO_ZERO_DATE', '')", sqlModeQuery)
	}

	return fmt.Sprintf("sql_mode = %s", sqlModeQuery)
}

// generateInstantDDLQuery returns the SQL for this ALTER operation
// with an INSTANT assertion (requires MySQL 8.0+)
func (apl *Applier) generateInstantDDLQuery() string {
	return fmt.Sprintf(`ALTER /* gh-ost */ TABLE %s.%s %s, ALGORITHM=INSTANT`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.originalTableName()),
		apl.migrationContext.AlterStatementOptions,
	)
}

// readTableColumns reads table columns on applier
func (apl *Applier) readTableColumns() (err error) {
	apl.migrationContext.Log.Infof("Examining table structure on applier")
	apl.migrationContext.OriginalTableColumnsOnApplier, _, err = mysql.GetTableColumns(apl.db, apl.migrationContext.DatabaseName, apl.originalTableName())
	if err != nil {
		return err
	}
	return nil
}

// showTableStatus returns the output of `show table status like '...'` command
func (apl *Applier) showTableStatus(tableName string) (rowMap sqlutils.RowMap) {
	query := fmt.Sprintf(`show /* gh-ost */ table status from %s like '%s'`, sql.EscapeName(apl.migrationContext.DatabaseName), tableName)
	sqlutils.QueryRowsMap(apl.db, query, func(m sqlutils.RowMap) error {
		rowMap = m
		return nil
	})
	return rowMap
}

// tableExists checks if a given table exists in database
func (apl *Applier) tableExists(tableName string) (tableFound bool) {
	m := apl.showTableStatus(tableName)
	return (m != nil)
}

// originalTableName returns the single migrated table. It is a representative
// accessor that has no meaning in move-tables mode (every table is handled
// through its own MoveTable container), so calling it there is a programmer
// error and panics to fail fast rather than silently operate on the wrong table.
func (apl *Applier) originalTableName() string {
	if apl.migrationContext.IsMoveTablesMode() {
		panic("applier.originalTableName() must not be called in move-tables mode; use the per-table MoveTable container instead")
	}
	return apl.migrationContext.OriginalTableName
}

// ValidateOrDropExistingTables verifies ghost and changelog tables do not exist,
// or attempts to drop them if instructed to.
func (apl *Applier) ValidateOrDropExistingTables() error {
	if apl.migrationContext.InitiallyDropGhostTable {
		if err := apl.DropGhostTable(); err != nil {
			return err
		}
	}
	if apl.tableExists(apl.migrationContext.GetGhostTableName()) {
		return fmt.Errorf("table %s already exists. Panicking. Use --initially-drop-ghost-table to force dropping it, though I really prefer that you drop it or rename it away", sql.EscapeName(apl.migrationContext.GetGhostTableName()))
	}
	if apl.migrationContext.InitiallyDropOldTable {
		if err := apl.DropOldTable(); err != nil {
			return err
		}
	}
	if len(apl.migrationContext.GetOldTableName()) > mysql.MaxTableNameLength {
		apl.migrationContext.Log.Fatalf("--timestamp-old-table defined, but resulting table name (%s) is too long (only %d characters allowed)", apl.migrationContext.GetOldTableName(), mysql.MaxTableNameLength)
	}

	if apl.tableExists(apl.migrationContext.GetOldTableName()) {
		return fmt.Errorf("table %s already exists. Panicking. Use --initially-drop-old-table to force dropping it, though I really prefer that you drop it or rename it away", sql.EscapeName(apl.migrationContext.GetOldTableName()))
	}

	return nil
}

// AttemptInstantDDL attempts to use instant DDL (from MySQL 8.0, and earlier in Aurora and some others).
// If successful, the operation is only a meta-data change so a lot of time is saved!
// The risk of attempting to instant DDL when not supported is that a metadata lock may be acquired.
// This is minor, since gh-ost will eventually require a metadata lock anyway, but at the cut-over stage.
// Instant operations include:
// - Adding a column
// - Dropping a column
// - Dropping an index
// - Extending a VARCHAR column
// - Adding a virtual generated column
// It is not reliable to parse the `alter` statement to determine if it is instant or not.
// This is because the table might be in an older row format, or have some other incompatibility
// that is difficult to identify.
func (apl *Applier) AttemptInstantDDL() error {
	query := apl.generateInstantDDLQuery()
	apl.migrationContext.Log.Infof("INSTANT DDL query is: %s", query)

	// Reuse cut-over-lock-timeout from regular migration process to reduce risk
	// in situations where there may be long-running transactions.
	tableLockTimeoutSeconds := apl.migrationContext.CutOverLockTimeoutSeconds * 2
	apl.migrationContext.Log.Infof("Setting LOCK timeout as %d seconds", tableLockTimeoutSeconds)
	lockTimeoutQuery := fmt.Sprintf(`set /* gh-ost */ session lock_wait_timeout:=%d`, tableLockTimeoutSeconds)
	if _, err := apl.db.Exec(lockTimeoutQuery); err != nil {
		return err
	}
	// We don't need a trx, because for instant DDL the SQL mode doesn't matter.
	return retryOnLockWaitTimeout(func() error {
		_, err := apl.db.Exec(query)
		return err
	}, apl.migrationContext.MaxRetries(), apl.migrationContext.Log)
}

// retryOnLockWaitTimeout retries the given operation on MySQL lock wait timeout
// (errno 1205). Non-timeout errors return immediately. This is used for instant
// DDL attempts where the operation may be blocked by a long-running transaction.
func retryOnLockWaitTimeout(operation func() error, maxRetries int64, logger base.Logger) error {
	var err error
	for i := int64(0); i < maxRetries; i++ {
		if i != 0 {
			logger.Infof("Retrying after lock wait timeout (attempt %d/%d)", i+1, maxRetries)
			RetrySleepFn(time.Duration(i) * 5 * time.Second)
		}
		err = operation()
		if err == nil {
			return nil
		}
		var mysqlErr *drivermysql.MySQLError
		if !errors.As(err, &mysqlErr) || mysqlErr.Number != 1205 {
			return err
		}
	}
	return err
}

// createTargetTable creates the table on the applier host to which the applier will
// apply changes.
func (apl *Applier) createTargetTable(targetTableName string) error {
	targetDatabase := apl.migrationContext.GetTargetDatabaseName()
	query := fmt.Sprintf(`create /* gh-ost */ table %s.%s like %s.%s`,
		sql.EscapeName(targetDatabase),
		sql.EscapeName(targetTableName),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.originalTableName()),
	)
	apl.migrationContext.Log.Infof("Creating target table %s.%s",
		sql.EscapeName(targetDatabase),
		sql.EscapeName(targetTableName),
	)

	err := func() error {
		tx, err := apl.db.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()

		sessionQuery := fmt.Sprintf(`SET SESSION time_zone = '%s'`, apl.migrationContext.ApplierTimeZone)
		sessionQuery = fmt.Sprintf("%s, %s", sessionQuery, apl.generateSqlModeQuery())

		if _, err := tx.Exec(sessionQuery); err != nil {
			return err
		}
		if _, err := tx.Exec(query); err != nil {
			return err
		}
		apl.migrationContext.Log.Infof("Target table created")
		if err := tx.Commit(); err != nil {
			// Neither SET SESSION nor ALTER are really transactional, so strictly speaking
			// there's no need to commit; but let's do this the legit way anyway.
			return err
		}
		return nil
	}()

	return err
}

// analyzeTableResultRow is the subset of an `ANALYZE TABLE` result-set row that gh-ost inspects
// to decide whether the analyze succeeded.
type analyzeTableResultRow struct {
	msgType string
	msgText string
}

// classifyAnalyzeTableResult decides whether an `ANALYZE TABLE` succeeded from its result rows.
// ANALYZE TABLE reports table-level failures (missing table, storage-engine errors) as
// Msg_type "Error" rows while still succeeding at the protocol level, so the statement error
// alone cannot be trusted — the rows must be inspected. Cut-over is refused unless the result
// carries a status-OK row and no error row (fail-closed: an empty or status-less result also
// refuses). tableName is used only to build the error message.
func classifyAnalyzeTableResult(tableName string, rows []analyzeTableResultRow) error {
	sawStatusOk := false
	var resultErrors []string
	for _, row := range rows {
		msgType := strings.ToLower(row.msgType)
		if msgType == "error" {
			resultErrors = append(resultErrors, row.msgText)
		}
		if msgType == "status" && strings.EqualFold(row.msgText, "OK") {
			sawStatusOk = true
		}
	}
	if len(resultErrors) > 0 || !sawStatusOk {
		return fmt.Errorf("ANALYZE TABLE on ghost %s did not report status OK; refusing cut-over: %s", sql.EscapeName(tableName), strings.Join(resultErrors, "; "))
	}
	return nil
}

// AnalyzeGhostTable runs an explicit ANALYZE TABLE on the ghost table, forcing a
// synchronous InnoDB persistent-statistics recompute before cut-over. Without it the
// freshly swapped table can serve traffic with a near-zero row estimate, which the
// optimizer costs as a free full scan — the failure mode motivating upstream #1419.
// No row-count assertion follows the ANALYZE: on a freshly built, compact ghost a
// successful ANALYZE yields correct statistics by construction, and a row count
// cannot prove plan safety — plan checks belong to the orchestrating layer, which
// knows the table's context. The caller must treat a returned error as fatal,
// not retriable.
func (apl *Applier) AnalyzeGhostTable() error {
	query := fmt.Sprintf(`analyze /* gh-ost */ table %s.%s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
	)
	apl.migrationContext.Log.Infof("Running ANALYZE TABLE on ghost table %s.%s before cut-over",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
	)
	analyzeStartTime := time.Now()
	var rows []analyzeTableResultRow
	err := sqlutils.QueryRowsMap(apl.db, query, func(rowMap sqlutils.RowMap) error {
		rows = append(rows, analyzeTableResultRow{
			msgType: rowMap.GetString("Msg_type"),
			msgText: rowMap.GetString("Msg_text"),
		})
		return nil
	})
	if err != nil {
		return fmt.Errorf("ANALYZE TABLE on ghost %s failed; refusing cut-over: %w", sql.EscapeName(apl.migrationContext.GetGhostTableName()), err)
	}
	if err := classifyAnalyzeTableResult(apl.migrationContext.GetGhostTableName(), rows); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("ANALYZE TABLE on ghost table %s.%s completed in %dms",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
		time.Since(analyzeStartTime).Milliseconds(),
	)
	return nil
}

// createTargetTableFromStatement creates the table on the applier host to which the applier will
// apply changes. In move-tables mode this executes on moveTablesTargetDB (the target cluster);
// in standard mode it executes on apl.db (the source/applier host).
func (apl *Applier) createTargetTableFromStatement(targetTableName, createStatement string) error {
	targetDatabase := apl.migrationContext.GetTargetDatabaseName()
	apl.migrationContext.Log.Infof("Creating target table %s.%s",
		sql.EscapeName(targetDatabase),
		sql.EscapeName(targetTableName),
	)

	db := apl.db
	if apl.migrationContext.IsMoveTablesMode() {
		db = apl.moveTablesTargetDB
	}

	err := func() error {
		tx, err := db.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()

		sessionQuery := fmt.Sprintf(`SET SESSION time_zone = '%s'`, apl.migrationContext.ApplierTimeZone)
		sessionQuery = fmt.Sprintf("%s, %s", sessionQuery, apl.generateSqlModeQuery())

		if _, err := tx.Exec(sessionQuery); err != nil {
			return err
		}
		if _, err := tx.Exec(createStatement); err != nil {
			return err
		}
		apl.migrationContext.Log.Infof("Target table created")
		if err := tx.Commit(); err != nil {
			// Neither SET SESSION nor ALTER are really transactional, so strictly speaking
			// there's no need to commit; but let's do this the legit way anyway.
			return err
		}
		return nil
	}()

	return err
}

// CreateGhostTable creates the ghost table on the applier host
func (apl *Applier) CreateGhostTable() error {
	if apl.migrationContext.IsMoveTablesMode() {
		return errors.New("CreateGhostTable is not available in MoveTables mode")
	}
	return apl.createTargetTable(apl.migrationContext.GetGhostTableName())
}

// targetTableExists reports whether the named table already exists on the
// move-tables target database.
func (apl *Applier) targetTableExists(targetTableName string) (bool, error) {
	var count int
	if err := apl.moveTablesTargetDB.QueryRow(
		"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? AND table_name=?",
		apl.migrationContext.GetTargetDatabaseName(), targetTableName,
	).Scan(&count); err != nil {
		return false, fmt.Errorf("failed to check for existing target table %s: %w", sql.EscapeName(targetTableName), err)
	}
	return count > 0, nil
}

// CreateTargetTableForName creates the named target table on the target host
// from the given CREATE statement. In multi-table move-tables mode it is called
// once per migrated table.
func (apl *Applier) CreateTargetTableForName(targetTableName, createStatement string) error {
	if !apl.migrationContext.IsMoveTablesMode() {
		return errors.New("CreateTargetTableForName is only available in MoveTables mode")
	}
	targetDatabase := apl.migrationContext.GetTargetDatabaseName()

	// Explicit pre-check: abort before any data is copied if the target table
	// already exists. The CREATE TABLE would also fail (MySQL ERROR 1050), but
	// this gives operators a clear gh-ost error message explaining what to do.
	exists, err := apl.targetTableExists(targetTableName)
	if err != nil {
		return err
	}
	if exists {
		return fmt.Errorf("target table %s.%s already exists on the target cluster. Aborting to prevent writing into a table with unrelated data. Drop the table manually if this is intentional",
			sql.EscapeName(targetDatabase), sql.EscapeName(targetTableName))
	}

	return apl.createTargetTableFromStatement(targetTableName, createStatement)
}

// ValidateMoveTablesTargetsAbsent verifies that none of the migrated tables
// already exist on the target cluster, before any of them are created. This
// makes a collision abort cleanly up front rather than after partially creating
// the earlier tables in the set.
func (apl *Applier) ValidateMoveTablesTargetsAbsent() error {
	if !apl.migrationContext.IsMoveTablesMode() {
		return errors.New("ValidateMoveTablesTargetsAbsent is only available in MoveTables mode")
	}
	targetDatabase := apl.migrationContext.GetTargetDatabaseName()
	var existing []string
	for _, mt := range apl.migrationContext.OrderedMoveTables() {
		exists, err := apl.targetTableExists(mt.TargetTableName)
		if err != nil {
			return err
		}
		if exists {
			existing = append(existing, fmt.Sprintf("%s.%s", sql.EscapeName(targetDatabase), sql.EscapeName(mt.TargetTableName)))
		}
	}
	if len(existing) > 0 {
		return fmt.Errorf("the following target table(s) already exist on the target cluster: %s. Aborting before creating any tables to avoid leaving partial state; drop them manually if this is intentional",
			strings.Join(existing, ", "))
	}
	return nil
}

// AlterGhost applies `alter` statement on ghost table
func (apl *Applier) AlterGhost() error {
	query := fmt.Sprintf(`alter /* gh-ost */ table %s.%s %s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
		apl.migrationContext.AlterStatementOptions,
	)
	apl.migrationContext.Log.Infof("Altering ghost table %s.%s",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
	)
	apl.migrationContext.Log.Debugf("ALTER statement: %s", query)

	err := func() error {
		tx, err := apl.db.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()

		sessionQuery := fmt.Sprintf(`SET SESSION time_zone = '%s'`, apl.migrationContext.ApplierTimeZone)
		sessionQuery = fmt.Sprintf("%s, %s", sessionQuery, apl.generateSqlModeQuery())

		if _, err := tx.Exec(sessionQuery); err != nil {
			return err
		}
		if _, err := tx.Exec(query); err != nil {
			return err
		}
		apl.migrationContext.Log.Infof("Ghost table altered")
		if err := tx.Commit(); err != nil {
			// Neither SET SESSION nor ALTER are really transactional, so strictly speaking
			// there's no need to commit; but let's do this the legit way anyway.
			return err
		}
		return nil
	}()

	return err
}

// AlterGhost applies `alter` statement on ghost table
func (apl *Applier) AlterGhostAutoIncrement() error {
	query := fmt.Sprintf(`alter /* gh-ost */ table %s.%s AUTO_INCREMENT=%d`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
		apl.migrationContext.OriginalTableAutoIncrement,
	)
	apl.migrationContext.Log.Infof("Altering ghost table AUTO_INCREMENT value %s.%s",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
	)
	apl.migrationContext.Log.Debugf("AUTO_INCREMENT ALTER statement: %s", query)
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Ghost table AUTO_INCREMENT altered")
	return nil
}

// CreateChangelogTable creates the changelog table on the applier host
func (apl *Applier) CreateChangelogTable() error {
	if err := apl.DropChangelogTable(); err != nil {
		return err
	}
	query := fmt.Sprintf(`create /* gh-ost */ table %s.%s (
			id bigint unsigned auto_increment,
			last_update timestamp not null DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			hint varchar(64) charset ascii not null,
			value varchar(4096) charset ascii not null,
			primary key(id),
			unique key hint_uidx(hint)
		) auto_increment=256 comment='%s'`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetChangelogTableName()),
		GhostChangelogTableComment,
	)
	apl.migrationContext.Log.Infof("Creating changelog table %s.%s",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetChangelogTableName()),
	)
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Changelog table created")
	return nil
}

// Create the checkpoint table to store the chunk copy and applier state.
// There are two sets of columns with the same types as the shared unique key,
// one for IterationMinValues and one for IterationMaxValues.
func (apl *Applier) CreateCheckpointTable() error {
	if apl.migrationContext.IsMoveTablesMode() {
		return apl.createMoveTablesCheckpointTable()
	}
	if err := apl.DropCheckpointTable(); err != nil {
		return err
	}
	colDefs := []string{
		"`gh_ost_chk_id` bigint auto_increment primary key",
		"`gh_ost_chk_timestamp` bigint",
		"`gh_ost_chk_coords` text charset ascii",
		"`gh_ost_chk_iteration` bigint",
		"`gh_ost_rows_copied` bigint",
		"`gh_ost_dml_applied` bigint",
		"`gh_ost_is_cutover` tinyint(1) DEFAULT '0'",
	}
	for _, col := range apl.migrationContext.UniqueKey.Columns.Columns() {
		if col.MySQLType == "" {
			return fmt.Errorf("column %s has no type information. applyColumnTypes must be called", sql.EscapeName(col.Name))
		}
		minColName := sql.TruncateColumnName(col.Name, sql.MaxColumnNameLength-4) + "_min"
		colDef := fmt.Sprintf("%s %s", sql.EscapeName(minColName), col.MySQLType)
		colDefs = append(colDefs, colDef)
	}

	for _, col := range apl.migrationContext.UniqueKey.Columns.Columns() {
		maxColName := sql.TruncateColumnName(col.Name, sql.MaxColumnNameLength-4) + "_max"
		colDef := fmt.Sprintf("%s %s", sql.EscapeName(maxColName), col.MySQLType)
		colDefs = append(colDefs, colDef)
	}

	query := fmt.Sprintf("create /* gh-ost */ table %s.%s (\n %s\n)",
		sql.EscapeName(apl.checkpointDatabaseName()),
		sql.EscapeName(apl.migrationContext.GetCheckpointTableName()),
		strings.Join(colDefs, ",\n "),
	)
	apl.migrationContext.Log.Infof("Created checkpoint table")
	if _, err := sqlutils.ExecNoPrepare(apl.checkpointDB(), query); err != nil {
		return err
	}
	return nil
}

// createMoveTablesCheckpointTable creates the move-tables checkpoint table. It
// holds one row per migrated table, with the per-table iteration range stored
// in a table-agnostic, serialized text form (gh_ost_chk_range_min/max) so a
// single checkpoint table can serve tables with heterogeneous unique keys. The
// run-wide state (coords, totals, cutover markers, drain GTID) is replicated on
// every row, so the latest row carries the freshest run-wide state.
func (apl *Applier) createMoveTablesCheckpointTable() error {
	colDefs := []string{
		"`gh_ost_chk_id` bigint auto_increment primary key",
		"`gh_ost_chk_timestamp` bigint",
		"`gh_ost_chk_table_name` varchar(320) charset utf8mb4 collate utf8mb4_bin",
		"`gh_ost_chk_coords` text charset ascii",
		"`gh_ost_chk_iteration` bigint",
		"`gh_ost_rows_copied` bigint",
		"`gh_ost_dml_applied` bigint",
		"`gh_ost_is_cutover` tinyint(1) DEFAULT '0'",
		"`gh_ost_move_tables_cutover_started` tinyint(1) DEFAULT '0'",
		"`gh_ost_move_tables_drain_gtid` text charset ascii",
		"`gh_ost_chk_range_min` text charset ascii",
		"`gh_ost_chk_range_max` text charset ascii",
	}
	query := fmt.Sprintf("create /* gh-ost */ table %s.%s (\n %s\n)",
		sql.EscapeName(apl.checkpointDatabaseName()),
		sql.EscapeName(apl.migrationContext.GetCheckpointTableName()),
		strings.Join(colDefs, ",\n "),
	)
	if _, err := sqlutils.ExecNoPrepare(apl.checkpointDB(), query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Created move-tables checkpoint table")
	return nil
}

// dropTable drops a given table on the applied host
func (apl *Applier) dropTable(tableName string) error {
	query := fmt.Sprintf(`drop /* gh-ost */ table if exists %s.%s`,
		sql.EscapeName(apl.checkpointDatabaseName()),
		sql.EscapeName(tableName),
	)
	apl.migrationContext.Log.Infof("Dropping table %s.%s",
		sql.EscapeName(apl.checkpointDatabaseName()),
		sql.EscapeName(tableName),
	)
	if _, err := sqlutils.ExecNoPrepare(apl.checkpointDB(), query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Table dropped")
	return nil
}

// StateMetadataLockInstrument checks if metadata_locks is enabled in performance_schema.
// If not it attempts to enable metadata_locks if this is allowed.
func (apl *Applier) StateMetadataLockInstrument() error {
	query := `select /*+ MAX_EXECUTION_TIME(300) */ ENABLED, TIMED from performance_schema.setup_instruments WHERE NAME = 'wait/lock/metadata/sql/mdl'`
	var enabled, timed string
	if err := apl.db.QueryRow(query).Scan(&enabled, &timed); err != nil {
		if errors.Is(err, gosql.ErrNoRows) {
			// performance_schema may be disabled.
			return nil
		}
		return apl.migrationContext.Log.Errorf("query performance_schema.setup_instruments with name wait/lock/metadata/sql/mdl error: %s", err)
	}
	if strings.EqualFold(enabled, "YES") && strings.EqualFold(timed, "YES") {
		apl.migrationContext.IsOpenMetadataLockInstruments = true
		return nil
	}
	if !apl.migrationContext.AllowSetupMetadataLockInstruments {
		return nil
	}
	apl.migrationContext.Log.Infof("instrument wait/lock/metadata/sql/mdl state: enabled %s, timed %s", enabled, timed)
	if _, err := apl.db.Exec(`UPDATE performance_schema.setup_instruments SET ENABLED = 'YES', TIMED = 'YES' WHERE NAME = 'wait/lock/metadata/sql/mdl'`); err != nil {
		return apl.migrationContext.Log.Errorf("enable instrument wait/lock/metadata/sql/mdl error: %s", err)
	}
	apl.migrationContext.IsOpenMetadataLockInstruments = true
	apl.migrationContext.Log.Infof("instrument wait/lock/metadata/sql/mdl enabled")
	return nil
}

// dropTriggers drop the triggers on the applied host
func (apl *Applier) DropTriggersFromGhost() error {
	if len(apl.migrationContext.Triggers) > 0 {
		for _, trigger := range apl.migrationContext.Triggers {
			triggerName := apl.migrationContext.GetGhostTriggerName(trigger.Name)
			query := fmt.Sprintf("drop trigger if exists %s", sql.EscapeName(triggerName))
			_, err := sqlutils.ExecNoPrepare(apl.db, query)
			if err != nil {
				return err
			}
			apl.migrationContext.Log.Infof("Trigger '%s' dropped", triggerName)
		}
	}
	return nil
}

// createTriggers creates the triggers on the applied host
func (apl *Applier) createTriggers(tableName string) error {
	if len(apl.migrationContext.Triggers) > 0 {
		for _, trigger := range apl.migrationContext.Triggers {
			triggerName := apl.migrationContext.GetGhostTriggerName(trigger.Name)
			query := fmt.Sprintf(`create /* gh-ost */ trigger %s %s %s on %s.%s for each row
		%s`,
				sql.EscapeName(triggerName),
				trigger.Timing,
				trigger.Event,
				sql.EscapeName(apl.migrationContext.DatabaseName),
				sql.EscapeName(tableName),
				trigger.Statement,
			)
			apl.migrationContext.Log.Infof("Creating trigger %s on %s.%s",
				sql.EscapeName(triggerName),
				sql.EscapeName(apl.migrationContext.DatabaseName),
				sql.EscapeName(tableName),
			)
			if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
				return err
			}
		}
		apl.migrationContext.Log.Infof("Triggers created on %s", tableName)
	}
	return nil
}

// CreateTriggers creates the original triggers on applier host
func (apl *Applier) CreateTriggersOnGhost() error {
	if err := apl.createTriggers(apl.migrationContext.GetGhostTableName()); err != nil {
		return fmt.Errorf("error creating triggers on ghost table: %w", err)
	}
	return nil
}

// DropChangelogTable drops the changelog table on the applier host
func (apl *Applier) DropChangelogTable() error {
	return apl.dropTable(apl.migrationContext.GetChangelogTableName())
}

// DropCheckpointTable drops the checkpoint table on applier host
func (apl *Applier) DropCheckpointTable() error {
	return apl.dropTable(apl.migrationContext.GetCheckpointTableName())
}

// DropOldTable drops the _Old table on the applier host
func (apl *Applier) DropOldTable() error {
	return apl.dropTable(apl.migrationContext.GetOldTableName())
}

// DropGhostTable drops the ghost table on the applier host
func (apl *Applier) DropGhostTable() error {
	if err := apl.dropTable(apl.migrationContext.GetGhostTableName()); err != nil {
		return fmt.Errorf("error dropping ghost table: %w", err)
	}
	return nil
}

// WriteChangelog writes a value to the changelog table.
// It returns the hint (or an empty string in move-tables mode), for convenience
func (apl *Applier) WriteChangelog(hint, value string) (string, error) {
	// In move-tables mode, there is no changelog table. All changelog
	// writes are no-ops. This is a single chokepoint rather than per-caller
	// guards to prevent drift when new callers are added.
	if apl.migrationContext.IsMoveTablesMode() {
		return "", nil
	}

	explicitId := 0
	switch hint {
	case "heartbeat":
		explicitId = 1
	case "state":
		explicitId = 2
	case "throttle":
		explicitId = 3
	}
	query := fmt.Sprintf(`
		insert /* gh-ost */
		into
			%s.%s
			(id, hint, value)
		values
			(NULLIF(?, 0), ?, ?)
		on duplicate key update
			last_update=NOW(),
			value=VALUES(value)`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetChangelogTableName()),
	)
	_, err := sqlutils.ExecNoPrepare(apl.db, query, explicitId, hint, value)
	return hint, err
}

func (apl *Applier) WriteAndLogChangelog(hint, value string) (string, error) {
	apl.WriteChangelog(hint, value)
	return apl.WriteChangelog(fmt.Sprintf("%s at %d", hint, time.Now().UnixNano()), value)
}

func (apl *Applier) WriteChangelogState(value string) (string, error) {
	return apl.WriteAndLogChangelog("state", value)
}

// WriteCheckpoint writes a standard-mode checkpoint row to the _ghk table. In
// move-tables mode use WriteMoveTableCheckpoints instead; calling this there is a
// programmer error (the checkpoint schema and query builder are standard-only).
func (apl *Applier) WriteCheckpoint(ctx context.Context, chk *Checkpoint) (int64, error) {
	if apl.migrationContext.IsMoveTablesMode() {
		panic("WriteCheckpoint() must not be called in move-tables mode; use WriteMoveTableCheckpoints")
	}
	var insertId int64
	uniqueKeyArgs := sqlutils.Args(chk.IterationRangeMin.AbstractValues()...)
	uniqueKeyArgs = append(uniqueKeyArgs, chk.IterationRangeMax.AbstractValues()...)
	query, uniqueKeyArgs, err := apl.checkpointInsertQueryBuilder.BuildQuery(uniqueKeyArgs)
	if err != nil {
		return insertId, err
	}
	args := sqlutils.Args(chk.LastTrxCoords.String(), chk.Iteration, chk.RowsCopied, chk.DMLApplied, chk.IsCutover)
	args = append(args, uniqueKeyArgs...)
	res, err := apl.checkpointDB().ExecContext(ctx, query, args...)
	if err != nil {
		return insertId, err
	}
	return res.LastInsertId()
}

// moveTablesCheckpointColumns lists the columns of the move-tables checkpoint
// table, in insert order. Run-wide columns are replicated on every per-table row.
var moveTablesCheckpointColumns = []string{
	"gh_ost_chk_timestamp",
	"gh_ost_chk_table_name",
	"gh_ost_chk_coords",
	"gh_ost_chk_iteration",
	"gh_ost_rows_copied",
	"gh_ost_dml_applied",
	"gh_ost_is_cutover",
	"gh_ost_move_tables_cutover_started",
	"gh_ost_move_tables_drain_gtid",
	"gh_ost_chk_range_min",
	"gh_ost_chk_range_max",
}

// WriteMoveTableCheckpoints writes one checkpoint row per migrated table. All
// rows of a single call share the run-wide state (coords, totals, cutover
// markers, drain GTID); each row carries its own table name, iteration,
// rows-copied, and serialized iteration range. The latest row therefore always
// reflects the freshest run-wide state.
//
// This entry point is used for cutover recovery markers, which must survive
// migration cancellation (the source tables may already have been renamed).
// Bound the write independently; periodic checkpoints instead pass their caller's
// cancellable context to writeMoveTableCheckpoints.
func (apl *Applier) WriteMoveTableCheckpoints(rows []*Checkpoint) error {
	ctx, cancel := context.WithTimeout(context.Background(), moveTablesCutOverCheckpointTimeout)
	defer cancel()
	return apl.writeMoveTableCheckpoints(ctx, rows)
}

func (apl *Applier) writeMoveTableCheckpoints(ctx context.Context, rows []*Checkpoint) error {
	if len(rows) == 0 {
		return nil
	}
	escaped := make([]string, len(moveTablesCheckpointColumns))
	for i, c := range moveTablesCheckpointColumns {
		escaped[i] = sql.EscapeName(c)
	}
	placeholders := "(" + strings.TrimSuffix(strings.Repeat("?, ", len(moveTablesCheckpointColumns)), ", ") + ")"
	// One statement avoids spending the periodic checkpoint deadline on a prefix
	// of the tables on every attempt. With InnoDB it also persists an atomic
	// snapshot rather than mixing rows from different calls.
	query := fmt.Sprintf("insert /* gh-ost */ into %s.%s (%s) values %s",
		sql.EscapeName(apl.checkpointDatabaseName()),
		sql.EscapeName(apl.migrationContext.GetCheckpointTableName()),
		strings.Join(escaped, ", "),
		strings.TrimSuffix(strings.Repeat(placeholders+", ", len(rows)), ", "),
	)
	args := make([]interface{}, 0, len(rows)*len(moveTablesCheckpointColumns))
	now := time.Now().Unix()
	for _, chk := range rows {
		coordStr := ""
		if chk.LastTrxCoords != nil {
			coordStr = chk.LastTrxCoords.String()
		}
		args = append(args,
			now,
			chk.TableName,
			coordStr,
			chk.Iteration,
			chk.RowsCopied,
			chk.DMLApplied,
			chk.IsCutover,
			chk.MoveTablesCutOverStarted,
			apl.checkpointDrainGTIDString(chk),
			serializeRangeValues(chk.IterationRangeMin),
			serializeRangeValues(chk.IterationRangeMax),
		)
	}
	_, err := apl.checkpointDB().ExecContext(ctx, query, args...)
	return err
}

// ReadMoveTableCheckpoints returns the latest checkpoint row per migrated table,
// keyed by table name. The per-table iteration range is deserialized using each
// table's unique-key arity (taken from its container), so the move-table
// containers must be populated before calling this.
func (apl *Applier) ReadMoveTableCheckpoints() (map[string]*Checkpoint, error) {
	dbName := sql.EscapeName(apl.checkpointDatabaseName())
	tableName := sql.EscapeName(apl.migrationContext.GetCheckpointTableName())
	query := fmt.Sprintf(`select /* gh-ost */ c.gh_ost_chk_id, c.gh_ost_chk_timestamp, c.gh_ost_chk_table_name, c.gh_ost_chk_coords, c.gh_ost_chk_iteration, c.gh_ost_rows_copied, c.gh_ost_dml_applied, c.gh_ost_is_cutover, c.gh_ost_move_tables_cutover_started, c.gh_ost_move_tables_drain_gtid, c.gh_ost_chk_range_min, c.gh_ost_chk_range_max from %s.%s c inner join (select gh_ost_chk_table_name, max(gh_ost_chk_id) as max_id from %s.%s group by gh_ost_chk_table_name) latest on c.gh_ost_chk_table_name = latest.gh_ost_chk_table_name and c.gh_ost_chk_id = latest.max_id`,
		dbName, tableName, dbName, tableName)
	rows, err := apl.checkpointDB().Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make(map[string]*Checkpoint)
	for rows.Next() {
		chk := &Checkpoint{}
		var tableNameBytes []byte
		var coordStr, drainGTIDStr, rangeMinStr, rangeMaxStr string
		var timestamp int64
		if err := rows.Scan(&chk.Id, &timestamp, &tableNameBytes, &coordStr, &chk.Iteration, &chk.RowsCopied, &chk.DMLApplied, &chk.IsCutover, &chk.MoveTablesCutOverStarted, &drainGTIDStr, &rangeMinStr, &rangeMaxStr); err != nil {
			return nil, err
		}
		chk.TableName = string(tableNameBytes)
		chk.Timestamp = time.Unix(timestamp, 0)
		if coordStr != "" {
			coords, err := apl.parseCheckpointCoordinates(coordStr)
			if err != nil {
				return nil, err
			}
			chk.LastTrxCoords = coords
		}
		if drainGTIDStr != "" {
			drainGTID, err := mysql.NewGTIDBinlogCoordinates(mysql.FlavorFor(apl.migrationContext.InspectorMySQLVersion), drainGTIDStr)
			if err != nil {
				return nil, err
			}
			chk.MoveTablesCutOverDrainGTID = drainGTID
		}
		arity := 0
		if mt := apl.migrationContext.GetMoveTable(chk.TableName); mt != nil && mt.UniqueKey != nil {
			arity = mt.UniqueKey.Columns.Len()
		}
		chk.IterationRangeMin = deserializeRangeValues(rangeMinStr, arity)
		chk.IterationRangeMax = deserializeRangeValues(rangeMaxStr, arity)
		result[chk.TableName] = chk
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(result) == 0 {
		return nil, ErrNoCheckpointFound
	}
	return result, nil
}

// parseCheckpointCoordinates parses a stored coordinate string into the binlog
// coordinate family configured for this migration.
func (apl *Applier) parseCheckpointCoordinates(coordStr string) (mysql.BinlogCoordinates, error) {
	if apl.migrationContext.UseGTIDs {
		return mysql.NewGTIDBinlogCoordinates(mysql.FlavorFor(apl.migrationContext.ApplierMySQLVersion), coordStr)
	}
	return mysql.ParseFileBinlogCoordinates(coordStr)
}

// ReadLastCheckpoint reads the most recent standard-mode checkpoint row. In
// move-tables mode use ReadMoveTableCheckpoints instead; calling this there is a
// programmer error (the checkpoint schema is standard-only).
func (apl *Applier) ReadLastCheckpoint() (*Checkpoint, error) {
	if apl.migrationContext.IsMoveTablesMode() {
		panic("ReadLastCheckpoint() must not be called in move-tables mode; use ReadMoveTableCheckpoints")
	}
	minColumnNames, maxColumnNames := apl.checkpointRangeColumnNames()
	selectColumns := []string{
		"gh_ost_chk_id",
		"gh_ost_chk_timestamp",
		"gh_ost_chk_coords",
		"gh_ost_chk_iteration",
		"gh_ost_rows_copied",
		"gh_ost_dml_applied",
		"gh_ost_is_cutover",
	}
	selectColumns = append(selectColumns, minColumnNames...)
	selectColumns = append(selectColumns, maxColumnNames...)

	row := apl.checkpointDB().QueryRow(fmt.Sprintf(
		`select /* gh-ost */ %s from %s.%s order by gh_ost_chk_id desc limit 1`,
		strings.Join(selectColumns, ", "),
		sql.EscapeName(apl.checkpointDatabaseName()),
		sql.EscapeName(apl.migrationContext.GetCheckpointTableName()),
	))
	chk := &Checkpoint{
		IterationRangeMin: sql.NewColumnValues(apl.migrationContext.UniqueKey.Columns.Len()),
		IterationRangeMax: sql.NewColumnValues(apl.migrationContext.UniqueKey.Columns.Len()),
	}

	var coordStr string
	var timestamp int64
	ptrs := []interface{}{&chk.Id, &timestamp, &coordStr, &chk.Iteration, &chk.RowsCopied, &chk.DMLApplied, &chk.IsCutover}
	ptrs = append(ptrs, chk.IterationRangeMin.ValuesPointers...)
	ptrs = append(ptrs, chk.IterationRangeMax.ValuesPointers...)
	err := row.Scan(ptrs...)
	if err != nil {
		if errors.Is(err, gosql.ErrNoRows) {
			return nil, ErrNoCheckpointFound
		}
		return nil, err
	}
	chk.Timestamp = time.Unix(timestamp, 0)
	coords, err := apl.parseCheckpointCoordinates(coordStr)
	if err != nil {
		return nil, err
	}
	chk.LastTrxCoords = coords
	return chk, nil
}

func (apl *Applier) ReadMoveTablesCutOverCheckpoint() (*Checkpoint, error) {
	row := apl.checkpointDB().QueryRow(fmt.Sprintf(`select /* gh-ost */ gh_ost_chk_id, gh_ost_chk_timestamp, gh_ost_chk_coords, gh_ost_chk_iteration, gh_ost_rows_copied, gh_ost_dml_applied, gh_ost_is_cutover, gh_ost_move_tables_cutover_started, gh_ost_move_tables_drain_gtid from %s.%s where gh_ost_move_tables_cutover_started = 1 and gh_ost_move_tables_drain_gtid is not null and gh_ost_move_tables_drain_gtid != '' order by gh_ost_chk_id desc limit 1`, sql.EscapeName(apl.checkpointDatabaseName()), sql.EscapeName(apl.migrationContext.GetCheckpointTableName())))
	chk := &Checkpoint{}
	var coordStr, drainGTIDStr string
	var timestamp int64
	err := row.Scan(&chk.Id, &timestamp, &coordStr, &chk.Iteration, &chk.RowsCopied, &chk.DMLApplied, &chk.IsCutover, &chk.MoveTablesCutOverStarted, &drainGTIDStr)
	if err != nil {
		if errors.Is(err, gosql.ErrNoRows) {
			return nil, ErrNoCheckpointFound
		}
		return nil, err
	}
	chk.Timestamp = time.Unix(timestamp, 0)
	sourceGTIDFlavor := ""
	if apl.migrationContext.UseGTIDs && (coordStr != "" || drainGTIDStr != "") {
		sourceVersion := apl.migrationContext.InspectorMySQLVersion
		if sourceVersion == "" {
			var err error
			sourceVersion, err = mysql.GetDBVersion(
				apl.migrationContext.Uuid,
				apl.migrationContext.InspectorConnectionConfig.GetDBUri(apl.migrationContext.DatabaseName),
			)
			if err != nil {
				return nil, err
			}
			apl.migrationContext.InspectorMySQLVersion = sourceVersion
		}
		sourceGTIDFlavor = mysql.FlavorFor(sourceVersion)
	}
	if coordStr != "" {
		if apl.migrationContext.UseGTIDs {
			coords, err := mysql.NewGTIDBinlogCoordinates(sourceGTIDFlavor, coordStr)
			if err != nil {
				return nil, err
			}
			chk.LastTrxCoords = coords
		} else {
			coords, err := mysql.ParseFileBinlogCoordinates(coordStr)
			if err != nil {
				return nil, err
			}
			chk.LastTrxCoords = coords
		}
	}
	if drainGTIDStr != "" {
		drainGTID, err := mysql.NewGTIDBinlogCoordinates(sourceGTIDFlavor, drainGTIDStr)
		if err != nil {
			return nil, err
		}
		chk.MoveTablesCutOverDrainGTID = drainGTID
	}
	return chk, nil
}

// InitiateHeartbeat creates a heartbeat cycle, writing to the changelog table.
// Apl is done asynchronously
func (apl *Applier) InitiateHeartbeat() {
	// In move-tables mode, there is no heartbeat table.
	if apl.migrationContext.IsMoveTablesMode() {
		return
	}

	var numSuccessiveFailures int64
	injectHeartbeat := func() error {
		if atomic.LoadInt64(&apl.migrationContext.HibernateUntil) > 0 {
			return nil
		}
		if _, err := apl.WriteChangelog("heartbeat", time.Now().Format(time.RFC3339Nano)); err != nil {
			numSuccessiveFailures++
			if numSuccessiveFailures > apl.migrationContext.MaxRetries() {
				return apl.migrationContext.Log.Errore(err)
			}
		} else {
			numSuccessiveFailures = 0
		}
		return nil
	}
	injectHeartbeat()

	ticker := time.NewTicker(time.Duration(apl.migrationContext.HeartbeatIntervalMilliseconds) * time.Millisecond)
	defer ticker.Stop()
	for {
		// Check for context cancellation each iteration
		ctx := apl.migrationContext.GetContext()
		select {
		case <-ctx.Done():
			apl.migrationContext.Log.Debugf("Heartbeat injection cancelled")
			return
		case <-ticker.C:
			// Process heartbeat
		}

		if atomic.LoadInt64(&apl.finishedMigrating) > 0 {
			return
		}

		if atomic.LoadInt64(&apl.migrationContext.CleanupImminentFlag) > 0 {
			return
		}

		// Generally speaking, we would issue a goroutine, but I'd actually rather
		// have this block the loop rather than spam the master in the event something
		// goes wrong
		if throttle, _, reasonHint := apl.migrationContext.IsThrottled(); throttle && (reasonHint == base.UserCommandThrottleReasonHint) {
			continue
		}
		if err := injectHeartbeat(); err != nil {
			// Use helper to prevent deadlock if listenOnPanicAbort already exited
			_ = base.SendWithContext(apl.migrationContext.GetContext(), apl.migrationContext.PanicAbort, fmt.Errorf("injectHeartbeat writing failed %d times, last error: %w", numSuccessiveFailures, err))
			return
		}
	}
}

// ExecuteThrottleQuery executes the `--throttle-query` and returns its results.
func (apl *Applier) ExecuteThrottleQuery() (int64, error) {
	throttleQuery := apl.migrationContext.GetThrottleQuery()

	if throttleQuery == "" {
		return 0, nil
	}
	var result int64
	if err := apl.db.QueryRow(throttleQuery).Scan(&result); err != nil {
		return 0, apl.migrationContext.Log.Errore(err)
	}
	return result, nil
}

// readMigrationMinValues returns the minimum values to be iterated on rowcopy
func (apl *Applier) readMigrationMinValues(tx *gosql.Tx, uniqueKey *sql.UniqueKey) error {
	query, err := sql.BuildUniqueKeyMinValuesPreparedQuery(apl.migrationContext.DatabaseName, apl.originalTableName(), uniqueKey)
	if err != nil {
		return err
	}

	rows, err := tx.Query(query)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		apl.migrationContext.MigrationRangeMinValues = sql.NewColumnValues(uniqueKey.Len())
		if err = rows.Scan(apl.migrationContext.MigrationRangeMinValues.ValuesPointers...); err != nil {
			return err
		}
	}
	apl.migrationContext.Log.Infof("Migration min values: [%s]", apl.migrationContext.MigrationRangeMinValues)

	return rows.Err()
}

// readMigrationMaxValues returns the maximum values to be iterated on rowcopy
func (apl *Applier) readMigrationMaxValues(tx *gosql.Tx, uniqueKey *sql.UniqueKey) error {
	apl.migrationContext.Log.Debugf("Reading migration range according to key: %s", uniqueKey.Name)
	query, err := sql.BuildUniqueKeyMaxValuesPreparedQuery(apl.migrationContext.DatabaseName, apl.originalTableName(), uniqueKey)
	if err != nil {
		return err
	}

	rows, err := tx.Query(query)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		apl.migrationContext.MigrationRangeMaxValues = sql.NewColumnValues(uniqueKey.Len())
		if err = rows.Scan(apl.migrationContext.MigrationRangeMaxValues.ValuesPointers...); err != nil {
			return err
		}
	}
	apl.migrationContext.Log.Infof("Migration max values: [%s]", apl.migrationContext.MigrationRangeMaxValues)

	return rows.Err()
}

// ReadMigrationRangeValues reads min/max values that will be used for rowcopy.
// Before read min/max, write a changelog state into the ghc table to avoid lost data in mysql two-phase commit.
/*
Detail description of the lost data in mysql two-phase commit issue by @Fanduzi:
	When using semi-sync and setting rpl_semi_sync_master_wait_point=AFTER_SYNC,
	if an INSERT statement is being committed but blocks due to an unmet ack count,
	the data inserted by the transaction is not visible to ReadMigrationRangeValues,
	so the copy of the existing data in the table does not include the new row inserted by the transaction.
	However, the binlog event for the transaction is already written to the binlog,
	so the addDMLEventsListener only captures the binlog event after the transaction,
	and thus the transaction's binlog event is not captured, resulting in data loss.

	If write a changelog into ghc table before ReadMigrationRangeValues, and the transaction commit blocks
	because the ack is not met, then the changelog will not be able to write, so the ReadMigrationRangeValues
	will not be run. When the changelog writes successfully, the ReadMigrationRangeValues will read the
	newly inserted data, thus Avoiding data loss due to the above problem.
*/
func (apl *Applier) ReadMigrationRangeValues(db *gosql.DB) error {
	if _, err := apl.WriteChangelogState(string(ReadMigrationRangeValues)); err != nil {
		return err
	}

	if db == nil {
		// default to reading from applier database
		db = apl.db
	}

	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := apl.readMigrationMinValues(tx, apl.migrationContext.UniqueKey); err != nil {
		return err
	}
	if err := apl.readMigrationMaxValues(tx, apl.migrationContext.UniqueKey); err != nil {
		return err
	}

	return tx.Commit()
}

// CalculateNextIterationRangeEndValues reads the next-iteration-range-end unique key values,
// which will be used for copying the next chunk of rows. Ir returns "false" if there is
// no further chunk to work through, i.e. we're past the last chunk and are done with
// iterating the range (and thus done with copying row chunks)
func (apl *Applier) CalculateNextIterationRangeEndValues(db *gosql.DB) (hasFurtherRange bool, err error) {
	for i := 0; i < 2; i++ {
		buildFunc := sql.BuildUniqueKeyRangeEndPreparedQueryViaOffset
		if i == 1 {
			buildFunc = sql.BuildUniqueKeyRangeEndPreparedQueryViaTemptable
		}
		query, explodedArgs, err := buildFunc(
			apl.migrationContext.DatabaseName,
			apl.originalTableName(),
			apl.migrationContext.UniqueKey.Name,
			&apl.migrationContext.UniqueKey.Columns,
			apl.migrationContext.MigrationIterationRangeMinValues.AbstractValues(),
			apl.migrationContext.MigrationRangeMaxValues.AbstractValues(),
			atomic.LoadInt64(&apl.migrationContext.ChunkSize),
			apl.migrationContext.GetIteration() == 0,
			fmt.Sprintf("iteration:%d", apl.migrationContext.GetIteration()),
		)
		if err != nil {
			return hasFurtherRange, err
		}

		queryStartTime := time.Now()
		if db == nil {
			// default to applier database if not provided
			db = apl.db
		}

		rows, err := db.Query(query, explodedArgs...)
		if err != nil {
			metrics.RecordQueryDuration(apl.migrationContext.Metrics, "source", "range_select", time.Since(queryStartTime), err)
			return hasFurtherRange, err
		}
		defer rows.Close()

		iterationRangeMaxValues := sql.NewColumnValues(apl.migrationContext.UniqueKey.Len())
		for rows.Next() {
			if err = rows.Scan(iterationRangeMaxValues.ValuesPointers...); err != nil {
				metrics.RecordQueryDuration(apl.migrationContext.Metrics, "source", "range_select", time.Since(queryStartTime), err)
				return hasFurtherRange, err
			}
			hasFurtherRange = true
		}
		if err = rows.Err(); err != nil {
			metrics.RecordQueryDuration(apl.migrationContext.Metrics, "source", "range_select", time.Since(queryStartTime), err)
			return hasFurtherRange, err
		}
		metrics.RecordQueryDuration(apl.migrationContext.Metrics, "source", "range_select", time.Since(queryStartTime), nil)
		if hasFurtherRange {
			apl.migrationContext.MigrationIterationRangeMaxValues = iterationRangeMaxValues
			return hasFurtherRange, nil
		}
	}
	apl.migrationContext.Log.Debugf("Iteration complete: no further range to iterate")
	return hasFurtherRange, nil
}

// ReadMoveTableMigrationRangeValues reads the min/max unique-key values for a
// single migrated table into its per-table container. It is the move-tables
// analogue of ReadMigrationRangeValues; each table has its own range.
func (apl *Applier) ReadMoveTableMigrationRangeValues(db *gosql.DB, mt *base.MoveTable) error {
	if db == nil {
		db = apl.db
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	minQuery, err := sql.BuildUniqueKeyMinValuesPreparedQuery(mt.SourceDatabaseName, mt.SourceTableName, mt.UniqueKey)
	if err != nil {
		return err
	}
	if mt.MigrationRangeMinValues, err = apl.scanMoveTableRangeBoundary(tx, minQuery, mt.UniqueKey.Len()); err != nil {
		return err
	}

	maxQuery, err := sql.BuildUniqueKeyMaxValuesPreparedQuery(mt.SourceDatabaseName, mt.SourceTableName, mt.UniqueKey)
	if err != nil {
		return err
	}
	if mt.MigrationRangeMaxValues, err = apl.scanMoveTableRangeBoundary(tx, maxQuery, mt.UniqueKey.Len()); err != nil {
		return err
	}

	apl.migrationContext.Log.Infof("Move-table %s.%s migration range: [%s]..[%s]",
		mt.SourceDatabaseName, mt.SourceTableName, mt.MigrationRangeMinValues, mt.MigrationRangeMaxValues)
	return tx.Commit()
}

// scanMoveTableRangeBoundary runs a single min/max unique-key boundary query and
// returns the scanned values (nil if the table is empty). The result set is
// closed via defer, so each boundary query is fully closed before the next one
// runs on the same transaction.
func (apl *Applier) scanMoveTableRangeBoundary(tx *gosql.Tx, query string, keyLen int) (*sql.ColumnValues, error) {
	rows, err := tx.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var values *sql.ColumnValues
	for rows.Next() {
		values = sql.NewColumnValues(keyLen)
		if err := rows.Scan(values.ValuesPointers...); err != nil {
			return nil, err
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return values, nil
}

// CalculateMoveTableNextIterationRangeEndValues computes the next chunk's
// range-end for a single migrated table, storing it in the table's container.
// It returns false when the table has no further range to iterate (row copy
// complete for that table). It is the move-tables analogue of
// CalculateNextIterationRangeEndValues.
func (apl *Applier) CalculateMoveTableNextIterationRangeEndValues(db *gosql.DB, mt *base.MoveTable) (hasFurtherRange bool, err error) {
	if db == nil {
		db = apl.db
	}
	for i := 0; i < 2; i++ {
		buildFunc := sql.BuildUniqueKeyRangeEndPreparedQueryViaOffset
		if i == 1 {
			buildFunc = sql.BuildUniqueKeyRangeEndPreparedQueryViaTemptable
		}
		query, explodedArgs, err := buildFunc(
			mt.SourceDatabaseName,
			mt.SourceTableName,
			mt.UniqueKey.Name,
			&mt.UniqueKey.Columns,
			mt.MigrationIterationRangeMinValues.AbstractValues(),
			mt.MigrationRangeMaxValues.AbstractValues(),
			atomic.LoadInt64(&apl.migrationContext.ChunkSize),
			mt.GetIteration() == 0,
			fmt.Sprintf("iteration:%d", mt.GetIteration()),
		)
		if err != nil {
			return hasFurtherRange, err
		}

		rows, err := db.Query(query, explodedArgs...)
		if err != nil {
			return hasFurtherRange, err
		}
		defer rows.Close()
		iterationRangeMaxValues := sql.NewColumnValues(mt.UniqueKey.Len())
		for rows.Next() {
			if err = rows.Scan(iterationRangeMaxValues.ValuesPointers...); err != nil {
				return hasFurtherRange, err
			}
			hasFurtherRange = true
		}
		if err = rows.Err(); err != nil {
			return hasFurtherRange, err
		}
		if hasFurtherRange {
			mt.MigrationIterationRangeMaxValues = iterationRangeMaxValues
			return hasFurtherRange, nil
		}
	}
	apl.migrationContext.Log.Debugf("Move-table %s.%s iteration complete: no further range", mt.SourceDatabaseName, mt.SourceTableName)
	return hasFurtherRange, nil
}

func (apl *Applier) ApplyIterationInsertQuery() (chunkSize int64, rowsAffected int64, duration time.Duration, err error) {
	startTime := time.Now()
	chunkSize = atomic.LoadInt64(&apl.migrationContext.ChunkSize)

	query, explodedArgs, err := sql.BuildRangeInsertPreparedQuery(
		apl.migrationContext.DatabaseName,
		apl.originalTableName(),
		apl.migrationContext.GetGhostTableName(),
		apl.migrationContext.SharedColumns.Names(),
		apl.migrationContext.MappedSharedColumns.Names(),
		apl.migrationContext.UniqueKey.Name,
		&apl.migrationContext.UniqueKey.Columns,
		apl.migrationContext.MigrationIterationRangeMinValues.AbstractValues(),
		apl.migrationContext.MigrationIterationRangeMaxValues.AbstractValues(),
		apl.migrationContext.GetIteration() == 0,
		apl.migrationContext.IsTransactionalTable(),
		// TODO: Don't hardcode this
		strings.HasPrefix(apl.migrationContext.ApplierMySQLVersion, "8."),
	)
	if err != nil {
		return chunkSize, rowsAffected, duration, err
	}

	sqlResult, err := func() (gosql.Result, error) {
		tx, err := apl.db.Begin()
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()

		sessionQuery := fmt.Sprintf(`SET SESSION time_zone = '%s'`, apl.migrationContext.ApplierTimeZone)
		sessionQuery = fmt.Sprintf("%s, %s", sessionQuery, apl.generateSqlModeQuery())

		if _, err := tx.Exec(sessionQuery); err != nil {
			return nil, err
		}
		queryStartTime := time.Now()
		result, err := tx.Exec(query, explodedArgs...)
		metrics.RecordQueryDuration(apl.migrationContext.Metrics, "target", "chunk_copy", time.Since(queryStartTime), err)
		if err != nil {
			return nil, err
		}

		if apl.migrationContext.PanicOnWarnings {
			rows, err := tx.Query("SHOW WARNINGS")
			if err != nil {
				return nil, err
			}
			defer rows.Close()
			if err = rows.Err(); err != nil {
				return nil, err
			}

			// Compile regex once before loop to avoid performance penalty and handle errors properly
			migrationKeyRegex, err := apl.compileMigrationKeyWarningRegex()
			if err != nil {
				return nil, err
			}

			var sqlWarnings []string
			for rows.Next() {
				var level, message string
				var code int
				if err := rows.Scan(&level, &code, &message); err != nil {
					apl.migrationContext.Log.Warningf("Failed to read SHOW WARNINGS row")
					continue
				}
				if strings.Contains(message, "Duplicate entry") && migrationKeyRegex.MatchString(message) {
					continue
				}
				sqlWarnings = append(sqlWarnings, fmt.Sprintf("%s: %s (%d)", level, message, code))
			}
			apl.migrationContext.MigrationLastInsertSQLWarnings = sqlWarnings
		}

		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return result, nil
	}()

	if err != nil {
		return chunkSize, rowsAffected, duration, err
	}
	rowsAffected, _ = sqlResult.RowsAffected()
	duration = time.Since(startTime)
	apl.migrationContext.Log.Debugf(
		"Issued INSERT on range: [%s]..[%s]; iteration: %d; chunk-size: %d",
		apl.migrationContext.MigrationIterationRangeMinValues,
		apl.migrationContext.MigrationIterationRangeMaxValues,
		apl.migrationContext.GetIteration(),
		chunkSize)
	return chunkSize, rowsAffected, duration, nil
}

// ApplyIterationMoveTableCopyQueries issues a SELECT query on the original table and an INSERT query on the target table,
// copying a chunk of rows. It is used when `--move-tables` is specified, instead of ApplyIterationInsertQuery.
func (apl *Applier) ApplyIterationMoveTableCopyQueries(sourceDB *gosql.DB, mt *base.MoveTable) (chunkSize int64, rowsAffected int64, duration time.Duration, err error) {
	startTime := time.Now()
	chunkSize = atomic.LoadInt64(&apl.migrationContext.ChunkSize)
	if sourceDB == nil {
		return chunkSize, rowsAffected, duration, errors.New("source DB is required for move-tables copy")
	}
	if mt == nil {
		return chunkSize, rowsAffected, duration, errors.New("move-table container is required for move-tables copy")
	}
	builders := apl.moveTablesBuilders[mt.SourceTableName]
	if builders == nil {
		return chunkSize, rowsAffected, duration, fmt.Errorf("no query builders registered for move-table %s.%s", mt.SourceDatabaseName, mt.SourceTableName)
	}

	// First, select data from the source database:
	rows, err := func() ([]*sql.ColumnValues, error) {
		var qb *sql.MoveTableCopySelectQueryBuilder
		if mt.GetIteration() == 0 {
			qb = builders.copySelectFirstQueryBuilder
		} else {
			qb = builders.copySelectNextQueryBuilder
		}
		query, explodedArgs, err := qb.BuildQuery(
			mt.MigrationIterationRangeMinValues.AbstractValues(),
			mt.MigrationIterationRangeMaxValues.AbstractValues(),
		)
		if err != nil {
			return nil, err
		}
		sqlRows, err := sourceDB.Query(query, explodedArgs...)
		if err != nil {
			return nil, err
		}
		defer sqlRows.Close()
		chunkRows := make([]*sql.ColumnValues, 0, chunkSize)
		for sqlRows.Next() {
			row := sql.NewColumnValues(mt.SharedColumns.Len())
			err := sqlRows.Scan(row.ValuesPointers...)
			if err != nil {
				return nil, err
			}
			chunkRows = append(chunkRows, row)
		}
		if rowsErr := sqlRows.Err(); rowsErr != nil {
			return nil, rowsErr
		}
		return chunkRows, nil
	}()
	if err != nil {
		return chunkSize, rowsAffected, duration, err
	}

	// no need to INSERT if there are no rows to copy:
	if len(rows) == 0 {
		duration = time.Since(startTime)
		return chunkSize, 0, duration, nil
	}

	// Then, insert data into the destination database:
	sqlResult, err := func() (gosql.Result, error) {
		query, explodedArgs, err := builders.copyInsertQueryBuilder.BuildQuery(rows)
		if err != nil {
			return nil, err
		}
		tx, err := apl.moveTablesTargetDB.Begin()
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()

		sessionQuery := fmt.Sprintf(`SET SESSION time_zone = '%s', %s`,
			apl.migrationContext.ApplierTimeZone,
			apl.generateSqlModeQuery())
		if _, err := tx.Exec(sessionQuery); err != nil {
			return nil, err
		}

		sqlResult, err := tx.Exec(query, explodedArgs...)
		if err != nil {
			return nil, err
		}

		if apl.migrationContext.PanicOnWarnings {
			rows, err := tx.Query("SHOW WARNINGS")
			if err != nil {
				return nil, err
			}
			defer rows.Close()
			if err = rows.Err(); err != nil {
				return nil, err
			}
			migrationKeyRegex, err := compileKeyWarningRegex(mt.TargetTableName, mt.UniqueKey.NameInGhostTable)
			if err != nil {
				return nil, err
			}
			var sqlWarnings []string
			for rows.Next() {
				var level, message string
				var code int
				if err := rows.Scan(&level, &code, &message); err != nil {
					apl.migrationContext.Log.Warningf("Failed to read SHOW WARNINGS row")
					continue
				}
				if strings.Contains(message, "Duplicate entry") && migrationKeyRegex.MatchString(message) {
					continue
				}
				sqlWarnings = append(sqlWarnings, fmt.Sprintf("%s: %s (%d)", level, message, code))
			}
			apl.migrationContext.MigrationLastInsertSQLWarnings = sqlWarnings
		}

		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return sqlResult, nil
	}()
	if err != nil {
		return chunkSize, rowsAffected, duration, err
	}
	rowsAffected, _ = sqlResult.RowsAffected()
	duration = time.Since(startTime)
	apl.migrationContext.Log.Debugf(
		"Issued SELECT+INSERT on %s.%s range: [%s]..[%s]; iteration: %d; chunk-size: %d",
		mt.SourceDatabaseName, mt.SourceTableName,
		mt.MigrationIterationRangeMinValues,
		mt.MigrationIterationRangeMaxValues,
		mt.GetIteration(),
		chunkSize,
	)

	return chunkSize, rowsAffected, duration, nil
}

// LockOriginalTable places a write lock on the original table
func (apl *Applier) LockOriginalTable() error {
	query := fmt.Sprintf(`lock /* gh-ost */ tables %s.%s write`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.originalTableName()),
	)
	apl.migrationContext.Log.Infof("Locking %s.%s",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.originalTableName()),
	)
	apl.migrationContext.LockTablesStartTime = time.Now()
	if _, err := sqlutils.ExecNoPrepare(apl.singletonDB, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Table locked")
	return nil
}

// UnlockTables makes tea. No wait, it unlocks tables.
func (apl *Applier) UnlockTables() error {
	query := `unlock /* gh-ost */ tables`
	apl.migrationContext.Log.Infof("Unlocking tables")
	if _, err := sqlutils.ExecNoPrepare(apl.singletonDB, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Tables unlocked")
	return nil
}

// SwapTablesQuickAndBumpy issues a two-step swap table operation:
// - rename original table to _old
// - rename ghost table to original
// There is a point in time in between where the table does not exist.
func (apl *Applier) SwapTablesQuickAndBumpy() error {
	query := fmt.Sprintf(`alter /* gh-ost */ table %s.%s rename %s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.originalTableName()),
		sql.EscapeName(apl.migrationContext.GetOldTableName()),
	)
	apl.migrationContext.Log.Infof("Renaming original table")
	apl.migrationContext.RenameTablesStartTime = time.Now()
	if _, err := sqlutils.ExecNoPrepare(apl.singletonDB, query); err != nil {
		return err
	}
	query = fmt.Sprintf(`alter /* gh-ost */ table %s.%s rename %s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
		sql.EscapeName(apl.originalTableName()),
	)
	apl.migrationContext.Log.Infof("Renaming target table")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.RenameTablesEndTime = time.Now()

	apl.migrationContext.Log.Infof("Tables renamed")
	return nil
}

// RenameTablesRollback renames back both table: original back to ghost,
// _old back to original. This is used by `--test-on-replica`
func (apl *Applier) RenameTablesRollback() (renameError error) {
	// Restoring tables to original names.
	// We prefer the single, atomic operation:
	query := fmt.Sprintf(`rename /* gh-ost */ table %s.%s to %s.%s, %s.%s to %s.%s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.originalTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetOldTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.originalTableName()),
	)
	apl.migrationContext.Log.Infof("Renaming back both tables")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err == nil {
		return nil
	}
	// But, if for some reason the above was impossible to do, we rename one by one.
	query = fmt.Sprintf(`rename /* gh-ost */ table %s.%s to %s.%s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.originalTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
	)
	apl.migrationContext.Log.Infof("Renaming back to ghost table")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		renameError = err
	}
	query = fmt.Sprintf(`rename /* gh-ost */ table %s.%s to %s.%s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetOldTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.originalTableName()),
	)
	apl.migrationContext.Log.Infof("Renaming back to original table")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		renameError = err
	}
	return apl.migrationContext.Log.Errore(renameError)
}

// StopSlaveIOThread is applicable with --test-on-replica; it stops the IO thread, duh.
// We need to keep the SQL thread active so as to complete processing received events,
// and have them written to the binary log, so that we can then read them via streamer.
func (apl *Applier) StopSlaveIOThread() error {
	replicaTerm := mysql.ReplicaTermFor(apl.migrationContext.ApplierMySQLVersion, `slave`)
	query := fmt.Sprintf("stop /* gh-ost */ %s io_thread", replicaTerm)
	apl.migrationContext.Log.Infof("Stopping replication IO thread")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Replication IO thread stopped")
	return nil
}

// StartSlaveIOThread is applicable with --test-on-replica
func (apl *Applier) StartSlaveIOThread() error {
	replicaTerm := mysql.ReplicaTermFor(apl.migrationContext.ApplierMySQLVersion, `slave`)
	query := fmt.Sprintf("start /* gh-ost */ %s io_thread", replicaTerm)
	apl.migrationContext.Log.Infof("Starting replication IO thread")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Replication IO thread started")
	return nil
}

// StopSlaveSQLThread is applicable with --test-on-replica
func (apl *Applier) StopSlaveSQLThread() error {
	replicaTerm := mysql.ReplicaTermFor(apl.migrationContext.ApplierMySQLVersion, `slave`)
	query := fmt.Sprintf("stop /* gh-ost */ %s sql_thread", replicaTerm)
	apl.migrationContext.Log.Infof("Verifying SQL thread is stopped")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("SQL thread stopped")
	return nil
}

// StartSlaveSQLThread is applicable with --test-on-replica
func (apl *Applier) StartSlaveSQLThread() error {
	replicaTerm := mysql.ReplicaTermFor(apl.migrationContext.ApplierMySQLVersion, `slave`)
	query := fmt.Sprintf("start /* gh-ost */ %s sql_thread", replicaTerm)
	apl.migrationContext.Log.Infof("Verifying SQL thread is running")
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("SQL thread started")
	return nil
}

// StopReplication is used by `--test-on-replica` and stops replication.
func (apl *Applier) StopReplication() error {
	if err := apl.StopSlaveIOThread(); err != nil {
		return err
	}
	if err := apl.StopSlaveSQLThread(); err != nil {
		return err
	}

	readBinlogCoordinates, executeBinlogCoordinates, err := mysql.GetReplicationBinlogCoordinates(apl.migrationContext.ApplierMySQLVersion, apl.db, apl.migrationContext.UseGTIDs)
	if err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Replication IO thread at %+v. SQL thread is at %+v", readBinlogCoordinates, executeBinlogCoordinates)
	return nil
}

// StartReplication is used by `--test-on-replica` on cut-over failure
func (apl *Applier) StartReplication() error {
	if err := apl.StartSlaveIOThread(); err != nil {
		return err
	}
	if err := apl.StartSlaveSQLThread(); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Replication started")
	return nil
}

// GetSessionLockName returns a name for the special hint session voluntary lock
func (apl *Applier) GetSessionLockName(sessionId int64) string {
	return fmt.Sprintf("gh-ost.%d.lock", sessionId)
}

// ExpectUsedLock expects the special hint voluntary lock to exist on given session
func (apl *Applier) ExpectUsedLock(sessionId int64) error {
	var result int64
	query := `select /* gh-ost */ is_used_lock(?)`
	lockName := apl.GetSessionLockName(sessionId)
	apl.migrationContext.Log.Infof("Checking session lock: %s", lockName)
	if err := apl.db.QueryRow(query, lockName).Scan(&result); err != nil || result != sessionId {
		return fmt.Errorf("session lock %s expected to be found but wasn't", lockName)
	}
	return nil
}

// ExpectProcess expects a process to show up in `SHOW PROCESSLIST` that has given characteristics
func (apl *Applier) ExpectProcess(sessionId int64, stateHint, infoHint string) error {
	found := false
	query := `
		select /* gh-ost */ id
		from
			information_schema.processlist
		where
			id != connection_id()
			and ? in (0, id)
			and state like concat('%', ?, '%')
			and info like concat('%', ?, '%')`
	err := sqlutils.QueryRowsMap(apl.db, query, func(m sqlutils.RowMap) error {
		found = true
		return nil
	}, sessionId, stateHint, infoHint)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("cannot find process. Hints: %s, %s", stateHint, infoHint)
	}
	return nil
}

// DropAtomicCutOverSentryTableIfExists checks if the "old" table name
// happens to be a cut-over magic table; if so, it drops it.
func (apl *Applier) DropAtomicCutOverSentryTableIfExists() error {
	apl.migrationContext.Log.Infof("Looking for magic cut-over table")
	tableName := apl.migrationContext.GetOldTableName()
	rowMap := apl.showTableStatus(tableName)
	if rowMap == nil {
		// Table does not exist
		return nil
	}
	if rowMap["Comment"].String != atomicCutOverMagicHint {
		return fmt.Errorf("expected magic comment on %s, did not find it", tableName)
	}
	apl.migrationContext.Log.Infof("Dropping magic cut-over table")
	return apl.dropTable(tableName)
}

// CreateAtomicCutOverSentryTable
func (apl *Applier) CreateAtomicCutOverSentryTable() error {
	if err := apl.DropAtomicCutOverSentryTableIfExists(); err != nil {
		return err
	}
	tableName := apl.migrationContext.GetOldTableName()

	query := fmt.Sprintf(`
		create /* gh-ost */ table %s.%s (
			id int auto_increment primary key
		) engine=%s comment='%s'`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(tableName),
		apl.migrationContext.TableEngine,
		atomicCutOverMagicHint,
	)
	apl.migrationContext.Log.Infof("Creating magic cut-over table %s.%s",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(tableName),
	)
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Magic cut-over table created")

	return nil
}

// InitAtomicCutOverWaitTimeout sets the cut-over session wait_timeout in order to reduce the
// time an unresponsive (but still connected) gh-ost process can hold the cut-over lock.
func (apl *Applier) InitAtomicCutOverWaitTimeout(tx *gosql.Tx) error {
	cutOverWaitTimeoutSeconds := apl.migrationContext.CutOverLockTimeoutSeconds * 3
	apl.migrationContext.Log.Infof("Setting cut-over idle timeout as %d seconds", cutOverWaitTimeoutSeconds)
	query := fmt.Sprintf(`set /* gh-ost */ session wait_timeout:=%d`, cutOverWaitTimeoutSeconds)
	_, err := tx.Exec(query)
	return err
}

// RevertAtomicCutOverWaitTimeout restores the original wait_timeout for the applier session post-cut-over.
func (apl *Applier) RevertAtomicCutOverWaitTimeout() {
	apl.migrationContext.Log.Infof("Reverting cut-over idle timeout to %d seconds", apl.migrationContext.ApplierWaitTimeout)
	query := fmt.Sprintf(`set /* gh-ost */ session wait_timeout:=%d`, apl.migrationContext.ApplierWaitTimeout)
	if _, err := sqlutils.ExecNoPrepare(apl.db, query); err != nil {
		apl.migrationContext.Log.Errorf("failed to restore applier wait_timeout to %d seconds: %v",
			apl.migrationContext.ApplierWaitTimeout, err,
		)
	}
}

// AtomicCutOverMagicLock
func (apl *Applier) AtomicCutOverMagicLock(sessionIdChan chan int64, tableLocked chan<- error, okToUnlockTable <-chan bool, tableUnlocked chan<- error, renameLockSessionId *int64) error {
	tx, err := apl.db.Begin()
	if err != nil {
		tableLocked <- err
		return err
	}
	defer func() {
		sessionIdChan <- -1
		tableLocked <- fmt.Errorf("unexpected error in AtomicCutOverMagicLock(), injected to release blocking channel reads")
		tableUnlocked <- fmt.Errorf("unexpected error in AtomicCutOverMagicLock(), injected to release blocking channel reads")
		tx.Rollback()
		apl.DropAtomicCutOverSentryTableIfExists()
	}()

	var sessionId int64
	if err := tx.QueryRow(`select /* gh-ost */ connection_id()`).Scan(&sessionId); err != nil {
		tableLocked <- err
		return err
	}
	sessionIdChan <- sessionId

	lockResult := 0
	query := `select /* gh-ost */ get_lock(?, 0)`
	lockName := apl.GetSessionLockName(sessionId)
	apl.migrationContext.Log.Infof("Grabbing voluntary lock: %s", lockName)
	if err := tx.QueryRow(query, lockName).Scan(&lockResult); err != nil || lockResult != 1 {
		err := fmt.Errorf("unable to acquire lock %s", lockName)
		tableLocked <- err
		return err
	}

	tableLockTimeoutSeconds := apl.migrationContext.CutOverLockTimeoutSeconds * 2
	apl.migrationContext.Log.Infof("Setting LOCK timeout as %d seconds", tableLockTimeoutSeconds)
	query = fmt.Sprintf(`set /* gh-ost */ session lock_wait_timeout:=%d`, tableLockTimeoutSeconds)
	if _, err := tx.Exec(query); err != nil {
		tableLocked <- err
		return err
	}

	if err := apl.CreateAtomicCutOverSentryTable(); err != nil {
		tableLocked <- err
		return err
	}

	if err := apl.InitAtomicCutOverWaitTimeout(tx); err != nil {
		tableLocked <- err
		return err
	}
	defer apl.RevertAtomicCutOverWaitTimeout()

	query = fmt.Sprintf(`lock /* gh-ost */ tables %s.%s write, %s.%s write`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.originalTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetOldTableName()),
	)
	apl.migrationContext.Log.Infof("Locking %s.%s, %s.%s",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.originalTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetOldTableName()),
	)
	apl.migrationContext.LockTablesStartTime = time.Now()
	if _, err := tx.Exec(query); err != nil {
		tableLocked <- err
		return err
	}
	apl.migrationContext.Log.Infof("Tables locked")
	tableLocked <- nil // No error.

	// From this point on, we are committed to UNLOCK TABLES. No matter what happens,
	// the UNLOCK must execute (or, alternatively, this connection dies, which gets the same impact)

	// The cut-over phase will proceed to apply remaining backlog onto ghost table,
	// and issue RENAME. We wait here until told to proceed.
	<-okToUnlockTable
	apl.migrationContext.Log.Infof("Will now proceed to drop magic table and unlock tables")

	// The magic table is here because we locked it. And we are the only ones allowed to drop it.
	// And in fact, we will:
	apl.migrationContext.Log.Infof("Dropping magic cut-over table")
	query = fmt.Sprintf(`drop /* gh-ost */ table if exists %s.%s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetOldTableName()),
	)

	if _, err := tx.Exec(query); err != nil {
		apl.migrationContext.Log.Errore(err)
		// We DO NOT return here because we must `UNLOCK TABLES`!
	}

	apl.migrationContext.Log.Infof("Session renameLockSessionId is %+v", *renameLockSessionId)
	// Checking the lock is held by rename session
	if *renameLockSessionId > 0 && apl.migrationContext.IsOpenMetadataLockInstruments && !apl.migrationContext.SkipMetadataLockCheck {
		sleepDuration := time.Duration(10*apl.migrationContext.CutOverLockTimeoutSeconds) * time.Millisecond
		for i := 1; i <= 100; i++ {
			err := apl.ExpectMetadataLock(*renameLockSessionId)
			if err == nil {
				apl.migrationContext.Log.Infof("Rename session is pending lock on the origin table !")
				break
			} else {
				time.Sleep(sleepDuration)
			}
		}
	}
	// Tables still locked
	apl.migrationContext.Log.Infof("Releasing lock from %s.%s, %s.%s",
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.originalTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetOldTableName()),
	)
	query = `unlock /* gh-ost */ tables`
	if _, err := tx.Exec(query); err != nil {
		tableUnlocked <- err
		return apl.migrationContext.Log.Errore(err)
	}
	apl.migrationContext.Log.Infof("Tables unlocked")
	tableUnlocked <- nil
	return nil
}

// AtomicCutoverRename
func (apl *Applier) AtomicCutoverRename(sessionIdChan chan int64, tablesRenamed chan<- error) error {
	tx, err := apl.db.Begin()
	if err != nil {
		return err
	}
	defer func() {
		tx.Rollback()
		sessionIdChan <- -1
		tablesRenamed <- fmt.Errorf("unexpected error in AtomicCutoverRename(), injected to release blocking channel reads")
	}()
	var sessionId int64
	if err := tx.QueryRow(`select /* gh-ost */ connection_id()`).Scan(&sessionId); err != nil {
		return err
	}
	sessionIdChan <- sessionId

	apl.migrationContext.Log.Infof("Setting RENAME timeout as %d seconds", apl.migrationContext.CutOverLockTimeoutSeconds)
	query := fmt.Sprintf(`set /* gh-ost */ session lock_wait_timeout:=%d`, apl.migrationContext.CutOverLockTimeoutSeconds)
	if _, err := tx.Exec(query); err != nil {
		return err
	}

	query = fmt.Sprintf(`rename /* gh-ost */ table %s.%s to %s.%s, %s.%s to %s.%s`,
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.originalTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetOldTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.migrationContext.GetGhostTableName()),
		sql.EscapeName(apl.migrationContext.DatabaseName),
		sql.EscapeName(apl.originalTableName()),
	)
	apl.migrationContext.Log.Infof("Issuing and expecting this to block: %s", query)
	if _, err := tx.Exec(query); err != nil {
		tablesRenamed <- err
		return apl.migrationContext.Log.Errore(err)
	}
	tablesRenamed <- nil
	apl.migrationContext.Log.Infof("Tables renamed")
	return nil
}

func (apl *Applier) ShowStatusVariable(variableName string) (result int64, err error) {
	targetDB := apl.db
	if apl.migrationContext.IsMoveTablesMode() {
		targetDB = apl.moveTablesTargetDB
	}
	query := fmt.Sprintf(`show /* gh-ost */ global status like '%s'`, variableName)
	if err := targetDB.QueryRow(query).Scan(&variableName, &result); err != nil {
		return 0, err
	}
	return result, nil
}

// updateModifiesUniqueKeyColumns checks whether a UPDATE DML event actually
// modifies values of the migration's unique key (the iterated key). This will call
// for special handling.
func (apl *Applier) updateModifiesUniqueKeyColumns(dmlEvent *binlog.BinlogDMLEvent, uniqueKey *sql.UniqueKey, originalTableColumns *sql.ColumnList) (modifiedColumn string, isModified bool) {
	for _, column := range uniqueKey.Columns.Columns() {
		tableOrdinal := originalTableColumns.Ordinals[column.Name]
		whereColumnValue := dmlEvent.WhereColumnValues.AbstractValues()[tableOrdinal]
		newColumnValue := dmlEvent.NewColumnValues.AbstractValues()[tableOrdinal]

		if !reflect.DeepEqual(whereColumnValue, newColumnValue) {
			return column.Name, true
		}
	}
	return "", false
}

// buildDMLEventQuery creates a query to operate on the ghost table, based on an intercepted binlog
// event entry on the original table.
func (apl *Applier) buildDMLEventQuery(dmlEvent *binlog.BinlogDMLEvent) []*dmlBuildResult {
	// Resolve the query builders + schema for the table this event targets. In
	// move-tables mode the set is selected by source table name (one binlog
	// stream feeds every table; routing happens here). In standard mode
	// there is a single set on the applier.
	deleteBuilder := apl.dmlDeleteQueryBuilder
	insertBuilder := apl.dmlInsertQueryBuilder
	updateBuilder := apl.dmlUpdateQueryBuilder
	uniqueKey := apl.migrationContext.UniqueKey
	originalTableColumns := apl.migrationContext.OriginalTableColumns
	if apl.migrationContext.IsMoveTablesMode() {
		b := apl.moveTablesBuilders[dmlEvent.TableName]
		if b == nil {
			return []*dmlBuildResult{newDmlBuildResultError(fmt.Errorf("no query builder registered for move-table %s.%s", dmlEvent.DatabaseName, dmlEvent.TableName))}
		}
		deleteBuilder = b.dmlDeleteQueryBuilder
		insertBuilder = b.dmlInsertQueryBuilder
		updateBuilder = b.dmlUpdateQueryBuilder
		uniqueKey = b.uniqueKey
		originalTableColumns = b.originalTableColumns
	}

	switch dmlEvent.DML {
	case binlog.DeleteDML:
		{
			query, uniqueKeyArgs, err := deleteBuilder.BuildQuery(dmlEvent.WhereColumnValues.AbstractValues())
			return []*dmlBuildResult{newDmlBuildResult(query, uniqueKeyArgs, -1, err)}
		}
	case binlog.InsertDML:
		{
			query, sharedArgs, err := insertBuilder.BuildQuery(dmlEvent.NewColumnValues.AbstractValues())
			return []*dmlBuildResult{newDmlBuildResult(query, sharedArgs, 1, err)}
		}
	case binlog.UpdateDML:
		{
			if _, isModified := apl.updateModifiesUniqueKeyColumns(dmlEvent, uniqueKey, originalTableColumns); isModified {
				results := make([]*dmlBuildResult, 0, 2)
				dmlEvent.DML = binlog.DeleteDML
				results = append(results, apl.buildDMLEventQuery(dmlEvent)...)
				dmlEvent.DML = binlog.InsertDML
				results = append(results, apl.buildDMLEventQuery(dmlEvent)...)
				return results
			}
			query, updateArgs, err := updateBuilder.BuildQuery(dmlEvent.NewColumnValues.AbstractValues(), dmlEvent.WhereColumnValues.AbstractValues())
			args := sqlutils.Args()
			args = append(args, updateArgs...)
			return []*dmlBuildResult{newDmlBuildResult(query, args, 0, err)}
		}
	}
	return []*dmlBuildResult{newDmlBuildResultError(fmt.Errorf("unknown dml event type: %+v", dmlEvent.DML))}
}

// executeBatchWithWarningChecking executes a batch of DML statements with SHOW WARNINGS
// interleaved after each statement to detect warnings from any statement in the batch.
// This is used when PanicOnWarnings is enabled to ensure warnings from middle statements
// are not lost (SHOW WARNINGS only shows warnings from the last statement in a multi-statement batch).
func (apl *Applier) executeBatchWithWarningChecking(ctx context.Context, tx *gosql.Tx, buildResults []*dmlBuildResult) (int64, error) {
	// Build query with interleaved SHOW WARNINGS: stmt1; SHOW WARNINGS; stmt2; SHOW WARNINGS; ...
	var queryBuilder strings.Builder
	args := make([]interface{}, 0)

	for _, buildResult := range buildResults {
		queryBuilder.WriteString(buildResult.query)
		queryBuilder.WriteString(";\nSHOW WARNINGS;\n")
		args = append(args, buildResult.args...)
	}

	query := queryBuilder.String()

	// Execute the multi-statement query
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("%w; query=%s; args=%+v", err, query, args)
	}
	defer rows.Close()

	var totalDelta int64

	// QueryContext with multi-statement queries returns rows positioned at the first result set
	// that produces rows (i.e., the first SHOW WARNINGS), automatically skipping DML results.
	// Verify we're at a SHOW WARNINGS result set (should have 3 columns: Level, Code, Message)
	cols, err := rows.Columns()
	if err != nil {
		return 0, fmt.Errorf("failed to get columns: %w", err)
	}

	// If somehow we're not at a result set with columns, try to advance
	if len(cols) == 0 {
		if !rows.NextResultSet() {
			return 0, fmt.Errorf("expected SHOW WARNINGS result set after first statement")
		}
	}

	// Compile regex once before loop to avoid performance penalty and handle errors properly
	migrationKeyRegex, err := apl.compileMigrationKeyWarningRegex()
	if err != nil {
		return 0, err
	}

	// Iterate through SHOW WARNINGS result sets.
	// DML statements don't create navigable result sets, so we move directly between SHOW WARNINGS.
	// Pattern: [at SHOW WARNINGS #1] -> read warnings -> NextResultSet() -> [at SHOW WARNINGS #2] -> ...
	for i := 0; i < len(buildResults); i++ {
		// We can't get exact rows affected with QueryContext (needed for reading SHOW WARNINGS).
		// Use the theoretical delta (+1 for INSERT, -1 for DELETE, 0 for UPDATE) as an approximation.
		// This may be inaccurate (e.g., INSERT IGNORE with duplicate affects 0 rows but we count +1).
		totalDelta += buildResults[i].rowsDelta

		// Read warnings from this statement's SHOW WARNINGS result set
		var sqlWarnings []string
		for rows.Next() {
			var level, message string
			var code int
			if err := rows.Scan(&level, &code, &message); err != nil {
				// Scan failure means we cannot reliably read warnings.
				// Since PanicOnWarnings is a safety feature, we must fail hard rather than silently skip.
				return 0, fmt.Errorf("failed to scan SHOW WARNINGS for statement %d: %w", i+1, err)
			}

			if strings.Contains(message, "Duplicate entry") && migrationKeyRegex.MatchString(message) {
				// Duplicate entry on migration unique key is expected during binlog replay
				// (row was already copied during bulk copy phase)
				continue
			}
			sqlWarnings = append(sqlWarnings, fmt.Sprintf("%s: %s (%d)", level, message, code))
		}

		// Check for errors that occurred while iterating through warnings
		if err := rows.Err(); err != nil {
			return 0, fmt.Errorf("error reading SHOW WARNINGS result set for statement %d: %w", i+1, err)
		}

		if len(sqlWarnings) > 0 {
			return 0, fmt.Errorf("warnings detected in statement %d of %d: %v", i+1, len(buildResults), sqlWarnings)
		}

		// Move to the next statement's SHOW WARNINGS result set
		// For the last statement, there's no next result set
		// DML statements don't create result sets, so we only need one NextResultSet call
		// to move from SHOW WARNINGS #N to SHOW WARNINGS #(N+1)
		if i < len(buildResults)-1 {
			if !rows.NextResultSet() {
				if err := rows.Err(); err != nil {
					return 0, fmt.Errorf("error moving to SHOW WARNINGS for statement %d: %w", i+2, err)
				}
				return 0, fmt.Errorf("expected SHOW WARNINGS result set for statement %d", i+2)
			}
		}
	}

	return totalDelta, nil
}

// ApplyDMLEventQueries applies multiple DML queries onto the _ghost_ table
func (apl *Applier) ApplyDMLEventQueries(dmlEvents [](*binlog.BinlogDMLEvent)) error {
	var totalDelta int64
	ctx := context.Background()

	err := func() error {
		db := apl.db
		if apl.migrationContext.IsMoveTablesMode() {
			db = apl.moveTablesTargetDB
		}
		conn, err := db.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()

		sessionQuery := "SET /* gh-ost */ SESSION time_zone = '+00:00'"
		sessionQuery = fmt.Sprintf("%s, %s", sessionQuery, apl.generateSqlModeQuery())
		if _, err := conn.ExecContext(ctx, sessionQuery); err != nil {
			return err
		}

		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		rollback := func(err error) error {
			tx.Rollback()
			return err
		}

		buildResults := make([]*dmlBuildResult, 0, len(dmlEvents))
		nArgs := 0
		for _, dmlEvent := range dmlEvents {
			for _, buildResult := range apl.buildDMLEventQuery(dmlEvent) {
				if buildResult.err != nil {
					return rollback(buildResult.err)
				}
				nArgs += len(buildResult.args)
				buildResults = append(buildResults, buildResult)
			}
		}

		// When PanicOnWarnings is enabled, we need to check warnings after each statement
		// in the batch. SHOW WARNINGS only shows warnings from the last statement in a
		// multi-statement query, so we interleave SHOW WARNINGS after each DML statement.
		if apl.migrationContext.PanicOnWarnings {
			queryStartTime := time.Now()
			totalDelta, err = apl.executeBatchWithWarningChecking(ctx, tx, buildResults)
			metrics.RecordQueryDuration(apl.migrationContext.Metrics, "target", "binlog_apply", time.Since(queryStartTime), err)
			if err != nil {
				return rollback(err)
			}
		} else {
			// Fast path: batch together DML queries into multi-statements to minimize network trips.
			// We use the raw driver connection to access the rows affected for each statement.
			queryStartTime := time.Now()
			execErr := conn.Raw(func(driverConn any) error {
				ex := driverConn.(driver.ExecerContext)
				nvc := driverConn.(driver.NamedValueChecker)

				multiArgs := make([]driver.NamedValue, 0, nArgs)
				multiQueryBuilder := strings.Builder{}
				for _, buildResult := range buildResults {
					for _, arg := range buildResult.args {
						nv := driver.NamedValue{Value: driver.Value(arg)}
						nvc.CheckNamedValue(&nv)
						multiArgs = append(multiArgs, nv)
					}

					multiQueryBuilder.WriteString(buildResult.query)
					multiQueryBuilder.WriteString(";\n")
				}

				res, err := ex.ExecContext(ctx, multiQueryBuilder.String(), multiArgs)
				if err != nil {
					err = fmt.Errorf("%w; query=%s; args=%+v", err, multiQueryBuilder.String(), multiArgs)
					return err
				}

				mysqlRes := res.(drivermysql.Result)

				// each DML is either a single insert (delta +1), update (delta +0) or delete (delta -1).
				// multiplying by the rows actually affected (either 0 or 1) will give an accurate row delta for this DML event
				for i, rowsAffected := range mysqlRes.AllRowsAffected() {
					totalDelta += buildResults[i].rowsDelta * rowsAffected
				}
				return nil
			})

			metrics.RecordQueryDuration(apl.migrationContext.Metrics, "target", "binlog_apply", time.Since(queryStartTime), execErr)
			if execErr != nil {
				return rollback(execErr)
			}
		}

		if err := tx.Commit(); err != nil {
			return err
		}
		return nil
	}()

	if err != nil {
		return apl.migrationContext.Log.Errore(err)
	}
	// no error
	atomic.AddInt64(&apl.migrationContext.TotalDMLEventsApplied, int64(len(dmlEvents)))
	if apl.migrationContext.CountTableRows {
		atomic.AddInt64(&apl.migrationContext.RowsDeltaEstimate, totalDelta)
	}
	apl.migrationContext.Log.Debugf("ApplyDMLEventQueries() applied %d events in one transaction", len(dmlEvents))
	return nil
}

func (apl *Applier) Teardown() {
	apl.migrationContext.Log.Debugf("Tearing down...")
	apl.releaseMigrationLock()
	if apl.db != nil {
		apl.db.Close()
	}
	if apl.singletonDB != nil {
		apl.singletonDB.Close()
	}
	if apl.moveTablesTargetDB != nil {
		apl.moveTablesTargetDB.Close()
	}
	atomic.StoreInt64(&apl.finishedMigrating, 1)
}

func (apl *Applier) ExpectMetadataLock(sessionId int64) error {
	found := false
	query := `
		select /* gh-ost */ m.owner_thread_id
			from performance_schema.metadata_locks m join performance_schema.threads t 
			on m.owner_thread_id=t.thread_id
			where m.object_type = 'TABLE' and m.object_schema = ? and m.object_name = ? 
			and m.lock_type = 'EXCLUSIVE' and m.lock_status = 'PENDING' 
			and t.processlist_id = ?
	`
	err := sqlutils.QueryRowsMap(apl.db, query, func(m sqlutils.RowMap) error {
		found = true
		return nil
	}, apl.migrationContext.DatabaseName, apl.originalTableName(), sessionId)
	if err != nil {
		return err
	}
	if !found {
		err = fmt.Errorf("cannot find PENDING metadata lock on original table: `%s`.`%s`", apl.migrationContext.DatabaseName, apl.originalTableName())
		return apl.migrationContext.Log.Errore(err)
	}
	return nil
}
