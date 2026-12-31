/*
   Copyright 2025 GitHub Inc.
         See https://github.com/github/gh-ost/blob/master/LICENSE
*/

package logic

import (
	"context"
	gosql "database/sql"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/testcontainers/testcontainers-go"
	testmysql "github.com/testcontainers/testcontainers-go/modules/mysql"

	"fmt"

	"github.com/github/gh-ost/go/base"
	"github.com/github/gh-ost/go/binlog"
	"github.com/github/gh-ost/go/mysql"
	"github.com/github/gh-ost/go/sql"
)

func TestApplierGenerateSqlModeQuery(t *testing.T) {
	migrationContext := base.NewMigrationContext()
	applier := NewApplier(migrationContext)

	{
		require.Equal(t,
			`sql_mode = CONCAT(@@session.sql_mode, ',NO_AUTO_VALUE_ON_ZERO,STRICT_ALL_TABLES')`,
			applier.generateSqlModeQuery(),
		)
	}
	{
		migrationContext.SkipStrictMode = true
		migrationContext.AllowZeroInDate = false
		require.Equal(t,
			`sql_mode = CONCAT(@@session.sql_mode, ',NO_AUTO_VALUE_ON_ZERO')`,
			applier.generateSqlModeQuery(),
		)
	}
	{
		migrationContext.SkipStrictMode = false
		migrationContext.AllowZeroInDate = true
		require.Equal(t,
			`sql_mode = REPLACE(REPLACE(CONCAT(@@session.sql_mode, ',NO_AUTO_VALUE_ON_ZERO,STRICT_ALL_TABLES'), 'NO_ZERO_IN_DATE', ''), 'NO_ZERO_DATE', '')`,
			applier.generateSqlModeQuery(),
		)
	}
	{
		migrationContext.SkipStrictMode = true
		migrationContext.AllowZeroInDate = true
		require.Equal(t,
			`sql_mode = REPLACE(REPLACE(CONCAT(@@session.sql_mode, ',NO_AUTO_VALUE_ON_ZERO'), 'NO_ZERO_IN_DATE', ''), 'NO_ZERO_DATE', '')`,
			applier.generateSqlModeQuery(),
		)
	}
}

func TestApplierUpdateModifiesUniqueKeyColumns(t *testing.T) {
	columns := sql.NewColumnList([]string{"id", "item_id", "item_text"})
	columnValues := sql.ToColumnValues([]interface{}{123456, 42, []uint8{116, 101, 115, 116}})

	migrationContext := base.NewMigrationContext()
	migrationContext.OriginalTableColumns = columns
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:    t.Name(),
		Columns: *columns,
	}

	applier := NewApplier(migrationContext)

	t.Run("unmodified", func(t *testing.T) {
		modifiedColumn, isModified := applier.updateModifiesUniqueKeyColumns(&binlog.BinlogDMLEvent{
			DatabaseName:      "test",
			DML:               binlog.UpdateDML,
			NewColumnValues:   columnValues,
			WhereColumnValues: columnValues,
		}, migrationContext.UniqueKey, migrationContext.OriginalTableColumns)
		require.Equal(t, "", modifiedColumn)
		require.False(t, isModified)
	})

	t.Run("modified", func(t *testing.T) {
		modifiedColumn, isModified := applier.updateModifiesUniqueKeyColumns(&binlog.BinlogDMLEvent{
			DatabaseName:      "test",
			DML:               binlog.UpdateDML,
			NewColumnValues:   sql.ToColumnValues([]interface{}{123456, 24}),
			WhereColumnValues: columnValues,
		}, migrationContext.UniqueKey, migrationContext.OriginalTableColumns)
		require.Equal(t, "item_id", modifiedColumn)
		require.True(t, isModified)
	})
}

func TestApplierBuildDMLEventQuery(t *testing.T) {
	columns := sql.NewColumnList([]string{"id", "item_id"})
	columnValues := sql.ToColumnValues([]interface{}{123456, 42})

	migrationContext := base.NewMigrationContext()
	migrationContext.DatabaseName = "test"
	migrationContext.OriginalTableName = "test"
	migrationContext.OriginalTableColumns = columns
	migrationContext.SharedColumns = columns
	migrationContext.MappedSharedColumns = columns
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:    t.Name(),
		Columns: *columns,
	}

	applier := NewApplier(migrationContext)
	applier.prepareQueries()

	t.Run("delete", func(t *testing.T) {
		binlogEvent := &binlog.BinlogDMLEvent{
			DatabaseName:      "test",
			DML:               binlog.DeleteDML,
			WhereColumnValues: columnValues,
		}

		res := applier.buildDMLEventQuery(binlogEvent)
		require.Len(t, res, 1)
		require.NoError(t, res[0].err)
		require.Equal(t, `delete /* gh-ost `+"`test`.`_test_gho`"+` */
		from
			`+"`test`.`_test_gho`"+`
		where
			((`+"`id`"+` = ?) and (`+"`item_id`"+` = ?))`,
			strings.TrimSpace(res[0].query))
		require.Len(t, res[0].args, 2)
		require.Equal(t, 123456, res[0].args[0])
		require.Equal(t, 42, res[0].args[1])
	})

	t.Run("insert", func(t *testing.T) {
		binlogEvent := &binlog.BinlogDMLEvent{
			DatabaseName:    "test",
			DML:             binlog.InsertDML,
			NewColumnValues: columnValues,
		}
		res := applier.buildDMLEventQuery(binlogEvent)
		require.Len(t, res, 1)
		require.NoError(t, res[0].err)
		require.Equal(t,
			`insert /* gh-ost `+"`test`.`_test_gho`"+` */ ignore
		into
			`+"`test`.`_test_gho`"+`
			`+"(`id`, `item_id`)"+`
		values
			(?, ?)`,
			strings.TrimSpace(res[0].query))
		require.Len(t, res[0].args, 2)
		require.Equal(t, 123456, res[0].args[0])
		require.Equal(t, 42, res[0].args[1])
	})

	t.Run("update", func(t *testing.T) {
		binlogEvent := &binlog.BinlogDMLEvent{
			DatabaseName:      "test",
			DML:               binlog.UpdateDML,
			NewColumnValues:   columnValues,
			WhereColumnValues: columnValues,
		}
		res := applier.buildDMLEventQuery(binlogEvent)
		require.Len(t, res, 1)
		require.NoError(t, res[0].err)
		require.Equal(t,
			`update /* gh-ost `+"`test`.`_test_gho`"+` */
			`+"`test`.`_test_gho`"+`
		set
			`+"`id`"+`=?, `+"`item_id`"+`=?
		where
			((`+"`id`"+` = ?) and (`+"`item_id`"+` = ?))`,
			strings.TrimSpace(res[0].query))
		require.Len(t, res[0].args, 4)
		require.Equal(t, 123456, res[0].args[0])
		require.Equal(t, 42, res[0].args[1])
		require.Equal(t, 123456, res[0].args[2])
		require.Equal(t, 42, res[0].args[3])
	})
}

func TestApplierInstantDDL(t *testing.T) {
	migrationContext := base.NewMigrationContext()
	migrationContext.DatabaseName = "test"
	migrationContext.SkipPortValidation = true
	migrationContext.OriginalTableName = "mytable"
	migrationContext.AlterStatementOptions = "ADD INDEX (foo)"
	applier := NewApplier(migrationContext)

	t.Run("instantDDLstmt", func(t *testing.T) {
		stmt := applier.generateInstantDDLQuery()
		require.Equal(t, "ALTER /* gh-ost */ TABLE `test`.`mytable` ADD INDEX (foo), ALGORITHM=INSTANT", stmt)
	})
}

func TestRetryOnLockWaitTimeout(t *testing.T) {
	oldRetrySleepFn := RetrySleepFn
	defer func() { RetrySleepFn = oldRetrySleepFn }()
	RetrySleepFn = func(d time.Duration) {} // no-op for tests

	logger := base.NewMigrationContext().Log

	lockWaitTimeoutErr := &drivermysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded"}
	nonRetryableErr := &drivermysql.MySQLError{Number: 1845, Message: "ALGORITHM=INSTANT is not supported"}

	t.Run("success on first attempt", func(t *testing.T) {
		calls := 0
		err := retryOnLockWaitTimeout(func() error {
			calls++
			return nil
		}, int64(5), logger)
		require.NoError(t, err)
		require.Equal(t, 1, calls)
	})

	t.Run("retry on lock wait timeout then succeed", func(t *testing.T) {
		calls := 0
		err := retryOnLockWaitTimeout(func() error {
			calls++
			if calls < 3 {
				return lockWaitTimeoutErr
			}
			return nil
		}, int64(5), logger)
		require.NoError(t, err)
		require.Equal(t, 3, calls)
	})

	t.Run("non-retryable error returns immediately", func(t *testing.T) {
		calls := 0
		err := retryOnLockWaitTimeout(func() error {
			calls++
			return nonRetryableErr
		}, int64(5), logger)
		require.ErrorIs(t, err, nonRetryableErr)
		require.Equal(t, 1, calls)
	})

	t.Run("non-mysql error returns immediately", func(t *testing.T) {
		calls := 0
		genericErr := errors.New("connection refused")
		err := retryOnLockWaitTimeout(func() error {
			calls++
			return genericErr
		}, int64(5), logger)
		require.ErrorIs(t, err, genericErr)
		require.Equal(t, 1, calls)
	})

	t.Run("exhausts all retries", func(t *testing.T) {
		calls := 0
		err := retryOnLockWaitTimeout(func() error {
			calls++
			return lockWaitTimeoutErr
		}, int64(5), logger)
		require.ErrorIs(t, err, lockWaitTimeoutErr)
		require.Equal(t, 5, calls)
	})
}

func TestClassifyAnalyzeTableResult(t *testing.T) {
	tests := []struct {
		name string
		rows []analyzeTableResultRow
		// errContains is the substring the refusal error must carry; empty means expect success.
		// Asserting the substring proves which branch refused and that the underlying cause
		// propagates to the operator, rather than accepting any error.
		errContains string
	}{
		{
			name: "status OK passes",
			rows: []analyzeTableResultRow{{msgType: "status", msgText: "OK"}},
		},
		{
			// gh-ost lowercases Msg_type and folds Msg_text, so a differently-cased OK still passes.
			name: "status OK is matched case-insensitively",
			rows: []analyzeTableResultRow{{msgType: "Status", msgText: "ok"}},
		},
		{
			// The fail-open the PR fixes: MySQL reports a table-level failure as an Error row while
			// the statement succeeds at the protocol level. An error row must refuse cut-over.
			name:        "error row refuses cut-over",
			rows:        []analyzeTableResultRow{{msgType: "Error", msgText: "Table 'test._testing_gho' doesn't exist"}},
			errContains: "doesn't exist",
		},
		{
			// An error row must refuse even when a status-OK row is also present — this is the case
			// that exercises the error-row clause independently of the missing-status-OK clause.
			name: "error row refuses even alongside status OK",
			rows: []analyzeTableResultRow{
				{msgType: "Error", msgText: "Incorrect key file for table"},
				{msgType: "status", msgText: "OK"},
			},
			errContains: "Incorrect key file",
		},
		{
			// All rows are scanned: a status-OK row must not short-circuit a later error row.
			name: "status OK before a later error row still refuses",
			rows: []analyzeTableResultRow{
				{msgType: "status", msgText: "OK"},
				{msgType: "Error", msgText: "late corruption error"},
			},
			errContains: "late corruption error",
		},
		{
			name:        "status row that is not OK refuses cut-over",
			rows:        []analyzeTableResultRow{{msgType: "status", msgText: "Operation failed"}},
			errContains: "did not report status OK",
		},
		{
			name:        "empty result refuses cut-over (fail-closed)",
			rows:        nil,
			errContains: "did not report status OK",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := classifyAnalyzeTableResult("_testing_gho", tc.rows)
			if tc.errContains == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.errContains)
			}
		})
	}
}

type ApplierTestSuite struct {
	suite.Suite

	mysqlContainer testcontainers.Container
	db             *gosql.DB
	otherDB        *gosql.DB
}

func (suite *ApplierTestSuite) SetupSuite() {
	ctx := context.Background()
	mysqlContainer, err := testmysql.Run(ctx,
		testMysqlContainerImage,
		testmysql.WithDatabase(testMysqlDatabase),
		testmysql.WithUsername(testMysqlUser),
		testmysql.WithPassword(testMysqlPass),
		testmysql.WithConfigFile("my.cnf.test"),
	)
	suite.Require().NoError(err)

	suite.mysqlContainer = mysqlContainer

	dsn, err := mysqlContainer.ConnectionString(ctx)
	suite.Require().NoError(err)

	db, err := gosql.Open("mysql", dsn)
	suite.Require().NoError(err)
	suite.db = db

	containerHost, err := mysqlContainer.Host(ctx)
	suite.Require().NoError(err)
	containerPort, err := mysqlContainer.MappedPort(ctx, "3306/tcp")
	suite.Require().NoError(err)

	// Second database & connection for move-tables tests:
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s", testMysqlDatabaseOther))
	suite.Require().NoError(err)
	otherConf := drivermysql.NewConfig()
	otherConf.DBName = testMysqlDatabaseOther
	otherConf.User = testMysqlUser
	otherConf.Passwd = testMysqlPass
	otherConf.Net = "tcp"
	otherConf.Addr = net.JoinHostPort(containerHost, containerPort.Port())
	otherDB, err := gosql.Open("mysql", otherConf.FormatDSN())
	suite.Require().NoError(err)
	suite.otherDB = otherDB
}

func (suite *ApplierTestSuite) TearDownSuite() {
	suite.Assert().NoError(suite.db.Close())
	suite.Assert().NoError(suite.otherDB.Close())
	suite.Assert().NoError(testcontainers.TerminateContainer(suite.mysqlContainer))
}

func (suite *ApplierTestSuite) SetupTest() {
	ctx := context.Background()
	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s", testMysqlDatabase))
	suite.Require().NoError(err)
}

func (suite *ApplierTestSuite) TearDownTest() {
	ctx := context.Background()

	_, err := suite.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+getTestTableName())
	suite.Require().NoError(err)
	_, err = suite.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+getTestGhostTableName())
	suite.Require().NoError(err)
	_, err = suite.otherDB.ExecContext(ctx, "DROP TABLE IF EXISTS "+getTestOtherTableName())
	suite.Require().NoError(err)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS `%s`.`_%s_ghc`", testMysqlDatabase, testMysqlTableName))
	suite.Require().NoError(err)
}

func (suite *ApplierTestSuite) TestInitDBConnections() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	mysqlVersion, _ := strings.CutPrefix(testMysqlContainerImage, "mysql:")
	suite.Require().Equal(mysqlVersion, migrationContext.ApplierMySQLVersion)
	suite.Require().Equal(int64(28800), migrationContext.ApplierWaitTimeout)
	suite.Require().Equal("+00:00", migrationContext.ApplierTimeZone)

	suite.Require().Equal(sql.NewColumnList([]string{"id", "item_id"}), migrationContext.OriginalTableColumnsOnApplier)
}

func (suite *ApplierTestSuite) TestInitiateApplierMoveTablesMode_NoGhostOrChangelogTable() {
	ctx := context.Background()

	var err error
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.MoveTables.TableNames = []string{testMysqlTableName}
	migrationContext.MoveTables.TargetDatabase = testMysqlDatabaseOther
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.MoveTables.ConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "item_id"})

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// In move-tables mode, no ghost or changelog table should exist.
	// InitDBConnections() should succeed without them.
	suite.Require().False(applier.tableExists("_testing_gho"), "ghost table should not exist in move-tables mode")
	suite.Require().False(applier.tableExists("_testing_ghc"), "changelog table should not exist in move-tables mode")

	// In move-tables mode, OriginalTableColumnsOnApplier is unused and intentionally never populated
	suite.Require().Nil(migrationContext.OriginalTableColumnsOnApplier)
}

func (suite *ApplierTestSuite) TestMoveTablesCheckpointCreationFailurePreservesExistingTable() {
	ctx := context.Background()
	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.Checkpoint = true
	migrationContext.MoveTables.TableNames = []string{"checkpoint_init_target"}
	migrationContext.MoveTables.TargetDatabase = testMysqlDatabaseOther
	migrationContext.MoveTables.ConnectionConfig = connectionConfig
	migrationContext.MoveTables.SourcePrimaryConnectionConfig = connectionConfig
	migrationContext.ApplierConnectionConfig = connectionConfig
	suite.Require().NoError(migrationContext.SetConnectionConfig("innodb"))
	migrationContext.InitMoveTableContainers()

	checkpointTable := fmt.Sprintf("%s.%s", sql.EscapeName(testMysqlDatabaseOther),
		sql.EscapeName(migrationContext.GetCheckpointTableName()))
	_, err = suite.otherDB.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (sentinel INT)", checkpointTable))
	suite.Require().NoError(err)
	defer func() {
		_, err := suite.otherDB.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", checkpointTable))
		suite.Require().NoError(err)
	}()
	_, err = suite.otherDB.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s VALUES (42)", checkpointTable))
	suite.Require().NoError(err)

	migrator := NewMigrator(migrationContext, "test")
	err = migrator.initiateApplier()
	if migrator.applier != nil {
		defer migrator.applier.Teardown()
	}
	suite.Require().ErrorContains(err, "unable to create move-tables checkpoint table")
	var mysqlErr *drivermysql.MySQLError
	suite.Require().ErrorAs(err, &mysqlErr)
	suite.Require().Equal(uint16(1050), mysqlErr.Number)

	var sentinel int
	suite.Require().NoError(suite.otherDB.QueryRowContext(ctx, fmt.Sprintf("SELECT sentinel FROM %s", checkpointTable)).Scan(&sentinel))
	suite.Require().Equal(42, sentinel)
	exists, err := migrator.applier.targetTableExists("checkpoint_init_target")
	suite.Require().NoError(err)
	suite.Require().False(exists)
}

func (suite *ApplierTestSuite) TestApplyDMLEventQueries() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:    "primary_key",
		Columns: *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{123456, 42}),
		},
	}
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().NoError(err)

	// Check that the row was inserted
	rows, err := suite.db.Query("SELECT * FROM " + getTestGhostTableName())
	suite.Require().NoError(err)
	defer rows.Close()

	var count, id, item_id int
	for rows.Next() {
		err = rows.Scan(&id, &item_id)
		suite.Require().NoError(err)
		count += 1
	}
	suite.Require().NoError(rows.Err())

	suite.Require().Equal(1, count)
	suite.Require().Equal(123456, id)
	suite.Require().Equal(42, item_id)

	suite.Require().Equal(int64(1), migrationContext.TotalDMLEventsApplied)
	suite.Require().Equal(int64(0), migrationContext.RowsDeltaEstimate)
}

// finalCleanup() requires a fully wired migrator to call directly.
// This test verifies the IsMoveTablesMode() predicate that gates the early return.
// Full behavioral coverage relies on the suite: no ghost/changelog tables are
// created (Test #1), and WriteChangelog is a no-op (Test #2).
func (suite *ApplierTestSuite) TestFinalCleanupMoveTablesMode_SkipsDrops() {
	migrationContext := newTestMigrationContext()
	migrationContext.MoveTables.TableNames = []string{testMysqlTableName}
	migrationContext.MoveTables.TargetDatabase = testMysqlDatabaseOther

	suite.Require().True(migrationContext.IsMoveTablesMode())
}

// initiateStreaming() requires a binlog-capable MySQL connection to call directly.
// This test verifies IsMoveTablesMode() and that no changelog table is referenced
// in move-tables mode: no `_ghc` table exists on the source or target
// database. A new streamer always starts with zero listeners; the real proof that
// no changelog listener is registered comes from the full run not failing on a
// nonexistent _ghc table.
func (suite *ApplierTestSuite) TestInitiateStreamingMoveTablesMode_NoChangelogListener() {
	ctx := context.Background()
	migrationContext := newTestMigrationContext()
	migrationContext.MoveTables.TableNames = []string{testMysqlTableName}
	migrationContext.MoveTables.TargetDatabase = testMysqlDatabaseOther

	suite.Require().True(migrationContext.IsMoveTablesMode())

	// In move-tables mode there is no changelog table. Verify none exists on
	// either the source or target database (LIKE '%\_ghc' matches a literal
	// trailing "_ghc").
	for _, schema := range []string{testMysqlDatabase, testMysqlDatabaseOther} {
		var count int
		err := suite.db.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name LIKE '%\_ghc'`,
			schema,
		).Scan(&count)
		suite.Require().NoError(err)
		suite.Require().Equal(0, count, "no changelog (_ghc) table should exist in move-tables mode in schema %s", schema)
	}

	streamer := NewEventsStreamer(migrationContext)
	suite.Require().Empty(streamer.listeners, "new streamer should have no listeners")
}

// initiateApplier() requires a full migrator to call directly.
// This test verifies the IsMoveTablesMode() predicate that gates InitiateHeartbeat().
// Even if heartbeat ran, TestWriteChangelogNoOpInMoveTablesMode proves WriteChangelog
// is a no-op, so no SQL would execute against a nonexistent changelog table.
//
// A stronger test would instrument InitiateHeartbeat() (e.g., via a callback or
// channel) to assert the goroutine is never started. That requires test-infrastructure
// changes to the Applier.
func (suite *ApplierTestSuite) TestNoHeartbeatInMoveTablesMode() {
	migrationContext := newTestMigrationContext()
	migrationContext.MoveTables.TableNames = []string{testMysqlTableName}
	migrationContext.MoveTables.TargetDatabase = testMysqlDatabaseOther

	suite.Require().True(migrationContext.IsMoveTablesMode())
}

func (suite *ApplierTestSuite) TestValidateOrDropExistingTables() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "item_id"})

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	err = applier.ValidateOrDropExistingTables()
	suite.Require().NoError(err)
}

func (suite *ApplierTestSuite) TestValidateOrDropExistingTablesWithGhostTableExisting() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "item_id"})

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	err = applier.ValidateOrDropExistingTables()
	suite.Require().Error(err)
	suite.Require().EqualError(err, "table `_testing_gho` already exists. Panicking. Use --initially-drop-ghost-table to force dropping it, though I really prefer that you drop it or rename it away")
}

func (suite *ApplierTestSuite) TestValidateOrDropExistingTablesWithGhostTableExistingAndInitiallyDropGhostTableSet() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.InitiallyDropGhostTable = true

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	err = applier.ValidateOrDropExistingTables()
	suite.Require().NoError(err)

	// Check that the ghost table was dropped
	var tableName string
	err = suite.db.QueryRow(fmt.Sprintf("SHOW TABLES IN test LIKE '_%s_gho'", testMysqlTableName)).Scan(&tableName)
	suite.Require().Error(err)
	suite.Require().Equal(gosql.ErrNoRows, err)
}

func (suite *ApplierTestSuite) TestWriteChangelogNoOpInMoveTablesMode() {
	ctx := context.Background()

	var err error
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.MoveTables.TableNames = []string{testMysqlTableName}
	migrationContext.MoveTables.TargetDatabase = testMysqlDatabaseOther
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.MoveTables.ConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "item_id"})

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// WriteChangelog should be a no-op in move-tables mode.
	// No changelog table exists, so if it tried to execute, it would fail.
	hint, err := applier.WriteChangelog("heartbeat", "2026-06-05T00:00:00Z")
	suite.Require().NoError(err)
	suite.Require().Empty(hint)

	// Also verify state writes are no-ops
	hint, err = applier.WriteChangelogState("Migrated")
	suite.Require().NoError(err)
	suite.Require().Equal("", hint)
}

func (suite *ApplierTestSuite) TestAcquireMigrationLockSucceedsWhenFree() {
	ctx := context.Background()

	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	suite.Require().NoError(applier.InitDBConnections())
	suite.Require().NoError(applier.AcquireMigrationLock(ctx))
	suite.Require().NotNil(applier.migrationLockConn)
	suite.Require().Equal(buildMigrationLockName(testMysqlDatabase, testMysqlTableName), applier.migrationLockName)
}

func (suite *ApplierTestSuite) TestAcquireMigrationLockFailsWhenHeld() {
	ctx := context.Background()

	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContextA := newTestMigrationContext()
	migrationContextA.ApplierConnectionConfig = connectionConfig
	migrationContextA.SetConnectionConfig("innodb")

	applierA := NewApplier(migrationContextA)
	defer applierA.Teardown()
	suite.Require().NoError(applierA.InitDBConnections())
	suite.Require().NoError(applierA.AcquireMigrationLock(ctx))

	connectionConfigB, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContextB := newTestMigrationContext()
	migrationContextB.ApplierConnectionConfig = connectionConfigB
	migrationContextB.SetConnectionConfig("innodb")

	applierB := NewApplier(migrationContextB)
	defer applierB.Teardown()
	suite.Require().NoError(applierB.InitDBConnections())

	err = applierB.AcquireMigrationLock(ctx)
	suite.Require().Error(err)
	suite.Require().Contains(err.Error(), "already migrating")
	suite.Require().Nil(applierB.migrationLockConn)
}

func (suite *ApplierTestSuite) TestAcquireMigrationLockSurvivesShortWaitTimeout() {
	ctx := context.Background()

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	suite.Require().NoError(migrationContext.SetConnectionConfig("innodb"))

	var globalWaitTimeout int64
	suite.Require().NoError(suite.db.QueryRowContext(ctx, "SELECT @@global.wait_timeout").Scan(&globalWaitTimeout))
	_, err = suite.db.ExecContext(ctx, "SET GLOBAL wait_timeout = 1")
	suite.Require().NoError(err)
	defer func() {
		_, err := suite.db.ExecContext(ctx, fmt.Sprintf("SET GLOBAL wait_timeout = %d", globalWaitTimeout))
		suite.Assert().NoError(err)
	}()

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.AcquireMigrationLock(ctx))
	defer applier.releaseMigrationLock()

	var lockConnectionID int64
	suite.Require().NoError(applier.migrationLockConn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&lockConnectionID))

	// Idle past the global wait_timeout, but well short of the first keepalive ping.
	time.Sleep(3 * time.Second)

	// A failed ping is what makes the keepalive abort the migration.
	suite.Require().NoError(applier.pingMigrationLockConn(ctx))

	// The original session must still hold the lock, or a second gh-ost could start.
	var holderID gosql.NullInt64
	suite.Require().NoError(suite.db.QueryRowContext(ctx, "SELECT IS_USED_LOCK(?)", applier.migrationLockName).Scan(&holderID))
	suite.Require().Equal(gosql.NullInt64{Int64: lockConnectionID, Valid: true}, holderID)
}

func (suite *ApplierTestSuite) TestMoveTablesLock() {
	ctx := context.Background()
	config, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)
	config.TransactionIsolation = "REPEATABLE-READ"
	newMove := func(source, target string, tables ...string) *Applier {
		mc := newTestMigrationContext()
		mc.DatabaseName = source
		mc.MoveTables.TargetDatabase = target
		mc.MoveTables.TableNames = tables
		mc.MoveTables.SourcePrimaryConnectionConfig = config
		mc.MoveTables.ConnectionConfig = config
		return NewApplier(mc)
	}

	suite.Run("source contention and resume", func() {
		first := newMove(testMysqlDatabase, testMysqlDatabaseOther, "b")
		suite.Require().NoError(first.AcquireMigrationLock(ctx))
		suite.T().Cleanup(first.releaseMigrationLock)
		for _, other := range []*Applier{
			newMove(testMysqlDatabase, testMysqlDatabaseOther, "a", "b"),
			newMove(testMysqlDatabaseOther, testMysqlDatabase, "c"),
		} {
			suite.T().Cleanup(other.releaseMigrationLock)
			err := other.AcquireMigrationLock(ctx)
			suite.Require().ErrorContains(err, moveTablesSourceLockName+" held by connection")
		}

		mc := newTestMigrationContext()
		mc.Checkpoint, mc.Resume = true, true
		mc.InspectorConnectionConfig, mc.ApplierConnectionConfig = config, config
		mc.AssumeMasterHostname = fmt.Sprintf("%s:%d", config.Key.Hostname, config.Key.Port)
		mc.MoveTables.TableNames = []string{"resume_locked"}
		mc.MoveTables.TargetDatabase = testMysqlDatabaseOther
		mc.MoveTables.ConnectionConfig = config
		var calls []string
		mc.Hooks = &recordingHooks{name: "test", calls: &calls}
		suite.Require().NoError(mc.SetConnectionConfig("innodb"))
		//nolint:contextcheck // Lock teardown uses an independent timeout after migration cancellation.
		suite.Require().ErrorContains(NewMigrator(mc, "test").MoveTables(), moveTablesSourceLockName+" held")
		suite.Require().Empty(calls)
	})

	suite.Run("different sources can share a target", func() {
		otherContainer, err := testmysql.Run(ctx,
			testMysqlContainerImage,
			testmysql.WithDatabase(testMysqlDatabase),
			testmysql.WithUsername(testMysqlUser),
			testmysql.WithPassword(testMysqlPass),
			testmysql.WithConfigFile("my.cnf.test"),
		)
		suite.Require().NoError(err)
		suite.T().Cleanup(func() { suite.Assert().NoError(testcontainers.TerminateContainer(otherContainer)) })
		otherConfig, err := getTestConnectionConfig(ctx, otherContainer)
		suite.Require().NoError(err)
		otherConfig.TransactionIsolation = "REPEATABLE-READ"

		first := newMove(testMysqlDatabase, testMysqlDatabaseOther, "a")
		second := newMove(testMysqlDatabase, testMysqlDatabaseOther, "a")
		second.migrationContext.MoveTables.SourcePrimaryConnectionConfig = otherConfig
		suite.Require().NoError(first.AcquireMigrationLock(ctx))
		suite.T().Cleanup(first.releaseMigrationLock)
		suite.Require().NoError(second.AcquireMigrationLock(ctx))
		suite.T().Cleanup(second.releaseMigrationLock)
	})

	suite.Run("standard migrations remain allowed", func() {
		move := newMove(testMysqlDatabase, testMysqlDatabaseOther, testMysqlTableName)
		suite.Require().NoError(move.AcquireMigrationLock(ctx))
		suite.T().Cleanup(move.releaseMigrationLock)
		for _, database := range []string{testMysqlDatabase, testMysqlDatabaseOther} {
			mc := newTestMigrationContext()
			mc.DatabaseName, mc.ApplierConnectionConfig = database, config
			standard := NewApplier(mc)
			suite.Require().NoError(standard.AcquireMigrationLock(ctx))
			suite.T().Cleanup(standard.releaseMigrationLock)
		}
	})
}

func (suite *ApplierTestSuite) TestMoveTablesLockKeepaliveReportsLostConnection() {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	config, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)
	config.TransactionIsolation = "REPEATABLE-READ"
	mc := newTestMigrationContext()
	mc.MoveTables.TableNames = []string{"keepalive"}
	mc.MoveTables.TargetDatabase = testMysqlDatabaseOther
	mc.MoveTables.SourcePrimaryConnectionConfig, mc.MoveTables.ConnectionConfig = config, config
	applier := NewApplier(mc)
	suite.Require().NoError(applier.AcquireMigrationLock(ctx))
	defer applier.releaseMigrationLock()

	var id int64
	suite.Require().NoError(applier.migrationLockConn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id))
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("KILL CONNECTION %d", id))
	suite.Require().NoError(err)
	select {
	case err := <-mc.PanicAbort:
		suite.Require().ErrorContains(err, "migration lock "+moveTablesSourceLockName+" connection lost")
	case <-ctx.Done():
		suite.T().Fatal("keepalive did not report the lost lock connection")
	}
}

func TestMoveTablesLockRequiresConnectionConfig(t *testing.T) {
	mc := newTestMigrationContext()
	mc.MoveTables.TableNames = []string{"t"}
	require.ErrorContains(t, NewApplier(mc).AcquireMigrationLock(context.Background()), "move-tables source connection is not configured")
}

func TestBuildMigrationLockName(t *testing.T) {
	t.Run("short name is returned verbatim", func(t *testing.T) {
		name := buildMigrationLockName("mydb", "mytable")
		require.Equal(t, "gh-ost::mydb.mytable", name)
		require.LessOrEqual(t, len(name), 64)
	})

	t.Run("long name is hashed and within MySQL limit", func(t *testing.T) {
		longDB := strings.Repeat("d", 40)
		longTable := strings.Repeat("t", 40)
		name := buildMigrationLockName(longDB, longTable)
		require.LessOrEqual(t, len(name), 64)
		require.True(t, strings.HasPrefix(name, "gh-ost::"))
		// deterministic
		require.Equal(t, name, buildMigrationLockName(longDB, longTable))
		// distinct inputs produce distinct hashes
		require.NotEqual(t, name, buildMigrationLockName(longDB, longTable+"x"))
	})
}

func (suite *ApplierTestSuite) TestCreateGhostTable() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "item_id"})

	migrationContext.InitiallyDropGhostTable = true

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	err = applier.CreateGhostTable()
	suite.Require().NoError(err)

	// Check that the ghost table was created
	var tableName string
	err = suite.db.QueryRow("SHOW TABLES IN test LIKE '_testing_gho'").Scan(&tableName)
	suite.Require().NoError(err)
	suite.Require().Equal("_testing_gho", tableName)

	// Check that the ghost table has the same columns as the original table
	var createDDL string
	err = suite.db.QueryRow(fmt.Sprintf("SHOW CREATE TABLE %s", getTestGhostTableName())).Scan(&tableName, &createDDL)
	suite.Require().NoError(err)
	suite.Require().Equal("CREATE TABLE `_testing_gho` (\n  `id` int DEFAULT NULL,\n  `item_id` int DEFAULT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci", createDDL)
}

func (suite *ApplierTestSuite) TestAnalyzeGhostTable() {
	ctx := context.Background()

	_, err := suite.db.ExecContext(ctx, "CREATE TABLE test.testing (id INT, item_id INT);")
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := base.NewMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.DatabaseName = "test"
	migrationContext.SkipPortValidation = true
	migrationContext.OriginalTableName = "testing"
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.InitiallyDropGhostTable = true

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	suite.Require().NoError(applier.InitDBConnections())
	suite.Require().NoError(applier.CreateGhostTable())

	// Happy path: ANALYZE on the freshly-created ghost table succeeds.
	suite.Require().NoError(applier.AnalyzeGhostTable())

	// Fail-closed regression: if the ghost table is gone at cut-over time, MySQL reports the missing
	// table as a Msg_type=Error result row while the statement itself succeeds at the protocol
	// level. A naive statement-error check would fail open and swap in a broken table; the
	// row-inspection guard must refuse instead. ErrorContains pins the refusal to that guard rather
	// than to any incidental error.
	_, err = suite.db.ExecContext(ctx, "DROP TABLE test._testing_gho")
	suite.Require().NoError(err)
	suite.Require().ErrorContains(applier.AnalyzeGhostTable(), "did not report status OK")

	// Statement-error path: a failure at the protocol level (here, a closed connection) rather than
	// a result row is refused through the distinct statement-error branch. This closes the applier's
	// connections, so the deferred Teardown above becomes a harmless second close.
	applier.Teardown()
	suite.Require().ErrorContains(applier.AnalyzeGhostTable(), "failed; refusing cut-over")
}

// TestCreateTargetTable_HappyPath verifies that a move-tables run targeting a
// clean target schema creates the migrated table with a SHOW CREATE TABLE
// output equivalent to the source's.
//
// It calls CreateTargetTable (not just IsMoveTablesMode()), asserts the table
// exists on the target database, verifies schema equivalence via SHOW CREATE TABLE,
// and confirms no table was accidentally created on the source.
func (suite *ApplierTestSuite) TestCreateTargetTable_HappyPath() {
	ctx := context.Background()

	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, name VARCHAR(64), updated_at DATETIME);", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.MoveTables.TableNames = []string{testMysqlTableName}
	migrationContext.MoveTables.TargetDatabase = testMysqlDatabaseOther
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.MoveTables.ConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "name", "updated_at"})

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	var dummy, sourceCreateDDL string
	err = suite.db.QueryRow(fmt.Sprintf("SHOW CREATE TABLE %s", getTestTableName())).Scan(&dummy, &sourceCreateDDL)
	suite.Require().NoError(err)

	var count int
	err = suite.otherDB.QueryRow(
		"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? AND table_name=?",
		testMysqlDatabaseOther, testMysqlTableName,
	).Scan(&count)
	suite.Require().NoError(err)
	suite.Require().Equal(0, count, "precondition: target table must not exist before CreateTargetTable")

	err = applier.CreateTargetTableForName(testMysqlTableName, sourceCreateDDL)
	suite.Require().NoError(err)

	var targetTableName, targetCreateDDL string
	err = suite.otherDB.QueryRow(fmt.Sprintf("SHOW CREATE TABLE `%s`.`%s`", testMysqlDatabaseOther, testMysqlTableName)).Scan(&targetTableName, &targetCreateDDL)
	suite.Require().NoError(err)
	suite.Require().Equal(testMysqlTableName, targetTableName)
	suite.Require().Equal(sourceCreateDDL, targetCreateDDL, "target table schema must be equivalent to source")

	err = suite.otherDB.QueryRow(
		"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? AND table_name=?",
		testMysqlDatabaseOther, testMysqlTableName,
	).Scan(&count)
	suite.Require().NoError(err)
	suite.Require().Equal(1, count, "target table must exist exactly once on the target database")
}

// TestCreateTargetTable_AbortsIfExists verifies that a move-tables run aborts
// before any data is copied if the target table already exists.
//
// It pre-creates the target table, then calls CreateTargetTable and asserts it
// returns a descriptive error (not just MySQL's raw ERROR 1050).
func (suite *ApplierTestSuite) TestCreateTargetTable_AbortsIfExists() {
	ctx := context.Background()

	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY);", getTestTableName()))
	suite.Require().NoError(err)

	_, err = suite.otherDB.ExecContext(ctx, fmt.Sprintf("CREATE TABLE `%s`.`%s` (id INT PRIMARY KEY);", testMysqlDatabaseOther, testMysqlTableName))
	suite.Require().NoError(err)

	var count int
	err = suite.otherDB.QueryRow(
		"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? AND table_name=?",
		testMysqlDatabaseOther, testMysqlTableName,
	).Scan(&count)
	suite.Require().NoError(err)
	suite.Require().Equal(1, count, "precondition: target table must exist before CreateTargetTable")

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.MoveTables.TableNames = []string{testMysqlTableName}
	migrationContext.MoveTables.TargetDatabase = testMysqlDatabaseOther
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.MoveTables.ConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id"})

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	var dummy, sourceCreateDDL string
	err = suite.db.QueryRow(fmt.Sprintf("SHOW CREATE TABLE %s", getTestTableName())).Scan(&dummy, &sourceCreateDDL)
	suite.Require().NoError(err)

	err = applier.CreateTargetTableForName(testMysqlTableName, sourceCreateDDL)
	suite.Require().Error(err, "CreateTargetTable must return an error when target table already exists")
	suite.Require().Contains(err.Error(), "already exists", "error message must mention 'already exists'")
	suite.Require().Contains(err.Error(), testMysqlTableName, "error message must name the table")
}

func (suite *ApplierTestSuite) TestPanicOnWarningsInApplyIterationInsertQuerySucceedsWithUniqueKeyWarningInsertedByDMLEvent() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT, UNIQUE KEY (item_id));", getTestTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT, UNIQUE KEY (item_id));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.PanicOnWarnings = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "item_id",
		NameInGhostTable: "item_id",
		Columns:          *sql.NewColumnList([]string{"item_id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, item_id) VALUES (123456, 42);", getTestTableName()))
	suite.Require().NoError(err)

	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{123456, 42}),
		},
	}
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().NoError(err)

	err = applier.CreateChangelogTable()
	suite.Require().NoError(err)
	err = applier.ReadMigrationRangeValues(nil)
	suite.Require().NoError(err)

	migrationContext.SetNextIterationRangeMinValues()
	hasFurtherRange, err := applier.CalculateNextIterationRangeEndValues(nil)

	suite.Require().NoError(err)
	suite.Require().True(hasFurtherRange)

	_, rowsAffected, _, err := applier.ApplyIterationInsertQuery()
	suite.Require().NoError(err)
	suite.Require().Equal(int64(0), rowsAffected)

	// Ensure Duplicate entry '42' for key '_testing_gho.item_id' is ignored correctly
	suite.Require().Empty(applier.migrationContext.MigrationLastInsertSQLWarnings)

	// Check that the row was inserted
	rows, err := suite.db.Query("SELECT * FROM " + getTestGhostTableName())
	suite.Require().NoError(err)
	defer rows.Close()

	var count, id, item_id int
	for rows.Next() {
		err = rows.Scan(&id, &item_id)
		suite.Require().NoError(err)
		count += 1
	}
	suite.Require().NoError(rows.Err())

	suite.Require().Equal(1, count)
	suite.Require().Equal(123456, id)
	suite.Require().Equal(42, item_id)

	suite.Require().
		Equal(int64(1), migrationContext.TotalDMLEventsApplied)
	suite.Require().
		Equal(int64(0), migrationContext.RowsDeltaEstimate)
}

func (suite *ApplierTestSuite) TestPanicOnWarningsInApplyIterationInsertQueryFailsWithTruncationWarning() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id int not null, name varchar(20), primary key(id))", getTestTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, name varchar(20), primary key(id));", getTestGhostTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, name) VALUES (1, 'this string is long')", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.AlterStatementOptions = "modify column name varchar(10)"
	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "name"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "name"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "name"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}
	applier := NewApplier(migrationContext)

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	err = applier.CreateChangelogTable()
	suite.Require().NoError(err)

	err = applier.ReadMigrationRangeValues(nil)
	suite.Require().NoError(err)

	err = applier.AlterGhost()
	suite.Require().NoError(err)

	migrationContext.SetNextIterationRangeMinValues()
	hasFurtherRange, err := applier.CalculateNextIterationRangeEndValues(nil)
	suite.Require().NoError(err)
	suite.Require().True(hasFurtherRange)

	_, rowsAffected, _, err := applier.ApplyIterationInsertQuery()
	suite.Equal(int64(1), rowsAffected)
	suite.Require().NoError(err)

	// Verify the warning was recorded and will cause the migrator to panic
	suite.Require().NotEmpty(applier.migrationContext.MigrationLastInsertSQLWarnings)
	suite.Require().Contains(applier.migrationContext.MigrationLastInsertSQLWarnings[0], "Warning: Data truncated for column 'name' at row 1")
}

func (suite *ApplierTestSuite) TestCreateChangelogTableStringColumnCollations() {
	ctx := context.Background()

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	suite.Require().NoError(applier.InitDBConnections())
	suite.Require().NoError(applier.CreateChangelogTable())

	for _, column := range []string{"hint", "value"} {
		var collation string
		err = suite.db.QueryRowContext(ctx,
			"SELECT collation_name FROM information_schema.columns WHERE table_schema = ? AND table_name = ? AND column_name = ?",
			testMysqlDatabase, migrationContext.GetChangelogTableName(), column,
		).Scan(&collation)
		suite.Require().NoError(err)
		suite.Require().Equal("latin1_bin", collation)
	}
}

func (suite *ApplierTestSuite) TestWriteCheckpoint() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id int not null, id2 char(4) CHARACTER SET utf8mb4, primary key(id, id2))", getTestTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, id2 char(4) CHARACTER SET utf8mb4, name varchar(20), primary key(id, id2));", getTestGhostTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, id2) VALUES (?,?), (?,?), (?,?)", getTestTableName()), 411, "君子懷德", 411, "小人懷土", 212, "君子不器")
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.InspectorConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.AlterStatementOptions = "add column name varchar(20)"
	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "id2"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "id2"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "id2"})
	migrationContext.Checkpoint = true
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id", "id2"}),
	}

	inspector := NewInspector(migrationContext)
	suite.Require().NoError(inspector.InitDBConnections())

	err = inspector.applyColumnTypes(testMysqlDatabase, testMysqlTableName, &migrationContext.UniqueKey.Columns)
	suite.Require().NoError(err)

	applier := NewApplier(migrationContext)

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	err = applier.CreateChangelogTable()
	suite.Require().NoError(err)

	err = applier.CreateCheckpointTable()
	suite.Require().NoError(err)

	err = applier.prepareQueries()
	suite.Require().NoError(err)

	err = applier.ReadMigrationRangeValues(nil)
	suite.Require().NoError(err)

	// checkpoint table is empty
	_, err = applier.ReadLastCheckpoint()
	suite.Require().ErrorIs(err, ErrNoCheckpointFound)

	// write a checkpoint and read it back
	coords := mysql.NewFileBinlogCoordinates("mysql-bin.000003", int64(219202907))

	chk := &Checkpoint{
		LastTrxCoords:     coords,
		IterationRangeMin: applier.migrationContext.MigrationRangeMinValues,
		IterationRangeMax: applier.migrationContext.MigrationRangeMaxValues,
		Iteration:         2,
		RowsCopied:        100000,
		DMLApplied:        200000,
		IsCutover:         true,
	}
	id, err := applier.WriteCheckpoint(chk)
	suite.Require().NoError(err)
	suite.Require().Equal(int64(1), id)

	gotChk, err := applier.ReadLastCheckpoint()
	suite.Require().NoError(err)

	suite.Require().Equal(chk.Iteration, gotChk.Iteration)
	suite.Require().Equal(chk.LastTrxCoords.String(), gotChk.LastTrxCoords.String())
	suite.Require().Equal(chk.IterationRangeMin.String(), gotChk.IterationRangeMin.String())
	suite.Require().Equal(chk.IterationRangeMax.String(), gotChk.IterationRangeMax.String())
	suite.Require().Equal(chk.RowsCopied, gotChk.RowsCopied)
	suite.Require().Equal(chk.DMLApplied, gotChk.DMLApplied)
	suite.Require().Equal(chk.IsCutover, gotChk.IsCutover)
	suite.Require().False(gotChk.MoveTablesCutOverStarted)
	suite.Require().Nil(gotChk.MoveTablesCutOverDrainGTID)
}

func (suite *ApplierTestSuite) TestWriteCheckpointMoveTables() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id int not null, id2 char(4) CHARACTER SET utf8mb4, primary key(id, id2))", getTestTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, id2) VALUES (?,?), (?,?), (?,?)", getTestTableName()), 411, "君子懷德", 411, "小人懷土", 212, "君子不器")
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.InspectorConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.UseGTIDs = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "id2"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "id2"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "id2"})
	migrationContext.Checkpoint = true
	migrationContext.MoveTables.TableNames = []string{testMysqlTableName}
	migrationContext.MoveTables.TargetDatabase = testMysqlDatabase
	migrationContext.MoveTables.ConnectionConfig = connectionConfig
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id", "id2"}),
	}

	// Populate the per-table container the move-tables checkpoint path operates on.
	migrationContext.InitMoveTableContainers()
	mt := migrationContext.GetMoveTable(testMysqlTableName)
	suite.Require().NotNil(mt)
	mt.OriginalTableColumns = migrationContext.OriginalTableColumns
	mt.SharedColumns = migrationContext.SharedColumns
	mt.MappedSharedColumns = migrationContext.MappedSharedColumns
	mt.UniqueKey = migrationContext.UniqueKey

	inspector := NewInspector(migrationContext)
	suite.Require().NoError(inspector.InitDBConnections())

	applier := NewApplier(migrationContext)

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	err = applier.CreateCheckpointTable()
	suite.Require().NoError(err)
	t := suite.T()
	t.Cleanup(func() { require.NoError(t, applier.DropCheckpointTable()) })

	err = applier.prepareQueries()
	suite.Require().NoError(err)

	err = applier.ReadMoveTableMigrationRangeValues(inspector.db, mt)
	suite.Require().NoError(err)

	coords, err := mysql.NewGTIDBinlogCoordinates(mysql.MySQLFlavor, "00000000-0000-0000-0000-000000000001:1-10")
	suite.Require().NoError(err)
	drainGTID, err := mysql.NewGTIDBinlogCoordinates(mysql.MySQLFlavor, "00000000-0000-0000-0000-000000000001:1-20")
	suite.Require().NoError(err)

	chk := &Checkpoint{
		TableName:                  testMysqlTableName,
		LastTrxCoords:              coords,
		IterationRangeMin:          mt.MigrationRangeMinValues,
		IterationRangeMax:          mt.MigrationRangeMaxValues,
		Iteration:                  3,
		RowsCopied:                 1000,
		DMLApplied:                 2000,
		IsCutover:                  false,
		MoveTablesCutOverStarted:   true,
		MoveTablesCutOverDrainGTID: drainGTID,
	}
	err = applier.WriteMoveTableCheckpoints([]*Checkpoint{chk})
	suite.Require().NoError(err)

	gotCheckpoints, err := applier.ReadMoveTableCheckpoints()
	suite.Require().NoError(err)
	gotChk := gotCheckpoints[testMysqlTableName]
	suite.Require().NotNil(gotChk)

	suite.Require().Equal(chk.Iteration, gotChk.Iteration)
	suite.Require().Equal(chk.LastTrxCoords.String(), gotChk.LastTrxCoords.String())
	// The fresh read yields typed values (e.g. int -> "212") while the checkpoint
	// round-trips them as []byte (-> hex "323132"). Both serialize identically and
	// are used identically as prepared-statement args on resume, so compare the
	// serialized (resumable) form rather than the typed String() rendering.
	suite.Require().Equal(serializeRangeValues(chk.IterationRangeMin), serializeRangeValues(gotChk.IterationRangeMin))
	suite.Require().Equal(serializeRangeValues(chk.IterationRangeMax), serializeRangeValues(gotChk.IterationRangeMax))
	suite.Require().Equal(chk.RowsCopied, gotChk.RowsCopied)
	suite.Require().Equal(chk.DMLApplied, gotChk.DMLApplied)
	suite.Require().Equal(chk.IsCutover, gotChk.IsCutover)
	suite.Require().True(gotChk.MoveTablesCutOverStarted)
	suite.Require().NotNil(gotChk.MoveTablesCutOverDrainGTID)
	suite.Require().Equal(drainGTID.String(), gotChk.MoveTablesCutOverDrainGTID.String())
}

func (suite *ApplierTestSuite) TestReadMoveTablesCutOverCheckpointIgnoresRowCopyCheckpoints() {
	ctx := context.Background()

	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id int not null primary key)", getTestTableName()))
	suite.Require().NoError(err)

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id) VALUES (1), (2), (3)", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.InspectorConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.Checkpoint = true
	migrationContext.MoveTables.TableNames = []string{testMysqlTableName}
	migrationContext.MoveTables.TargetDatabase = testMysqlDatabase
	migrationContext.MoveTables.ConnectionConfig = connectionConfig
	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}

	migrationContext.InitMoveTableContainers()
	mt := migrationContext.GetMoveTable(testMysqlTableName)
	suite.Require().NotNil(mt)
	mt.OriginalTableColumns = migrationContext.OriginalTableColumns
	mt.SharedColumns = migrationContext.SharedColumns
	mt.MappedSharedColumns = migrationContext.MappedSharedColumns
	mt.UniqueKey = migrationContext.UniqueKey

	inspector := NewInspector(migrationContext)
	suite.Require().NoError(inspector.InitDBConnections())

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.InitDBConnections())
	suite.Require().NoError(applier.CreateCheckpointTable())
	t := suite.T()
	t.Cleanup(func() { require.NoError(t, applier.DropCheckpointTable()) })
	suite.Require().NoError(applier.prepareQueries())
	suite.Require().NoError(applier.ReadMoveTableMigrationRangeValues(inspector.db, mt))

	coords := mysql.NewFileBinlogCoordinates("mysql-bin.000003", int64(1234))
	// A row-copy checkpoint: cutover has not started, so the cutover-resume read
	// must ignore it.
	chk := &Checkpoint{
		TableName:         testMysqlTableName,
		LastTrxCoords:     coords,
		IterationRangeMin: mt.MigrationRangeMinValues,
		IterationRangeMax: mt.MigrationRangeMaxValues,
		Iteration:         1,
		RowsCopied:        3,
		DMLApplied:        0,
	}
	err = applier.WriteMoveTableCheckpoints([]*Checkpoint{chk})
	suite.Require().NoError(err)

	_, err = applier.ReadMoveTablesCutOverCheckpoint()
	suite.Require().ErrorIs(err, ErrNoCheckpointFound)
}

func (suite *ApplierTestSuite) TestPanicOnWarningsWithDuplicateKeyOnNonMigrationIndex() {
	ctx := context.Background()

	var err error

	// Create table with id and email columns, where id is the primary key
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100));", getTestTableName()))
	suite.Require().NoError(err)

	// Create ghost table with same schema plus a new unique index on email
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), UNIQUE KEY email_unique (email));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.PanicOnWarnings = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Insert initial rows into ghost table (simulating bulk copy phase)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, email) VALUES (1, 'user1@example.com'), (2, 'user2@example.com'), (3, 'user3@example.com');", getTestGhostTableName()))
	suite.Require().NoError(err)

	// Simulate binlog event: try to insert a row with duplicate email
	// This should fail with a warning because the ghost table has a unique index on email
	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{4, "user2@example.com"}), // duplicate email
		},
	}

	// This should return an error when PanicOnWarnings is enabled
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().Error(err)
	suite.Require().Contains(err.Error(), "Duplicate entry")

	// Verify that the ghost table still has only the original 3 rows with correct data (no data loss)
	rows, err := suite.db.Query("SELECT id, email FROM " + getTestGhostTableName() + " ORDER BY id")
	suite.Require().NoError(err)
	defer rows.Close()

	var results []struct {
		id    int
		email string
	}
	for rows.Next() {
		var id int
		var email string
		err = rows.Scan(&id, &email)
		suite.Require().NoError(err)
		results = append(results, struct {
			id    int
			email string
		}{id, email})
	}
	suite.Require().NoError(rows.Err())

	// All 3 original rows should still be present with correct data
	suite.Require().Len(results, 3)
	suite.Require().Equal(1, results[0].id)
	suite.Require().Equal("user1@example.com", results[0].email)
	suite.Require().Equal(2, results[1].id)
	suite.Require().Equal("user2@example.com", results[1].email)
	suite.Require().Equal(3, results[2].id)
	suite.Require().Equal("user3@example.com", results[2].email)
}

func (suite *ApplierTestSuite) TestPanicOnWarningsWithDuplicateCompositeUniqueKey() {
	ctx := context.Background()

	var err error

	// Create table with id, email, and username columns
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), username VARCHAR(100));", getTestTableName()))
	suite.Require().NoError(err)

	// Create ghost table with same schema plus a composite unique index on (email, username)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), username VARCHAR(100), UNIQUE KEY email_username_unique (email, username));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.PanicOnWarnings = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "email", "username"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "email", "username"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "email", "username"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Insert initial rows into ghost table (simulating bulk copy phase)
	// alice@example.com + bob is ok due to composite unique index
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, email, username) VALUES (1, 'alice@example.com', 'alice'), (2, 'alice@example.com', 'bob'), (3, 'charlie@example.com', 'charlie');", getTestGhostTableName()))
	suite.Require().NoError(err)

	// Simulate binlog event: try to insert a row with duplicate composite key (email + username)
	// This should fail with a warning because the ghost table has a composite unique index
	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{4, "alice@example.com", "alice"}), // duplicate (email, username)
		},
	}

	// This should return an error when PanicOnWarnings is enabled
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().Error(err)
	suite.Require().Contains(err.Error(), "Duplicate entry")

	// Verify that the ghost table still has only the original 3 rows with correct data (no data loss)
	rows, err := suite.db.Query("SELECT id, email, username FROM " + getTestGhostTableName() + " ORDER BY id")
	suite.Require().NoError(err)
	defer rows.Close()

	var results []struct {
		id       int
		email    string
		username string
	}
	for rows.Next() {
		var id int
		var email string
		var username string
		err = rows.Scan(&id, &email, &username)
		suite.Require().NoError(err)
		results = append(results, struct {
			id       int
			email    string
			username string
		}{id, email, username})
	}
	suite.Require().NoError(rows.Err())

	// All 3 original rows should still be present with correct data
	suite.Require().Len(results, 3)
	suite.Require().Equal(1, results[0].id)
	suite.Require().Equal("alice@example.com", results[0].email)
	suite.Require().Equal("alice", results[0].username)
	suite.Require().Equal(2, results[1].id)
	suite.Require().Equal("alice@example.com", results[1].email)
	suite.Require().Equal("bob", results[1].username)
	suite.Require().Equal(3, results[2].id)
	suite.Require().Equal("charlie@example.com", results[2].email)
	suite.Require().Equal("charlie", results[2].username)
}

// TestUpdateModifyingUniqueKeyWithDuplicateOnOtherIndex tests the scenario where:
// 1. An UPDATE modifies the unique key (converted to DELETE+INSERT)
// 2. The INSERT would create a duplicate on a NON-migration unique index
// 3. Without warning detection: DELETE succeeds, INSERT IGNORE skips = DATA LOSS
// 4. With PanicOnWarnings: Warning detected, transaction rolled back, no data loss
// This test verifies that PanicOnWarnings correctly prevents the data loss scenario.
func (suite *ApplierTestSuite) TestUpdateModifyingUniqueKeyWithDuplicateOnOtherIndex() {
	ctx := context.Background()

	var err error

	// Create table with id (PRIMARY) and email (NO unique constraint yet)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100));", getTestTableName()))
	suite.Require().NoError(err)

	// Create ghost table with id (PRIMARY) AND email unique index (being added)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), UNIQUE KEY email_unique (email));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.PanicOnWarnings = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Setup: Insert initial rows into ghost table
	// Row 1: id=1, email='bob@example.com'
	// Row 2: id=2, email='charlie@example.com'
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, email) VALUES (1, 'bob@example.com'), (2, 'charlie@example.com');", getTestGhostTableName()))
	suite.Require().NoError(err)

	// Simulate binlog event: UPDATE that changes BOTH PRIMARY KEY and email
	// From: id=2, email='charlie@example.com'
	// To:   id=3, email='bob@example.com'  (duplicate email with id=1)
	// This will be converted to DELETE (id=2) + INSERT (id=3, 'bob@example.com')
	// With INSERT IGNORE, the INSERT will skip because email='bob@example.com' already exists in id=1
	// Result: id=2 deleted, id=3 never inserted = DATA LOSS
	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:      testMysqlDatabase,
			TableName:         testMysqlTableName,
			DML:               binlog.UpdateDML,
			NewColumnValues:   sql.ToColumnValues([]interface{}{3, "bob@example.com"}),     // new: id=3, email='bob@example.com'
			WhereColumnValues: sql.ToColumnValues([]interface{}{2, "charlie@example.com"}), // old: id=2, email='charlie@example.com'
		},
	}

	// First verify this would be converted to DELETE+INSERT
	buildResults := applier.buildDMLEventQuery(dmlEvents[0])
	suite.Require().Len(buildResults, 2, "UPDATE modifying unique key should be converted to DELETE+INSERT")

	// Apply the event - this should FAIL because INSERT will have duplicate email warning
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().Error(err, "Should fail when DELETE+INSERT causes duplicate on non-migration unique key")
	suite.Require().Contains(err.Error(), "Duplicate entry", "Error should mention duplicate entry")

	// Verify that BOTH rows still exist (transaction rolled back)
	rows, err := suite.db.Query("SELECT id, email FROM " + getTestGhostTableName() + " ORDER BY id")
	suite.Require().NoError(err)
	defer rows.Close()

	var count int
	var ids []int
	var emails []string
	for rows.Next() {
		var id int
		var email string
		err = rows.Scan(&id, &email)
		suite.Require().NoError(err)
		ids = append(ids, id)
		emails = append(emails, email)
		count++
	}
	suite.Require().NoError(rows.Err())

	// Transaction should have rolled back, so original 2 rows should still be there
	suite.Require().Equal(2, count, "Should still have 2 rows after failed transaction")
	suite.Require().Equal([]int{1, 2}, ids, "Should have original ids")
	suite.Require().Equal([]string{"bob@example.com", "charlie@example.com"}, emails)
}

// TestNormalUpdateWithPanicOnWarnings tests that normal UPDATEs (not modifying unique key) work correctly
func (suite *ApplierTestSuite) TestNormalUpdateWithPanicOnWarnings() {
	ctx := context.Background()

	var err error

	// Create table with id (PRIMARY) and email
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100));", getTestTableName()))
	suite.Require().NoError(err)

	// Create ghost table with same schema plus unique index on email
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), UNIQUE KEY email_unique (email));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.PanicOnWarnings = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Setup: Insert initial rows into ghost table
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, email) VALUES (1, 'alice@example.com'), (2, 'bob@example.com');", getTestGhostTableName()))
	suite.Require().NoError(err)

	// Simulate binlog event: Normal UPDATE that only changes email (not PRIMARY KEY)
	// This should use UPDATE query, not DELETE+INSERT
	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:      testMysqlDatabase,
			TableName:         testMysqlTableName,
			DML:               binlog.UpdateDML,
			NewColumnValues:   sql.ToColumnValues([]interface{}{2, "robert@example.com"}), // update email only
			WhereColumnValues: sql.ToColumnValues([]interface{}{2, "bob@example.com"}),
		},
	}

	// Verify this generates a single UPDATE query (not DELETE+INSERT)
	buildResults := applier.buildDMLEventQuery(dmlEvents[0])
	suite.Require().Len(buildResults, 1, "Normal UPDATE should generate single UPDATE query")

	// Apply the event - should succeed
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().NoError(err)

	// Verify the update was applied correctly
	rows, err := suite.db.Query("SELECT id, email FROM " + getTestGhostTableName() + " WHERE id = 2")
	suite.Require().NoError(err)
	defer rows.Close()

	var id int
	var email string
	suite.Require().True(rows.Next(), "Should find updated row")
	err = rows.Scan(&id, &email)
	suite.Require().NoError(err)
	suite.Require().Equal(2, id)
	suite.Require().Equal("robert@example.com", email)
	suite.Require().False(rows.Next(), "Should only have one row")
	suite.Require().NoError(rows.Err())
}

// TestDuplicateOnMigrationKeyAllowedInBinlogReplay tests the positive case where
// a duplicate on the migration unique key during binlog replay is expected and should be allowed
func (suite *ApplierTestSuite) TestDuplicateOnMigrationKeyAllowedInBinlogReplay() {
	ctx := context.Background()

	var err error

	// Create table with id and email columns, where id is the primary key
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100));", getTestTableName()))
	suite.Require().NoError(err)

	// Create ghost table with same schema plus a new unique index on email
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), UNIQUE KEY email_unique (email));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.PanicOnWarnings = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Insert initial rows into ghost table (simulating bulk copy phase)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, email) VALUES (1, 'alice@example.com'), (2, 'bob@example.com');", getTestGhostTableName()))
	suite.Require().NoError(err)

	// Simulate binlog event: try to insert the same row again (duplicate on PRIMARY KEY - the migration key)
	// This is expected during binlog replay when a row was already copied during bulk copy
	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{1, "alice@example.com"}), // duplicate PRIMARY KEY
		},
	}

	// This should succeed - duplicate on migration unique key is expected and should be filtered out
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().NoError(err)

	// Verify that the ghost table still has only the original 2 rows with correct data
	rows, err := suite.db.Query("SELECT id, email FROM " + getTestGhostTableName() + " ORDER BY id")
	suite.Require().NoError(err)
	defer rows.Close()

	var results []struct {
		id    int
		email string
	}
	for rows.Next() {
		var id int
		var email string
		err = rows.Scan(&id, &email)
		suite.Require().NoError(err)
		results = append(results, struct {
			id    int
			email string
		}{id, email})
	}
	suite.Require().NoError(rows.Err())

	// Should still have exactly 2 rows with correct data
	suite.Require().Len(results, 2)
	suite.Require().Equal(1, results[0].id)
	suite.Require().Equal("alice@example.com", results[0].email)
	suite.Require().Equal(2, results[1].id)
	suite.Require().Equal("bob@example.com", results[1].email)
}

// TestRegexMetacharactersInIndexName tests that index names with regex metacharacters
// are properly escaped. We test with a plus sign in the index name, which without
// QuoteMeta would be treated as a regex quantifier (one or more of 'x' in this case).
// This test verifies the pattern matches ONLY the exact index name, not a regex pattern.
func (suite *ApplierTestSuite) TestRegexMetacharactersInIndexName() {
	ctx := context.Background()

	var err error

	// Create tables with an index name containing a plus sign
	// Without QuoteMeta, "idx+email" would be treated as a regex pattern where + is a quantifier
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), UNIQUE KEY `idx+email` (email));", getTestTableName()))
	suite.Require().NoError(err)

	// MySQL allows + in index names when quoted
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), UNIQUE KEY `idx+email` (email));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.PanicOnWarnings = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "idx+email",
		NameInGhostTable: "idx+email",
		Columns:          *sql.NewColumnList([]string{"email"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Insert initial rows
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, email) VALUES (1, 'alice@example.com'), (2, 'bob@example.com');", getTestGhostTableName()))
	suite.Require().NoError(err)

	// Test: duplicate on idx+email (the migration key) should be allowed
	// This verifies our regex correctly identifies "idx+email" as the migration key
	// Without regexp.QuoteMeta, the + would be treated as a regex quantifier and might not match correctly
	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{3, "alice@example.com"}),
		},
	}

	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().NoError(err, "Duplicate on idx+email (migration key) should be allowed with PanicOnWarnings enabled")

	// Test: duplicate on PRIMARY (not the migration key) should fail
	dmlEvents = []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{1, "charlie@example.com"}),
		},
	}

	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().Error(err, "Duplicate on PRIMARY (not migration key) should fail with PanicOnWarnings enabled")
	suite.Require().Contains(err.Error(), "Duplicate entry")

	// Verify final state - should still have only the original 2 rows
	rows, err := suite.db.Query("SELECT id, email FROM " + getTestGhostTableName() + " ORDER BY id")
	suite.Require().NoError(err)
	defer rows.Close()

	var results []struct {
		id    int
		email string
	}
	for rows.Next() {
		var id int
		var email string
		err = rows.Scan(&id, &email)
		suite.Require().NoError(err)
		results = append(results, struct {
			id    int
			email string
		}{id, email})
	}
	suite.Require().NoError(rows.Err())

	suite.Require().Len(results, 2)
	suite.Require().Equal(1, results[0].id)
	suite.Require().Equal("alice@example.com", results[0].email)
	suite.Require().Equal(2, results[1].id)
	suite.Require().Equal("bob@example.com", results[1].email)
}

// TestPanicOnWarningsDisabled tests that when PanicOnWarnings is false,
// warnings are not checked and duplicates are silently ignored
func (suite *ApplierTestSuite) TestPanicOnWarningsDisabled() {
	ctx := context.Background()

	var err error

	// Create table with id and email columns
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100));", getTestTableName()))
	suite.Require().NoError(err)

	// Create ghost table with unique index on email
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), UNIQUE KEY email_unique (email));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	// PanicOnWarnings is false (default)
	migrationContext.PanicOnWarnings = false

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Insert initial rows into ghost table
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, email) VALUES (1, 'alice@example.com'), (2, 'bob@example.com');", getTestGhostTableName()))
	suite.Require().NoError(err)

	// Simulate binlog event: insert duplicate email on non-migration index
	// With PanicOnWarnings disabled, this should succeed (INSERT IGNORE skips it)
	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{3, "alice@example.com"}), // duplicate email
		},
	}

	// Should succeed because PanicOnWarnings is disabled
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().NoError(err)

	// Verify that only 2 original rows exist with correct data (the duplicate was silently ignored)
	rows, err := suite.db.Query("SELECT id, email FROM " + getTestGhostTableName() + " ORDER BY id")
	suite.Require().NoError(err)
	defer rows.Close()

	var results []struct {
		id    int
		email string
	}
	for rows.Next() {
		var id int
		var email string
		err = rows.Scan(&id, &email)
		suite.Require().NoError(err)
		results = append(results, struct {
			id    int
			email string
		}{id, email})
	}
	suite.Require().NoError(rows.Err())

	// Should still have exactly 2 original rows (id=3 was silently ignored)
	suite.Require().Len(results, 2)
	suite.Require().Equal(1, results[0].id)
	suite.Require().Equal("alice@example.com", results[0].email)
	suite.Require().Equal(2, results[1].id)
	suite.Require().Equal("bob@example.com", results[1].email)
}

// TestMultipleDMLEventsInBatch tests that multiple DML events are processed in a single transaction
// and that if one fails due to a warning, the entire batch is rolled back - including events that
// come AFTER the failure. This proves true transaction atomicity.
func (suite *ApplierTestSuite) TestMultipleDMLEventsInBatch() {
	ctx := context.Background()

	var err error

	// Create table with id and email columns
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100));", getTestTableName()))
	suite.Require().NoError(err)

	// Create ghost table with unique index on email
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, email VARCHAR(100), UNIQUE KEY email_unique (email));", getTestGhostTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.PanicOnWarnings = true

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "email"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:             "PRIMARY",
		NameInGhostTable: "PRIMARY",
		Columns:          *sql.NewColumnList([]string{"id"}),
	}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Insert initial rows into ghost table
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, email) VALUES (1, 'alice@example.com'), (3, 'charlie@example.com');", getTestGhostTableName()))
	suite.Require().NoError(err)

	// Simulate multiple binlog events in a batch:
	// 1. Duplicate on PRIMARY KEY (allowed - expected during binlog replay)
	// 2. Duplicate on email index (should fail) ← FAILURE IN MIDDLE
	// 3. Valid insert (would succeed) ← SUCCESS AFTER FAILURE
	//
	// The critical test: Even though event #3 would succeed on its own, it must be rolled back
	// because event #2 failed. This proves the entire batch is truly atomic.
	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{1, "alice@example.com"}), // duplicate PRIMARY (normally allowed)
		},
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{4, "alice@example.com"}), // duplicate email (FAILS)
		},
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{2, "bob@example.com"}), // valid insert (would succeed)
		},
	}

	// Should fail due to the second event
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().Error(err)
	suite.Require().Contains(err.Error(), "Duplicate entry")

	// Verify that the entire batch was rolled back - still only the original 2 rows
	// Critically: id=2 (bob@example.com) from event #3 should NOT be present
	rows, err := suite.db.Query("SELECT id, email FROM " + getTestGhostTableName() + " ORDER BY id")
	suite.Require().NoError(err)
	defer rows.Close()

	var results []struct {
		id    int
		email string
	}
	for rows.Next() {
		var id int
		var email string
		err = rows.Scan(&id, &email)
		suite.Require().NoError(err)
		results = append(results, struct {
			id    int
			email string
		}{id, email})
	}
	suite.Require().NoError(rows.Err())

	// Should still have exactly 2 original rows (entire batch was rolled back)
	// This proves that even event #3 (which would have succeeded) was rolled back
	suite.Require().Len(results, 2)
	suite.Require().Equal(1, results[0].id)
	suite.Require().Equal("alice@example.com", results[0].email)
	suite.Require().Equal(3, results[1].id)
	suite.Require().Equal("charlie@example.com", results[1].email)
	// Critically: id=2 (bob@example.com) is NOT present, proving event #3 was rolled back
}

func (suite *ApplierTestSuite) TestApplyDMLEventQueriesMoveTablesMode() {
	ctx := context.Background()
	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)
	_, err = suite.otherDB.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestOtherTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.MoveTables.ConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:    "primary_key",
		Columns: *sql.NewColumnList([]string{"id"}),
	}
	migrationContext.MoveTables.TableNames = []string{testMysqlTableName}
	migrationContext.MoveTables.TargetDatabase = testMysqlDatabaseOther

	// Populate the per-table container that prepareQueries/ApplyDMLEventQueries
	// route DML through (there is no representative table in move-tables mode).
	migrationContext.InitMoveTableContainers()
	mt := migrationContext.GetMoveTable(testMysqlTableName)
	suite.Require().NotNil(mt)
	mt.OriginalTableColumns = migrationContext.OriginalTableColumns
	mt.SharedColumns = migrationContext.SharedColumns
	mt.MappedSharedColumns = migrationContext.MappedSharedColumns
	mt.UniqueKey = migrationContext.UniqueKey

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	dmlEvents := []*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{123456, 42}),
		},
	}
	err = applier.ApplyDMLEventQueries(dmlEvents)
	suite.Require().NoError(err)

	// Check that the row was inserted into the ghost table via moveTablesTargetDB
	rows, err := suite.otherDB.Query("SELECT * FROM " + getTestOtherTableName())
	suite.Require().NoError(err)
	defer rows.Close()

	var count, id, item_id int
	for rows.Next() {
		err = rows.Scan(&id, &item_id)
		suite.Require().NoError(err)
		count += 1
	}
	suite.Require().NoError(rows.Err())

	suite.Require().Equal(1, count)
	suite.Require().Equal(123456, id)
	suite.Require().Equal(42, item_id)

	suite.Require().Equal(int64(1), migrationContext.TotalDMLEventsApplied)
	suite.Require().Equal(int64(0), migrationContext.RowsDeltaEstimate)
}

func (suite *ApplierTestSuite) TestApplyDMLEventQueriesMoveTablesGeneratedColumns() {
	ctx := context.Background()
	createTable := "CREATE TABLE %s (id INT NOT NULL, a INT NOT NULL, virtual_sum INT AS (a + 10) VIRTUAL, b INT NOT NULL, stored_sum INT AS (a + b) STORED, PRIMARY KEY(id));"
	_, err := suite.db.ExecContext(ctx, fmt.Sprintf(createTable, getTestTableName()))
	suite.Require().NoError(err)
	_, err = suite.otherDB.ExecContext(ctx, fmt.Sprintf(createTable, getTestOtherTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.MoveTables.ConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.MoveTables.TableNames = []string{testMysqlTableName}
	migrationContext.MoveTables.TargetDatabase = testMysqlDatabaseOther
	migrationContext.InitMoveTableContainers()
	mt := migrationContext.GetMoveTable(testMysqlTableName)
	suite.Require().NotNil(mt)
	mt.OriginalTableColumns = sql.NewColumnList([]string{"id", "a", "virtual_sum", "b", "stored_sum"})
	mt.SharedColumns = sql.NewColumnList([]string{"id", "a", "b"})
	mt.MappedSharedColumns = sql.NewColumnList([]string{"id", "a", "b"})
	mt.UniqueKey = &sql.UniqueKey{Name: "PRIMARY", Columns: *sql.NewColumnList([]string{"id"})}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()
	suite.Require().NoError(applier.InitDBConnections())

	err = applier.ApplyDMLEventQueries([]*binlog.BinlogDMLEvent{
		{
			DatabaseName:    testMysqlDatabase,
			TableName:       testMysqlTableName,
			DML:             binlog.InsertDML,
			NewColumnValues: sql.ToColumnValues([]interface{}{1, 2, 12, 3, 5}),
		},
		{
			DatabaseName:      testMysqlDatabase,
			TableName:         testMysqlTableName,
			DML:               binlog.UpdateDML,
			WhereColumnValues: sql.ToColumnValues([]interface{}{1, 2, 12, 3, 5}),
			NewColumnValues:   sql.ToColumnValues([]interface{}{1, 7, 17, 11, 18}),
		},
	})
	suite.Require().NoError(err)

	var id, a, virtualSum, b, storedSum int
	err = suite.otherDB.QueryRowContext(ctx, "SELECT id, a, virtual_sum, b, stored_sum FROM "+getTestOtherTableName()).Scan(&id, &a, &virtualSum, &b, &storedSum)
	suite.Require().NoError(err)
	suite.Require().Equal([]int{1, 7, 17, 11, 18}, []int{id, a, virtualSum, b, storedSum})

	err = applier.ApplyDMLEventQueries([]*binlog.BinlogDMLEvent{
		{
			DatabaseName:      testMysqlDatabase,
			TableName:         testMysqlTableName,
			DML:               binlog.DeleteDML,
			WhereColumnValues: sql.ToColumnValues([]interface{}{1, 7, 17, 11, 18}),
		},
	})
	suite.Require().NoError(err)

	var count int
	err = suite.otherDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+getTestOtherTableName()).Scan(&count)
	suite.Require().NoError(err)
	suite.Require().Zero(count)
}

func (suite *ApplierTestSuite) TestApplyIterationMoveTableCopyQueries() {
	ctx := context.Background()
	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT NOT NULL, name VARCHAR(50), created_at DATETIME NOT NULL, PRIMARY KEY(id));", getTestTableName()))
	suite.Require().NoError(err)
	_, err = suite.otherDB.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT NOT NULL, name VARCHAR(50), created_at DATETIME NOT NULL, PRIMARY KEY(id));", getTestOtherTableName()))
	suite.Require().NoError(err)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, name, created_at) VALUES (1, 'alice', '2024-01-15 10:30:00'), (2, 'bob', '2024-06-20 14:45:00'), (3, 'carol', '2025-12-31 23:59:59');", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.MoveTables.ConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "name", "created_at"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "name", "created_at"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "name", "created_at"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:    "PRIMARY",
		Columns: *sql.NewColumnList([]string{"id"}),
	}
	migrationContext.MoveTables.TableNames = []string{testMysqlTableName}
	migrationContext.MoveTables.TargetDatabase = testMysqlDatabaseOther

	// Populate the per-table container the move-tables copy path operates on.
	migrationContext.InitMoveTableContainers()
	mt := migrationContext.GetMoveTable(testMysqlTableName)
	suite.Require().NotNil(mt)
	mt.OriginalTableColumns = migrationContext.OriginalTableColumns
	mt.SharedColumns = migrationContext.SharedColumns
	mt.MappedSharedColumns = migrationContext.MappedSharedColumns
	mt.UniqueKey = migrationContext.UniqueKey

	applier := NewApplier(migrationContext)
	applier.prepareQueries()
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	err = applier.ReadMoveTableMigrationRangeValues(nil, mt)
	suite.Require().NoError(err)

	mt.SetNextIterationRangeMinValues()
	hasFurtherRange, err := applier.CalculateMoveTableNextIterationRangeEndValues(applier.db, mt)
	suite.Require().NoError(err)
	suite.Require().True(hasFurtherRange)

	chunkSize, rowsAffected, duration, err := applier.ApplyIterationMoveTableCopyQueries(applier.db, mt)
	suite.Require().NoError(err)
	suite.Require().Equal(int64(3), rowsAffected)
	suite.Require().Equal(int64(1000), chunkSize)
	suite.Require().Greater(duration, time.Duration(0))

	// Verify rows were copied to the other table
	rows, err := suite.otherDB.QueryContext(ctx, "SELECT id, name, created_at FROM "+getTestOtherTableName()+" ORDER BY id")
	suite.Require().NoError(err)
	defer rows.Close()

	type row struct {
		id        int
		name      string
		createdAt string
	}
	var results []row
	for rows.Next() {
		var r row
		err = rows.Scan(&r.id, &r.name, &r.createdAt)
		suite.Require().NoError(err)
		results = append(results, r)
	}
	suite.Require().NoError(rows.Err())

	suite.Require().Len(results, 3)
	suite.Require().Equal(1, results[0].id)
	suite.Require().Equal("alice", results[0].name)
	suite.Require().Equal("2024-01-15 10:30:00", results[0].createdAt)
	suite.Require().Equal(2, results[1].id)
	suite.Require().Equal("bob", results[1].name)
	suite.Require().Equal("2024-06-20 14:45:00", results[1].createdAt)
	suite.Require().Equal(3, results[2].id)
	suite.Require().Equal("carol", results[2].name)
	suite.Require().Equal("2025-12-31 23:59:59", results[2].createdAt)
}

func (suite *ApplierTestSuite) TestApplyIterationMoveTableCopyQueriesGeneratedColumns() {
	ctx := context.Background()
	createTable := "CREATE TABLE %s (id INT NOT NULL, a INT NOT NULL, virtual_sum INT AS (a + 10) VIRTUAL, b INT NOT NULL, stored_sum INT AS (a + b) STORED NOT NULL, UNIQUE KEY stored_sum_uidx (stored_sum));"
	_, err := suite.db.ExecContext(ctx, fmt.Sprintf(createTable, getTestTableName()))
	suite.Require().NoError(err)
	_, err = suite.otherDB.ExecContext(ctx, fmt.Sprintf(createTable, getTestOtherTableName()))
	suite.Require().NoError(err)
	_, err = suite.db.ExecContext(ctx, "INSERT INTO "+getTestTableName()+" (id, a, b) VALUES (1, 2, 3), (2, 5, 8)")
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.MoveTables.ConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.MoveTables.TableNames = []string{testMysqlTableName}
	migrationContext.MoveTables.TargetDatabase = testMysqlDatabaseOther
	migrationContext.InitMoveTableContainers()
	mt := migrationContext.GetMoveTable(testMysqlTableName)
	suite.Require().NotNil(mt)
	mt.OriginalTableColumns = sql.NewColumnList([]string{"id", "a", "virtual_sum", "b", "stored_sum"})
	mt.SharedColumns = sql.NewColumnList([]string{"id", "a", "b"})
	mt.MappedSharedColumns = sql.NewColumnList([]string{"id", "a", "b"})
	uniqueKeyColumns := sql.NewColumnList([]string{"stored_sum"})
	uniqueKeyColumns.GetColumn("stored_sum").IsVirtual = true
	mt.UniqueKey = &sql.UniqueKey{Name: "stored_sum_uidx", Columns: *uniqueKeyColumns}

	applier := NewApplier(migrationContext)
	suite.Require().NoError(applier.prepareQueries())
	defer applier.Teardown()
	suite.Require().NoError(applier.InitDBConnections())
	suite.Require().NoError(applier.ReadMoveTableMigrationRangeValues(nil, mt))

	mt.SetNextIterationRangeMinValues()
	hasFurtherRange, err := applier.CalculateMoveTableNextIterationRangeEndValues(applier.db, mt)
	suite.Require().NoError(err)
	suite.Require().True(hasFurtherRange)
	_, rowsAffected, _, err := applier.ApplyIterationMoveTableCopyQueries(applier.db, mt)
	suite.Require().NoError(err)
	suite.Require().Equal(int64(2), rowsAffected)

	rows, err := suite.otherDB.QueryContext(ctx, "SELECT id, a, virtual_sum, b, stored_sum FROM "+getTestOtherTableName()+" ORDER BY id")
	suite.Require().NoError(err)
	defer rows.Close()
	var results [][]int
	for rows.Next() {
		var id, a, virtualSum, b, storedSum int
		suite.Require().NoError(rows.Scan(&id, &a, &virtualSum, &b, &storedSum))
		results = append(results, []int{id, a, virtualSum, b, storedSum})
	}
	suite.Require().NoError(rows.Err())
	suite.Require().Equal([][]int{{1, 2, 12, 3, 5}, {2, 5, 15, 8, 13}}, results)
}

func (suite *ApplierTestSuite) TestApplyIterationMoveTableCopyQueriesNoRows() {
	ctx := context.Background()
	var err error

	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT NOT NULL, name VARCHAR(50), created_at DATETIME NOT NULL, PRIMARY KEY(id));", getTestTableName()))
	suite.Require().NoError(err)
	_, err = suite.otherDB.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT NOT NULL, name VARCHAR(50), created_at DATETIME NOT NULL, PRIMARY KEY(id));", getTestOtherTableName()))
	suite.Require().NoError(err)
	_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, name, created_at) VALUES (1, 'alice', '2024-01-15 10:30:00'), (2, 'bob', '2024-06-20 14:45:00'), (3, 'carol', '2025-12-31 23:59:59');", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.MoveTables.ConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "name", "created_at"})
	migrationContext.SharedColumns = sql.NewColumnList([]string{"id", "name", "created_at"})
	migrationContext.MappedSharedColumns = sql.NewColumnList([]string{"id", "name", "created_at"})
	migrationContext.UniqueKey = &sql.UniqueKey{
		Name:    "PRIMARY",
		Columns: *sql.NewColumnList([]string{"id"}),
	}
	migrationContext.MoveTables.TableNames = []string{testMysqlTableName}
	migrationContext.MoveTables.TargetDatabase = testMysqlDatabaseOther

	// Populate the per-table container the move-tables copy path operates on.
	migrationContext.InitMoveTableContainers()
	mt := migrationContext.GetMoveTable(testMysqlTableName)
	suite.Require().NotNil(mt)
	mt.OriginalTableColumns = migrationContext.OriginalTableColumns
	mt.SharedColumns = migrationContext.SharedColumns
	mt.MappedSharedColumns = migrationContext.MappedSharedColumns
	mt.UniqueKey = migrationContext.UniqueKey

	applier := NewApplier(migrationContext)
	applier.prepareQueries()
	defer applier.Teardown()

	err = applier.InitDBConnections()
	suite.Require().NoError(err)

	// Point the iteration range at a key range that contains no rows so the
	// SELECT returns an empty result set and the INSERT is skipped.
	mt.MigrationIterationRangeMinValues = sql.ToColumnValues([]interface{}{100})
	mt.MigrationIterationRangeMaxValues = sql.ToColumnValues([]interface{}{200})

	chunkSize, rowsAffected, duration, err := applier.ApplyIterationMoveTableCopyQueries(applier.db, mt)
	suite.Require().NoError(err)
	suite.Require().Equal(int64(0), rowsAffected)
	suite.Require().Equal(int64(1000), chunkSize)
	suite.Require().Greater(duration, time.Duration(0))

	// Verify no rows were copied to the target table.
	var count int
	err = suite.otherDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+getTestOtherTableName()).Scan(&count)
	suite.Require().NoError(err)
	suite.Require().Equal(0, count)
}

func (suite *ApplierTestSuite) TestShowStatusVariable() {
	ctx := context.Background()

	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	suite.Require().NoError(applier.InitDBConnections())

	// Uptime is always present in `SHOW GLOBAL STATUS` and is non-negative.
	result, err := applier.ShowStatusVariable("Uptime")
	suite.Require().NoError(err)
	suite.Require().GreaterOrEqual(result, int64(0))
}

func (suite *ApplierTestSuite) TestShowStatusVariableMoveTablesMode() {
	ctx := context.Background()

	_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, item_id INT);", getTestTableName()))
	suite.Require().NoError(err)

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)

	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.MoveTables.ConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.OriginalTableColumns = sql.NewColumnList([]string{"id", "item_id"})
	migrationContext.MoveTables.TableNames = []string{testMysqlTableName}
	migrationContext.MoveTables.TargetDatabase = testMysqlDatabaseOther

	applier := NewApplier(migrationContext)
	defer applier.Teardown()

	suite.Require().NoError(applier.InitDBConnections())

	// In move-tables mode the status variable must be read from the
	// move-tables target DB connection rather than the applier DB.
	suite.Require().True(migrationContext.IsMoveTablesMode())
	suite.Require().NotNil(applier.moveTablesTargetDB)

	result, err := applier.ShowStatusVariable("Uptime")
	suite.Require().NoError(err)
	suite.Require().GreaterOrEqual(result, int64(0))
}

func TestApplier(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping applier test suite in short mode")
	}
	suite.Run(t, new(ApplierTestSuite))
}
