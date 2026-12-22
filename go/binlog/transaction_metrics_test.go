package binlog

import (
	"sync"
	"testing"

	"github.com/github/gh-ost/go/base"
	"github.com/github/gh-ost/go/metrics"
	"github.com/github/gh-ost/go/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/stretchr/testify/require"
)

// These helpers do not depend on the fork's checkpoint-marker fixtures.
func metricsTestReader(useGTIDs bool) *GoMySQLReader {
	ctx := base.NewMigrationContext()
	ctx.UseGTIDs = useGTIDs
	ctx.DatabaseName = "testdb"
	ctx.OriginalTableName = "testing"
	var coords mysql.BinlogCoordinates = &mysql.FileBinlogCoordinates{LogFile: "mysql-bin.000001", LogPos: 4}
	if useGTIDs {
		coords = &mysql.GTIDBinlogCoordinates{}
	}
	return &GoMySQLReader{migrationContext: ctx, binlogStreamer: replication.NewBinlogStreamer(), currentCoordinates: coords, currentCoordinatesMutex: &sync.Mutex{}}
}

func streamTransactionMetricsEvents(t *testing.T, reader *GoMySQLReader, events ...*replication.BinlogEvent) {
	t.Helper()
	for _, event := range events {
		require.NoError(t, reader.binlogStreamer.AddEventToStreamer(event))
	}
	entries := make(chan *BinlogEntry, 32)
	iterations := 0
	require.NoError(t, reader.StreamEvents(func() bool { iterations++; return iterations > len(events) }, entries))
}

func metricRows(table string, images int, kind replication.EventType) *replication.BinlogEvent {
	rows := &replication.RowsEvent{Table: &replication.TableMapEvent{Schema: []byte("testdb"), Table: []byte(table)}}
	for i := 0; i < images; i++ {
		rows.Rows = append(rows.Rows, []interface{}{i})
	}
	return &replication.BinlogEvent{Header: &replication.EventHeader{EventType: kind, LogPos: 200}, Event: rows}
}

func metricXID() *replication.BinlogEvent {
	return &replication.BinlogEvent{Header: &replication.EventHeader{EventType: replication.XID_EVENT, LogPos: 220}, Event: &replication.XIDEvent{}}
}

func newTransactionMetricsSpy() *binlogMetricsSpy {
	return &binlogMetricsSpy{Emitter: metrics.Noop, histograms: make(map[string][]float64)}
}

func TestTransactionMetricsCompleteAtXID(t *testing.T) {
	for _, useGTIDs := range []bool{false, true} {
		name := "file"
		if useGTIDs {
			name = "GTID"
		}
		t.Run(name, func(t *testing.T) {
			reader := metricsTestReader(useGTIDs)
			defer reader.migrationContext.CancelContext()
			emit := newTransactionMetricsSpy()
			reader.migrationContext.Metrics = emit
			gtid := func(gno int64) *replication.BinlogEvent {
				return &replication.BinlogEvent{Header: &replication.EventHeader{EventType: replication.GTID_EVENT, LogPos: 100}, Event: &replication.GTIDEvent{SID: make([]byte, 16), GNO: gno}}
			}
			streamTransactionMetricsEvents(t, reader, gtid(1), metricRows("testing", 2, replication.WRITE_ROWS_EVENTv1), metricXID())
			require.Equal(t, []float64{1}, emit.histograms["transaction_num_row_events"])
			require.Equal(t, []float64{2}, emit.histograms["transaction_num_rows"])
			streamTransactionMetricsEvents(t, reader, gtid(2))
			require.Equal(t, []float64{1}, emit.histograms["transaction_num_row_events"])
			require.Equal(t, []float64{2}, emit.histograms["transaction_num_rows"])

			// An incomplete transaction, including an unknown payload, is replayed.
			streamTransactionMetricsEvents(t, reader, metricRows("testing", 0, replication.WRITE_ROWS_EVENTv1), metricRows("testing", 3, replication.WRITE_ROWS_EVENTv1))
			streamTransactionMetricsEvents(t, reader, gtid(2))
			require.Zero(t, reader.transactionRowEventTotal)
			require.Zero(t, reader.transactionRowTotal)
			require.False(t, reader.transactionRowsUnknown)
			streamTransactionMetricsEvents(t, reader, metricRows("testing", 3, replication.WRITE_ROWS_EVENTv1), metricXID())
			require.Equal(t, []float64{1, 1}, emit.histograms["transaction_num_row_events"])
			require.Equal(t, []float64{2, 3}, emit.histograms["transaction_num_rows"])
		})
	}
}

func TestFilePositionGTIDMetadata(t *testing.T) {
	for _, kind := range []replication.EventType{replication.GTID_EVENT, replication.ANONYMOUS_GTID_EVENT} {
		t.Run(kind.String(), func(t *testing.T) {
			reader := metricsTestReader(false)
			defer reader.migrationContext.CancelContext()
			emit := newTransactionMetricsSpy()
			reader.migrationContext.Metrics = emit
			// A missing SID would fail GTIDNext; file positioning must only read metadata.
			event := &replication.BinlogEvent{Header: &replication.EventHeader{EventType: kind, LogPos: 123, EventSize: 42}, Event: &replication.GTIDEvent{TransactionLength: 512}}
			streamTransactionMetricsEvents(t, reader, event)
			require.Equal(t, []float64{512}, emit.histograms["gtid_event_transaction_length_bytes"])
			require.Equal(t, "mysql-bin.000001:123", reader.GetCurrentBinlogCoordinates().String())
			require.Nil(t, reader.LastTrxCoords)
		})
	}
}

func TestTransactionRowCountCompleteness(t *testing.T) {
	known := metricRows("testing", 4, replication.UPDATE_ROWS_EVENTv1)
	unknown := metricRows("testing", 0, replication.WRITE_ROWS_EVENTv1)
	unrelated := metricRows("ignored", 0, replication.WRITE_ROWS_EVENTv1)
	for _, tt := range []struct {
		name       string
		events     []*replication.BinlogEvent
		wantEvents []float64
		wantRows   []float64
		wantTiming int
	}{
		{"header only", []*replication.BinlogEvent{unknown}, []float64{1}, nil, 0},
		{"known then unknown", []*replication.BinlogEvent{known, unknown}, []float64{2}, nil, 1},
		{"unknown then known", []*replication.BinlogEvent{unknown, known}, []float64{2}, nil, 1},
		{"unrelated unknown", []*replication.BinlogEvent{unrelated, known}, []float64{1}, []float64{2}, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			reader := metricsTestReader(false)
			defer reader.migrationContext.CancelContext()
			emit := newTransactionMetricsSpy()
			reader.migrationContext.Metrics = emit
			streamTransactionMetricsEvents(t, reader, append(tt.events, metricXID())...)
			require.Equal(t, tt.wantEvents, emit.histograms["transaction_num_row_events"])
			require.Equal(t, tt.wantRows, emit.histograms["transaction_num_rows"])
			require.Len(t, emit.histograms["binlog_streamer_blocked_on_out_channel_ms"], tt.wantTiming)
			require.Zero(t, reader.transactionRowEventTotal)
			require.Zero(t, reader.transactionRowTotal)
			require.False(t, reader.transactionRowsUnknown)
			streamTransactionMetricsEvents(t, reader, known, metricXID())
			require.Equal(t, append(tt.wantEvents, 1), emit.histograms["transaction_num_row_events"])
			require.Equal(t, append(tt.wantRows, 2), emit.histograms["transaction_num_rows"])
		})
	}
}
