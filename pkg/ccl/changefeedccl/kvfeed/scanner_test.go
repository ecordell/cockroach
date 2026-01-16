// Copyright 2021 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package kvfeed

import (
	"context"
	"testing"

	"github.com/cockroachdb/cockroach/pkg/base"
	"github.com/cockroachdb/cockroach/pkg/ccl/changefeedccl/kvevent"
	"github.com/cockroachdb/cockroach/pkg/jobs/jobspb"
	"github.com/cockroachdb/cockroach/pkg/kv"
	"github.com/cockroachdb/cockroach/pkg/roachpb"
	"github.com/cockroachdb/cockroach/pkg/sql/catalog/desctestutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/serverutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/sqlutils"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/stretchr/testify/require"
)

type recordResolvedWriter struct {
	resolved    []jobspb.ResolvedSpan
	memAcquired bool
}

func (r *recordResolvedWriter) Add(ctx context.Context, e kvevent.Event) error {
	if e.Type() == kvevent.TypeResolved {
		r.resolved = append(r.resolved, e.Resolved())
	}
	return nil
}

func (r *recordResolvedWriter) Drain(ctx context.Context) error {
	return nil
}

func (r *recordResolvedWriter) CloseWithReason(ctx context.Context, reason error) error {
	return nil
}

func (r *recordResolvedWriter) AcquireMemory(ctx context.Context, n int64) (kvevent.Alloc, error) {
	// Don't care to actually acquire memory; just testing that we try to do so.
	r.memAcquired = true
	return kvevent.Alloc{}, nil
}

var _ kvevent.Writer = (*recordResolvedWriter)(nil)

func TestEmitsResolvedDuringScan(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	ctx := context.Background()
	srv, db, kvdb := serverutils.StartServer(t, base.TestServerArgs{})
	defer srv.Stopper().Stop(ctx)
	s := srv.ApplicationLayer()

	sqlDB := sqlutils.MakeSQLRunner(db)
	sqlDB.Exec(t, `
CREATE TABLE t (a INT PRIMARY KEY);
INSERT INTO t VALUES (1), (2), (3);
`)

	codec := s.Codec()
	descr := desctestutils.TestingGetPublicTableDescriptor(kvdb, codec, "defaultdb", "t")
	span := tableSpan(codec, uint32(descr.GetID()))

	exportTime := kvdb.Clock().Now()
	cfg := scanConfig{
		Spans:     []roachpb.Span{span},
		Timestamp: exportTime,
		Knobs: TestingKnobs{
			BeforeScanRequest: func(b *kv.Batch) error {
				b.Header.MaxSpanRequestKeys = 1
				return nil
			},
		},
	}

	scanner := &scanRequestScanner{
		settings: s.ClusterSettings(),
		db:       kvdb,
	}

	sink := &recordResolvedWriter{}
	require.NoError(t, scanner.Scan(ctx, sink, cfg))
	require.True(t, sink.memAcquired)

	startKey := span.Key
	require.Equal(t, 3, len(sink.resolved))
	for i := 0; i < 2; i++ {
		require.Equal(t, startKey, sink.resolved[i].Span.Key)
		startKey = sink.resolved[i].Span.EndKey
	}
	// The last resolved span is the entire span we exported.
	require.Equal(t, span, sink.resolved[2].Span)
	require.Equal(t, exportTime, sink.resolved[2].Timestamp)
}

func TestEmitsAggregateResolvedDuringScan(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	ctx := context.Background()
	srv, db, kvdb := serverutils.StartServer(t, base.TestServerArgs{})
	defer srv.Stopper().Stop(ctx)
	s := srv.ApplicationLayer()

	sqlDB := sqlutils.MakeSQLRunner(db)
	// Create a table with enough rows to span multiple ranges
	sqlDB.Exec(t, `
CREATE TABLE t (a INT PRIMARY KEY);
INSERT INTO t SELECT generate_series(1, 100);
`)

	codec := s.Codec()
	descr := desctestutils.TestingGetPublicTableDescriptor(kvdb, codec, "defaultdb", "t")
	span := tableSpan(codec, uint32(descr.GetID()))

	exportTime := kvdb.Clock().Now()
	cfg := scanConfig{
		Spans:            []roachpb.Span{span},
		Timestamp:        exportTime,
		ResolvedInterval: 0, // Set to 0 to emit on every range completion
		Knobs: TestingKnobs{
			BeforeScanRequest: func(b *kv.Batch) error {
				// Use small batch size to create multiple scan requests per range
				b.Header.MaxSpanRequestKeys = 10
				return nil
			},
		},
	}

	scanner := &scanRequestScanner{
		settings: s.ClusterSettings(),
		db:       kvdb,
	}

	sink := &recordResolvedWriter{}
	require.NoError(t, scanner.Scan(ctx, sink, cfg))

	// We should have received multiple resolved timestamps during the scan:
	// 1. Intermediate resolved spans for partial scans within ranges (from exportSpan)
	// 2. Aggregate resolved timestamps emitted by our new code (covering all target spans)
	// 3. Final resolved span for the entire table
	require.Greater(t, len(sink.resolved), 1, "expected multiple resolved timestamps during scan")

	// Verify that we got at least one aggregate resolved timestamp
	// (aggregate resolved timestamps cover the entire target span, not just consumed portions)
	foundAggregateResolved := false
	for _, rs := range sink.resolved {
		if rs.Span.Equal(span) && rs.BoundaryType == jobspb.ResolvedSpan_NONE {
			foundAggregateResolved = true
			require.Equal(t, exportTime, rs.Timestamp, "aggregate resolved timestamp should be at export time")
		}
	}
	require.True(t, foundAggregateResolved, "expected to find at least one aggregate resolved timestamp")

	// All resolved timestamps should be at the export time (since all ranges scan at the same timestamp)
	for _, rs := range sink.resolved {
		require.Equal(t, exportTime, rs.Timestamp, "all resolved timestamps should be at export time")
	}
}
