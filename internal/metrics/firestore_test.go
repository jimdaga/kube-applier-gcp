package metrics

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/openshift-online/kube-applier-gcp/internal/metrics/metricstest"
)

const (
	reqFamily    = "kube_applier_firestore_requests_total"
	durFamily    = "kube_applier_firestore_request_duration_seconds"
	streamFamily = "kube_applier_watch_stream_errors_total"
)

// --- Firestore Metrics Tests ---

// okStatusError is an error whose gRPC status carries code OK, which must never
// be reported as a successful call.
type okStatusError struct{}

func (okStatusError) Error() string              { return "ok status error" }
func (okStatusError) GRPCStatus() *status.Status { return status.New(codes.OK, "") }

func TestCodeLabel(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"nil", nil, "OK"},
		{"Canceled", status.Error(codes.Canceled, "x"), "Canceled"},
		{"Unknown", status.Error(codes.Unknown, "x"), "Unknown"},
		{"InvalidArgument", status.Error(codes.InvalidArgument, "x"), "InvalidArgument"},
		{"DeadlineExceeded", status.Error(codes.DeadlineExceeded, "x"), "DeadlineExceeded"},
		{"NotFound", status.Error(codes.NotFound, "x"), "NotFound"},
		{"AlreadyExists", status.Error(codes.AlreadyExists, "x"), "AlreadyExists"},
		{"PermissionDenied", status.Error(codes.PermissionDenied, "x"), "PermissionDenied"},
		{"ResourceExhausted", status.Error(codes.ResourceExhausted, "x"), "ResourceExhausted"},
		{"FailedPrecondition", status.Error(codes.FailedPrecondition, "x"), "FailedPrecondition"},
		{"Aborted", status.Error(codes.Aborted, "x"), "Aborted"},
		{"OutOfRange", status.Error(codes.OutOfRange, "x"), "OutOfRange"},
		{"Unimplemented", status.Error(codes.Unimplemented, "x"), "Unimplemented"},
		{"Internal", status.Error(codes.Internal, "x"), "Internal"},
		{"Unavailable", status.Error(codes.Unavailable, "x"), "Unavailable"},
		{"DataLoss", status.Error(codes.DataLoss, "x"), "DataLoss"},
		{"Unauthenticated is the highest standard code", status.Error(codes.Unauthenticated, "x"), "Unauthenticated"},
		{"Code(17) falls back", status.Error(codes.Code(17), "x"), "Unknown"},
		{"Code(99) falls back", status.Error(codes.Code(99), "x"), "Unknown"},
		{"plain error", errors.New("x"), "Unknown"},
		{"context.Canceled", context.Canceled, "Canceled"},
		{"wrapped DeadlineExceeded", fmt.Errorf("wrap: %w", context.DeadlineExceeded), "DeadlineExceeded"},
		{"wrapped status error", fmt.Errorf("firestore get: %w", status.Error(codes.PermissionDenied, "x")), "PermissionDenied"},
		{"error carrying an OK status", okStatusError{}, "Unknown"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := codeLabel(tt.err); got != tt.want {
				t.Fatalf("codeLabel(%v) = %q, want %q", tt.err, got, tt.want)
			}
		})
	}
}

func TestFirestoreRequests_PreInitialized(t *testing.T) {
	snap := metricstest.CounterSnapshot(t, reqFamily)

	wantPairs := map[string]bool{
		"database=specs,operation=get":      true,
		"database=specs,operation=list":     true,
		"database=specs,operation=watch":    true,
		"database=status,operation=get":     true,
		"database=status,operation=list":    true,
		"database=status,operation=create":  true,
		"database=status,operation=replace": true,
		"database=status,operation=delete":  true,
	}
	for _, key := range []string{
		"code=OK,database=specs,operation=get",
		"code=OK,database=specs,operation=list",
		"code=OK,database=specs,operation=watch",
		"code=OK,database=status,operation=get",
		"code=OK,database=status,operation=list",
		"code=OK,database=status,operation=create",
		"code=OK,database=status,operation=replace",
		"code=OK,database=status,operation=delete",
	} {
		if _, ok := snap[key]; !ok {
			t.Errorf("pre-initialized series %s is missing", key)
		}
	}

	validCodes := map[string]bool{}
	for _, c := range []string{
		"OK", "Canceled", "Unknown", "InvalidArgument", "DeadlineExceeded", "NotFound", "AlreadyExists",
		"PermissionDenied", "ResourceExhausted", "FailedPrecondition", "Aborted", "OutOfRange",
		"Unimplemented", "Internal", "Unavailable", "DataLoss", "Unauthenticated",
	} {
		validCodes[c] = true
	}
	for key, v := range snap {
		parts := splitKey(key)
		code, db, op := parts["code"], parts["database"], parts["operation"]
		if !wantPairs["database="+db+",operation="+op] {
			t.Errorf("series %s has an (operation, database) pair outside the 8 valid pairs", key)
		}
		if !validCodes[code] {
			t.Errorf("series %s has code %q outside the 17 standard names", key, code)
		}
		if code != "OK" && v < 1 {
			t.Errorf("non-OK series %s has value %g; error series must only exist after an occurrence", key, v)
		}
	}
}

// splitKey parses a metricstest.Key string back into its label pairs.
func splitKey(key string) map[string]string {
	out := map[string]string{}
	for _, part := range strings.Split(key, ",") {
		name, value, _ := strings.Cut(part, "=")
		out[name] = value
	}
	return out
}

func TestFirestoreHistogram_PreInitializedChildren(t *testing.T) {
	snap := metricstest.HistogramSnapshot(t, durFamily)
	got := make([]string, 0, len(snap))
	for k := range snap {
		got = append(got, k)
	}
	sort.Strings(got)
	want := []string{
		"database=specs,operation=get",
		"database=specs,operation=list",
		"database=specs,operation=watch",
		"database=status,operation=create",
		"database=status,operation=delete",
		"database=status,operation=get",
		"database=status,operation=list",
		"database=status,operation=replace",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("histogram children = %v, want %v", got, want)
	}
}

func TestFirestoreHistogram_Buckets(t *testing.T) {
	want := []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 15, 60}
	snap := metricstest.HistogramSnapshot(t, durFamily)
	if len(snap) == 0 {
		t.Fatal("no histogram children")
	}
	for key, sample := range snap {
		got := make([]float64, 0, len(sample.Buckets))
		for ub := range sample.Buckets {
			got = append(got, ub)
		}
		sort.Float64s(got)
		if !slices.Equal(got, want) {
			t.Errorf("child %s buckets = %v, want %v", key, got, want)
		}
	}
}

func TestWatchStreamErrors_PreInitialized(t *testing.T) {
	snap := metricstest.CounterSnapshot(t, streamFamily)
	got := make([]string, 0, len(snap))
	for k := range snap {
		got = append(got, k)
	}
	sort.Strings(got)
	want := []string{"collection=applydesires", "collection=deletedesires", "collection=readdesires"}
	if !slices.Equal(got, want) {
		t.Fatalf("stream error series = %v, want %v", got, want)
	}
}

func TestObserveFirestore_EachValidPair(t *testing.T) {
	pairs := []struct {
		db Database
		op Operation
	}{
		{DatabaseSpecs, OperationGet},
		{DatabaseSpecs, OperationList},
		{DatabaseStatus, OperationGet},
		{DatabaseStatus, OperationList},
		{DatabaseStatus, OperationCreate},
		{DatabaseStatus, OperationReplace},
		{DatabaseStatus, OperationDelete},
	}
	for _, p := range pairs {
		t.Run(string(p.db)+"/"+string(p.op), func(t *testing.T) {
			reqBefore := metricstest.CounterSnapshot(t, reqFamily)
			durBefore := metricstest.HistogramSnapshot(t, durFamily)

			ObserveFirestore(p.db, p.op, time.Now(), nil)

			reqAfter := metricstest.CounterSnapshot(t, reqFamily)
			durAfter := metricstest.HistogramSnapshot(t, durFamily)

			metricstest.AssertCounterDelta(t, reqBefore, reqAfter, map[string]float64{
				metricstest.Key("operation", string(p.op), "code", "OK", "database", string(p.db)): 1,
			})
			assertHistogramCountDeltas(t, durBefore, durAfter, map[string]uint64{
				metricstest.Key("operation", string(p.op), "database", string(p.db)): 1,
			})
		})
	}
}

func TestObserveFirestore_InvalidInputCreatesNoSeries(t *testing.T) {
	denied := status.Error(codes.PermissionDenied, "x")
	cases := []struct {
		name string
		db   Database
		op   Operation
	}{
		{"specs create", DatabaseSpecs, OperationCreate},
		{"status watch", DatabaseStatus, OperationWatch},
		{"specs watch", DatabaseSpecs, OperationWatch},
		{"unknown database", Database("other"), OperationGet},
		{"unknown operation", DatabaseSpecs, Operation("other")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reqBefore := metricstest.CounterSnapshot(t, reqFamily)
			durBefore := metricstest.HistogramSnapshot(t, durFamily)

			ObserveFirestore(tc.db, tc.op, time.Now(), denied)

			metricstest.AssertCounterDelta(t, reqBefore, metricstest.CounterSnapshot(t, reqFamily), nil)
			durAfter := metricstest.HistogramSnapshot(t, durFamily)
			assertHistogramCountDeltas(t, durBefore, durAfter, nil)
			if len(durAfter) != len(durBefore) {
				t.Fatalf("histogram child count changed from %d to %d", len(durBefore), len(durAfter))
			}
		})
	}

	t.Run("unknown collection", func(t *testing.T) {
		before := metricstest.CounterSnapshot(t, streamFamily)
		WatchStreamError(Collection("other"))
		after := metricstest.CounterSnapshot(t, streamFamily)
		metricstest.AssertCounterDelta(t, before, after, nil)
		if len(after) != len(before) {
			t.Fatalf("stream error series count changed from %d to %d", len(before), len(after))
		}
	})
}

func TestObserveFirestore_TwiceCountsTwice(t *testing.T) {
	reqBefore := metricstest.CounterSnapshot(t, reqFamily)
	durBefore := metricstest.HistogramSnapshot(t, durFamily)

	err := status.Error(codes.NotFound, "x")
	ObserveFirestore(DatabaseStatus, OperationGet, time.Now(), err)
	ObserveFirestore(DatabaseStatus, OperationGet, time.Now(), err)

	metricstest.AssertCounterDelta(t, reqBefore, metricstest.CounterSnapshot(t, reqFamily), map[string]float64{
		metricstest.Key("operation", "get", "code", "NotFound", "database", "status"): 2,
	})
	assertHistogramCountDeltas(t, durBefore, metricstest.HistogramSnapshot(t, durFamily), map[string]uint64{
		metricstest.Key("operation", "get", "database", "status"): 2,
	})
}

func TestObserveFirestore_ConcurrentCallers(t *testing.T) {
	const getters, replacers = 32, 32
	reqBefore := metricstest.CounterSnapshot(t, reqFamily)
	durBefore := metricstest.HistogramSnapshot(t, durFamily)

	denied := status.Error(codes.PermissionDenied, "x")
	var wg sync.WaitGroup
	for i := 0; i < getters; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ObserveFirestore(DatabaseSpecs, OperationGet, time.Now(), nil)
		}()
	}
	for i := 0; i < replacers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ObserveFirestore(DatabaseStatus, OperationReplace, time.Now(), denied)
		}()
	}
	wg.Wait()

	metricstest.AssertCounterDelta(t, reqBefore, metricstest.CounterSnapshot(t, reqFamily), map[string]float64{
		metricstest.Key("operation", "get", "code", "OK", "database", "specs"):                    getters,
		metricstest.Key("operation", "replace", "code", "PermissionDenied", "database", "status"): replacers,
	})
	assertHistogramCountDeltas(t, durBefore, metricstest.HistogramSnapshot(t, durFamily), map[string]uint64{
		metricstest.Key("operation", "get", "database", "specs"):      getters,
		metricstest.Key("operation", "replace", "database", "status"): replacers,
	})
}

func TestCountWatchOpen(t *testing.T) {
	reqBefore := metricstest.CounterSnapshot(t, reqFamily)
	durBefore := metricstest.HistogramSnapshot(t, durFamily)

	CountWatchOpen()

	metricstest.AssertCounterDelta(t, reqBefore, metricstest.CounterSnapshot(t, reqFamily), map[string]float64{
		metricstest.Key("operation", "watch", "code", "OK", "database", "specs"): 1,
	})
	assertHistogramCountDeltas(t, durBefore, metricstest.HistogramSnapshot(t, durFamily), nil)
}

func TestObserveWatchOpenLatency_InclusiveBoundary(t *testing.T) {
	key := metricstest.Key("operation", "watch", "database", "specs")
	before := metricstest.HistogramSnapshot(t, durFamily)[key]

	ObserveWatchOpenLatency(100 * time.Millisecond)

	after := metricstest.HistogramSnapshot(t, durFamily)[key]
	if got := after.Count - before.Count; got != 1 {
		t.Errorf("count delta = %d, want 1", got)
	}
	if got := after.Buckets[0.1] - before.Buckets[0.1]; got != 1 {
		t.Errorf("le=0.1 bucket delta = %d, want 1 (a latency equal to a bound belongs to that bucket)", got)
	}
	if got := after.Buckets[0.05] - before.Buckets[0.05]; got != 0 {
		t.Errorf("le=0.05 bucket delta = %d, want 0", got)
	}
}

func TestWatchStreamError_EachCollection(t *testing.T) {
	for _, c := range []Collection{CollectionApplyDesires, CollectionDeleteDesires, CollectionReadDesires} {
		t.Run(string(c), func(t *testing.T) {
			before := metricstest.CounterSnapshot(t, streamFamily)
			WatchStreamError(c)
			metricstest.AssertCounterDelta(t, before, metricstest.CounterSnapshot(t, streamFamily), map[string]float64{
				metricstest.Key("collection", string(c)): 1,
			})
		})
	}
}

// assertHistogramCountDeltas fails unless the histogram children whose sample
// count changed, and their count deltas, equal want exactly.
func assertHistogramCountDeltas(t *testing.T, before, after map[string]metricstest.HistogramSample, want map[string]uint64) {
	t.Helper()
	got := map[string]uint64{}
	for k, a := range after {
		if d := a.Count - before[k].Count; d != 0 {
			got[k] = d
		}
	}
	if len(got) != len(want) {
		t.Fatalf("want histogram count deltas %v, got %v", want, got)
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("want histogram count deltas %v, got %v", want, got)
		}
	}
}
