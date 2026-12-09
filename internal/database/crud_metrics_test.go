package database

import (
	"context"
	"testing"
	"time"

	"cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/openshift-online/kube-applier-gcp/internal/database/fakefirestore"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics/metricstest"
	kubeapplier "github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
)

const (
	requestsFamily = "kube_applier_firestore_requests_total"
	durationFamily = "kube_applier_firestore_request_duration_seconds"
)

// --- Firestore CRUD Metrics Tests ---

func TestCRUDMetrics_SpecGet(t *testing.T) {
	specGetHistogram := metricstest.Key("database", "specs", "operation", "get")

	tests := []struct {
		name     string
		setup    func(srv *fakefirestore.Server)
		id       string
		wantCode string
		check    func(t *testing.T, srv *fakefirestore.Server, err error)
	}{
		{
			name:     "found",
			setup:    func(srv *fakefirestore.Server) { srv.PutDocument("specs", CollectionApplyDesires, "doc-1", nil) },
			id:       "doc-1",
			wantCode: "OK",
			check: func(t *testing.T, _ *fakefirestore.Server, err error) {
				if err != nil {
					t.Fatalf("Get() error = %v, want nil", err)
				}
			},
		},
		{
			name:     "missing",
			setup:    func(*fakefirestore.Server) {},
			id:       "absent",
			wantCode: "NotFound",
			check: func(t *testing.T, _ *fakefirestore.Server, err error) {
				if !IsNotFoundError(err) {
					t.Fatalf("IsNotFoundError(%v) = false, want true", err)
				}
			},
		},
		{
			name:     "permission denied",
			setup:    func(srv *fakefirestore.Server) { srv.Fail(fakefirestore.RPCBatchGetDocuments, codes.PermissionDenied) },
			id:       "doc-1",
			wantCode: "PermissionDenied",
			check: func(t *testing.T, srv *fakefirestore.Server, err error) {
				if status.Code(err) != codes.PermissionDenied {
					t.Fatalf("status.Code(%v) = %v, want PermissionDenied", err, status.Code(err))
				}
				if IsNotFoundError(err) {
					t.Fatalf("IsNotFoundError(%v) = true, want false", err)
				}
				if srv.Calls(fakefirestore.RPCBatchGetDocuments) < 1 {
					t.Fatalf("BatchGetDocuments was never called: the RPC did not reach the fake")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := fakefirestore.Start(t)
			tt.setup(srv)
			reader := &firestoreSpecReader[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]{
				client:     srv.Client(t, "specs"),
				collection: CollectionApplyDesires,
			}

			countersBefore := metricstest.CounterSnapshot(t, requestsFamily)
			histBefore := metricstest.HistogramSnapshot(t, durationFamily)

			_, err := reader.Get(context.Background(), tt.id)

			countersAfter := metricstest.CounterSnapshot(t, requestsFamily)
			histAfter := metricstest.HistogramSnapshot(t, durationFamily)

			tt.check(t, srv, err)
			metricstest.AssertCounterDelta(t, countersBefore, countersAfter, map[string]float64{
				metricstest.Key("operation", "get", "code", tt.wantCode, "database", "specs"): 1,
			})
			if got := histAfter[specGetHistogram].Count - histBefore[specGetHistogram].Count; got != 1 {
				t.Fatalf("histogram %s count delta = %d, want 1", specGetHistogram, got)
			}
		})
	}
}

// newStatusCRUD builds a status-database CRUD over the fake, for the apply collection.
func newStatusCRUD(t *testing.T, srv *fakefirestore.Server) *firestoreDesireCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire] {
	t.Helper()
	return &firestoreDesireCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]{
		client:     srv.Client(t, "status"),
		collection: CollectionApplyDesires,
	}
}

// newApplyDesire returns a desire with a document ID and a non-zero UpdateTime,
// the shape Replace needs for its LastUpdateTime precondition.
func newApplyDesire(id string) *kubeapplier.ApplyDesire {
	d := &kubeapplier.ApplyDesire{}
	d.SetDocumentID(id)
	d.SetUpdateTime(time.Now())
	return d
}

// histCount returns the sample count of one histogram child, zero when absent.
func histCount(h map[string]metricstest.HistogramSample, key string) uint64 {
	return h[key].Count
}

// statusKey is the counter series key for one {operation,code,database} triple.
func statusKey(op, code, db string) string {
	return metricstest.Key("operation", op, "code", code, "database", db)
}

func TestCRUDMetrics_StatusReplace(t *testing.T) {
	replaceHistogram := metricstest.Key("database", "status", "operation", "replace")

	tests := []struct {
		name     string
		setup    func(srv *fakefirestore.Server)
		desire   func() *kubeapplier.ApplyDesire
		wantCode string // empty: nothing recorded, no RPC
		check    func(t *testing.T, err error)
	}{
		{
			name:     "ok",
			setup:    func(*fakefirestore.Server) {},
			desire:   func() *kubeapplier.ApplyDesire { return newApplyDesire("doc-1") },
			wantCode: "OK",
			check: func(t *testing.T, err error) {
				if err != nil {
					t.Fatalf("Replace() error = %v, want nil", err)
				}
			},
		},
		{
			name:     "precondition lost",
			setup:    func(srv *fakefirestore.Server) { srv.Fail(fakefirestore.RPCCommit, codes.FailedPrecondition) },
			desire:   func() *kubeapplier.ApplyDesire { return newApplyDesire("doc-1") },
			wantCode: "FailedPrecondition",
			check: func(t *testing.T, err error) {
				if !IsPreconditionFailedError(err) {
					t.Fatalf("IsPreconditionFailedError(%v) = false, want true", err)
				}
			},
		},
		{
			name:     "not found",
			setup:    func(srv *fakefirestore.Server) { srv.Fail(fakefirestore.RPCCommit, codes.NotFound) },
			desire:   func() *kubeapplier.ApplyDesire { return newApplyDesire("doc-1") },
			wantCode: "NotFound",
			check: func(t *testing.T, err error) {
				if !IsNotFoundError(err) {
					t.Fatalf("IsNotFoundError(%v) = false, want true", err)
				}
			},
		},
		{
			name:     "permission denied",
			setup:    func(srv *fakefirestore.Server) { srv.Fail(fakefirestore.RPCCommit, codes.PermissionDenied) },
			desire:   func() *kubeapplier.ApplyDesire { return newApplyDesire("doc-1") },
			wantCode: "PermissionDenied",
			check: func(t *testing.T, err error) {
				if status.Code(err) != codes.PermissionDenied {
					t.Fatalf("status.Code(%v) = %v, want PermissionDenied", err, status.Code(err))
				}
				if IsNotFoundError(err) || IsPreconditionFailedError(err) {
					t.Fatalf("PermissionDenied was rewrapped as NotFound or FailedPrecondition: %v", err)
				}
			},
		},
		{
			name:  "encode failure is not counted",
			setup: func(*fakefirestore.Server) {},
			desire: func() *kubeapplier.ApplyDesire {
				d := newApplyDesire("doc-1")
				d.Spec.KubeContent = &runtime.RawExtension{Raw: []byte("[1,2]")}
				return d
			},
			check: func(t *testing.T, err error) {
				if err == nil {
					t.Fatalf("Replace() error = nil, want an encode error")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := fakefirestore.Start(t)
			tt.setup(srv)
			crud := newStatusCRUD(t, srv)

			countersBefore := metricstest.CounterSnapshot(t, requestsFamily)
			histBefore := metricstest.HistogramSnapshot(t, durationFamily)

			_, err := crud.Replace(context.Background(), tt.desire())

			countersAfter := metricstest.CounterSnapshot(t, requestsFamily)
			histAfter := metricstest.HistogramSnapshot(t, durationFamily)

			tt.check(t, err)
			want := map[string]float64{}
			wantHist := uint64(0)
			if tt.wantCode != "" {
				want[statusKey("replace", tt.wantCode, "status")] = 1
				wantHist = 1
			} else if got := srv.Calls(fakefirestore.RPCCommit); got != 0 {
				t.Fatalf("Commit calls = %d, want 0: an encode failure must not reach Firestore", got)
			}
			metricstest.AssertCounterDelta(t, countersBefore, countersAfter, want)
			if got := histCount(histAfter, replaceHistogram) - histCount(histBefore, replaceHistogram); got != wantHist {
				t.Fatalf("histogram %s count delta = %d, want %d", replaceHistogram, got, wantHist)
			}
		})
	}
}

// --- Measurement helpers ---

// observed holds registry snapshots taken around one measured action.
type observed struct {
	countersBefore, countersAfter map[string]float64
	histBefore, histAfter         map[string]metricstest.HistogramSample
}

// measure snapshots the Firestore families, runs fn once, and snapshots again.
func measure(t *testing.T, fn func()) observed {
	t.Helper()
	o := observed{
		countersBefore: metricstest.CounterSnapshot(t, requestsFamily),
		histBefore:     metricstest.HistogramSnapshot(t, durationFamily),
	}
	fn()
	o.countersAfter = metricstest.CounterSnapshot(t, requestsFamily)
	o.histAfter = metricstest.HistogramSnapshot(t, durationFamily)
	return o
}

// assertRecorded fails unless exactly want moved the counter and the named
// histogram child gained wantHist samples.
func (o observed) assertRecorded(t *testing.T, want map[string]float64, histKey string, wantHist uint64) {
	t.Helper()
	metricstest.AssertCounterDelta(t, o.countersBefore, o.countersAfter, want)
	if got := histCount(o.histAfter, histKey) - histCount(o.histBefore, histKey); got != wantHist {
		t.Fatalf("histogram %s count delta = %d, want %d", histKey, got, wantHist)
	}
}

// assertNothing fails when any counter series moved or any histogram child grew.
func (o observed) assertNothing(t *testing.T) {
	t.Helper()
	metricstest.AssertCounterDelta(t, o.countersBefore, o.countersAfter, map[string]float64{})
	for k, after := range o.histAfter {
		if after.Count != o.histBefore[k].Count {
			t.Fatalf("histogram %s count delta = %d, want 0", k, after.Count-o.histBefore[k].Count)
		}
	}
}

func newSpecReader(t *testing.T, srv *fakefirestore.Server) *firestoreSpecReader[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire] {
	t.Helper()
	return &firestoreSpecReader[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]{
		client:     srv.Client(t, "specs"),
		collection: CollectionApplyDesires,
	}
}

// undecodable is a stored document whose spec field cannot decode into the
// ApplyDesire spec struct, so snapshotToDesire fails after a successful RPC.
func undecodable() map[string]*firestorepb.Value {
	return map[string]*firestorepb.Value{"spec": fakefirestore.StringValue("not-a-map")}
}

func histKey(db, op string) string {
	return metricstest.Key("database", db, "operation", op)
}

// --- Spec List ---

func TestCRUDMetrics_SpecList(t *testing.T) {
	tests := []struct {
		name      string
		setup     func(srv *fakefirestore.Server)
		wantCode  string
		wantItems int
		wantErr   bool
	}{
		{
			name:     "empty collection",
			setup:    func(*fakefirestore.Server) {},
			wantCode: "OK",
		},
		{
			name: "two documents count once",
			setup: func(srv *fakefirestore.Server) {
				srv.PutDocument("specs", CollectionApplyDesires, "doc-1", nil)
				srv.PutDocument("specs", CollectionApplyDesires, "doc-2", nil)
			},
			wantCode:  "OK",
			wantItems: 2,
		},
		{
			name:     "permission denied",
			setup:    func(srv *fakefirestore.Server) { srv.Fail(fakefirestore.RPCRunQuery, codes.PermissionDenied) },
			wantCode: "PermissionDenied",
			wantErr:  true,
		},
		{
			name: "decode failure after OK RPC counts OK",
			setup: func(srv *fakefirestore.Server) {
				srv.PutDocument("specs", CollectionApplyDesires, "doc-1", undecodable())
			},
			wantCode: "OK",
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := fakefirestore.Start(t)
			tt.setup(srv)
			reader := newSpecReader(t, srv)

			var items []*kubeapplier.ApplyDesire
			var err error
			o := measure(t, func() { items, err = reader.List(context.Background()) })

			if (err != nil) != tt.wantErr {
				t.Fatalf("List() error = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr && len(items) != tt.wantItems {
				t.Fatalf("List() returned %d items, want %d", len(items), tt.wantItems)
			}
			o.assertRecorded(t, map[string]float64{statusKey("list", tt.wantCode, "specs"): 1}, histKey("specs", "list"), 1)
		})
	}
}

// --- Status Get ---

func TestCRUDMetrics_StatusGet(t *testing.T) {
	tests := []struct {
		name     string
		setup    func(srv *fakefirestore.Server)
		wantCode string
		check    func(t *testing.T, err error)
	}{
		{
			name:     "found",
			setup:    func(srv *fakefirestore.Server) { srv.PutDocument("status", CollectionApplyDesires, "doc-1", nil) },
			wantCode: "OK",
			check: func(t *testing.T, err error) {
				if err != nil {
					t.Fatalf("Get() error = %v, want nil", err)
				}
			},
		},
		{
			name:     "missing is NotFound",
			setup:    func(*fakefirestore.Server) {},
			wantCode: "NotFound",
			check: func(t *testing.T, err error) {
				if !IsNotFoundError(err) {
					t.Fatalf("IsNotFoundError(%v) = false, want true", err)
				}
			},
		},
		{
			name:     "permission denied",
			setup:    func(srv *fakefirestore.Server) { srv.Fail(fakefirestore.RPCBatchGetDocuments, codes.PermissionDenied) },
			wantCode: "PermissionDenied",
			check: func(t *testing.T, err error) {
				if status.Code(err) != codes.PermissionDenied || IsNotFoundError(err) {
					t.Fatalf("Get() error = %v, want PermissionDenied and not NotFound", err)
				}
			},
		},
		{
			name: "decode failure after OK RPC counts OK",
			setup: func(srv *fakefirestore.Server) {
				srv.PutDocument("status", CollectionApplyDesires, "doc-1", undecodable())
			},
			wantCode: "OK",
			check: func(t *testing.T, err error) {
				if err == nil {
					t.Fatalf("Get() error = nil, want a decode error")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := fakefirestore.Start(t)
			tt.setup(srv)
			crud := newStatusCRUD(t, srv)

			var err error
			o := measure(t, func() { _, err = crud.Get(context.Background(), "doc-1") })

			tt.check(t, err)
			o.assertRecorded(t, map[string]float64{statusKey("get", tt.wantCode, "status"): 1}, histKey("status", "get"), 1)
		})
	}
}

// --- Status List ---

func TestCRUDMetrics_StatusList(t *testing.T) {
	tests := []struct {
		name     string
		setup    func(srv *fakefirestore.Server)
		wantCode string
		wantErr  bool
	}{
		{
			name:     "ok",
			setup:    func(srv *fakefirestore.Server) { srv.PutDocument("status", CollectionApplyDesires, "doc-1", nil) },
			wantCode: "OK",
		},
		{
			name:     "permission denied",
			setup:    func(srv *fakefirestore.Server) { srv.Fail(fakefirestore.RPCRunQuery, codes.PermissionDenied) },
			wantCode: "PermissionDenied",
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := fakefirestore.Start(t)
			tt.setup(srv)
			crud := newStatusCRUD(t, srv)

			var err error
			o := measure(t, func() { _, err = crud.List(context.Background()) })

			if (err != nil) != tt.wantErr {
				t.Fatalf("List() error = %v, wantErr %v", err, tt.wantErr)
			}
			o.assertRecorded(t, map[string]float64{statusKey("list", tt.wantCode, "status"): 1}, histKey("status", "list"), 1)
		})
	}
}

// --- Status Create ---

func TestCRUDMetrics_StatusCreate(t *testing.T) {
	tests := []struct {
		name     string
		setup    func(srv *fakefirestore.Server)
		desire   func() *kubeapplier.ApplyDesire
		wantCode string // empty: nothing recorded and no Commit RPC
		check    func(t *testing.T, err error)
	}{
		{
			name:     "ok",
			setup:    func(*fakefirestore.Server) {},
			desire:   func() *kubeapplier.ApplyDesire { return newApplyDesire("doc-1") },
			wantCode: "OK",
			check: func(t *testing.T, err error) {
				if err != nil {
					t.Fatalf("Create() error = %v, want nil", err)
				}
			},
		},
		{
			name:     "already exists",
			setup:    func(srv *fakefirestore.Server) { srv.Fail(fakefirestore.RPCCommit, codes.AlreadyExists) },
			desire:   func() *kubeapplier.ApplyDesire { return newApplyDesire("doc-1") },
			wantCode: "AlreadyExists",
			check: func(t *testing.T, err error) {
				if status.Code(err) != codes.AlreadyExists {
					t.Fatalf("status.Code(%v) = %v, want AlreadyExists", err, status.Code(err))
				}
			},
		},
		{
			name:   "empty document id is not counted",
			setup:  func(*fakefirestore.Server) {},
			desire: func() *kubeapplier.ApplyDesire { return newApplyDesire("") },
			check: func(t *testing.T, err error) {
				if err == nil {
					t.Fatalf("Create() error = nil, want a validation error")
				}
			},
		},
		{
			name:  "encode failure is not counted",
			setup: func(*fakefirestore.Server) {},
			desire: func() *kubeapplier.ApplyDesire {
				d := newApplyDesire("doc-1")
				d.Spec.KubeContent = &runtime.RawExtension{Raw: []byte("[1,2]")}
				return d
			},
			check: func(t *testing.T, err error) {
				if err == nil {
					t.Fatalf("Create() error = nil, want an encode error")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := fakefirestore.Start(t)
			tt.setup(srv)
			crud := newStatusCRUD(t, srv)

			var err error
			o := measure(t, func() { _, err = crud.Create(context.Background(), tt.desire()) })

			tt.check(t, err)
			if tt.wantCode == "" {
				o.assertNothing(t)
				if got := srv.Calls(fakefirestore.RPCCommit); got != 0 {
					t.Fatalf("Commit calls = %d, want 0", got)
				}
				return
			}
			o.assertRecorded(t, map[string]float64{statusKey("create", tt.wantCode, "status"): 1}, histKey("status", "create"), 1)
		})
	}
}

// --- Status Delete ---

func TestCRUDMetrics_StatusDelete(t *testing.T) {
	tests := []struct {
		name     string
		setup    func(srv *fakefirestore.Server)
		wantCode string
		wantErr  bool
	}{
		{name: "ok", setup: func(*fakefirestore.Server) {}, wantCode: "OK"},
		{
			name:     "permission denied",
			setup:    func(srv *fakefirestore.Server) { srv.Fail(fakefirestore.RPCCommit, codes.PermissionDenied) },
			wantCode: "PermissionDenied",
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := fakefirestore.Start(t)
			tt.setup(srv)
			crud := newStatusCRUD(t, srv)

			var err error
			o := measure(t, func() { err = crud.Delete(context.Background(), "doc-1") })

			if (err != nil) != tt.wantErr {
				t.Fatalf("Delete() error = %v, wantErr %v", err, tt.wantErr)
			}
			o.assertRecorded(t, map[string]float64{statusKey("delete", tt.wantCode, "status"): 1}, histKey("status", "delete"), 1)
		})
	}
}

// --- Context errors ---

func TestCRUDMetrics_ContextErrors(t *testing.T) {
	t.Run("cancelled context records Canceled", func(t *testing.T) {
		srv := fakefirestore.Start(t)
		crud := newStatusCRUD(t, srv)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		var err error
		o := measure(t, func() { _, err = crud.List(ctx) })

		if err == nil {
			t.Fatalf("List() error = nil, want a cancellation error")
		}
		o.assertRecorded(t, map[string]float64{statusKey("list", "Canceled", "status"): 1}, histKey("status", "list"), 1)
	})

	t.Run("expired deadline records DeadlineExceeded", func(t *testing.T) {
		srv := fakefirestore.Start(t)
		reader := newSpecReader(t, srv)
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()

		var err error
		o := measure(t, func() { _, err = reader.Get(ctx, "doc-1") })

		if err == nil {
			t.Fatalf("Get() error = nil, want a deadline error")
		}
		o.assertRecorded(t, map[string]float64{statusKey("get", "DeadlineExceeded", "specs"): 1}, histKey("specs", "get"), 1)
	})
}

// --- Latency ---

func TestCRUDMetrics_Latency(t *testing.T) {
	srv := fakefirestore.Start(t)
	srv.Delay(fakefirestore.RPCRunQuery, 150*time.Millisecond)
	reader := newSpecReader(t, srv)
	key := histKey("specs", "list")

	o := measure(t, func() {
		if _, err := reader.List(context.Background()); err != nil {
			t.Fatalf("List() error = %v", err)
		}
	})

	before, after := o.histBefore[key], o.histAfter[key]
	if got := after.Count - before.Count; got != 1 {
		t.Fatalf("count delta = %d, want 1", got)
	}
	// Only a lower bound is asserted. An upper bound on a wall-clock delay would
	// fail whenever setup or scheduling adds enough time to push the call past
	// the next bucket, even though the instrumentation is correct.
	if got := after.Buckets[0.1] - before.Buckets[0.1]; got != 0 {
		t.Fatalf("le=0.1 delta = %d, want 0: a 150 ms call must not land at or below 100 ms", got)
	}
}

// --- Repeated calls ---

func TestCRUDMetrics_RepeatedCallsCountEach(t *testing.T) {
	srv := fakefirestore.Start(t)
	crud := newStatusCRUD(t, srv)

	o := measure(t, func() {
		for range 2 {
			if err := crud.Delete(context.Background(), "doc-1"); err != nil {
				t.Fatalf("Delete() error = %v", err)
			}
		}
	})

	o.assertRecorded(t, map[string]float64{statusKey("delete", "OK", "status"): 2}, histKey("status", "delete"), 2)
}

// --- Constant pinning ---

// TestMetricsCollectionConstants keeps the collection names duplicated in the
// metrics package equal to the ones the database package really uses.
func TestMetricsCollectionConstants(t *testing.T) {
	pairs := []struct {
		name    string
		metrics metrics.Collection
		db      string
	}{
		{"applydesires", metrics.CollectionApplyDesires, CollectionApplyDesires},
		{"deletedesires", metrics.CollectionDeleteDesires, CollectionDeleteDesires},
		{"readdesires", metrics.CollectionReadDesires, CollectionReadDesires},
	}
	for _, p := range pairs {
		if string(p.metrics) != p.db {
			t.Errorf("%s: metrics constant %q != database constant %q", p.name, p.metrics, p.db)
		}
	}
}
