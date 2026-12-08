package database

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/openshift-online/kube-applier-gcp/internal/database/fakefirestore"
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
