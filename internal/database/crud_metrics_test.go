package database

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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
