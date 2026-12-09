package informers

import (
	"context"
	"testing"
	"time"

	"cloud.google.com/go/firestore"
	"cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"

	"github.com/openshift-online/kube-applier-gcp/internal/database"
	"github.com/openshift-online/kube-applier-gcp/internal/database/fakefirestore"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics/metricstest"
	kubeapplier "github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
)

const (
	requestsFamily     = "kube_applier_firestore_requests_total"
	durationFamily     = "kube_applier_firestore_request_duration_seconds"
	streamErrorsFamily = "kube_applier_watch_stream_errors_total"
)

// --- Firestore List/Watch Metrics Tests ---

// newApplyListWatch builds the ApplyDesire list/watch over a real CollectionRef
// served by the fake Firestore. The closures mirror the ones in
// NewKubeApplierInformersWithResyncPeriod.
func newApplyListWatch(t *testing.T, srv *fakefirestore.Server) *cache.ListWatch {
	t.Helper()
	ref := srv.Client(t, "specs").Collection(database.CollectionApplyDesires)
	convert := func(snap *firestore.DocumentSnapshot) (runtime.Object, error) {
		return database.SnapshotToApplyDesire(snap)
	}
	list := func(items []*firestore.DocumentSnapshot) (runtime.Object, error) {
		l := &kubeapplier.ApplyDesireList{}
		l.ResourceVersion = "0"
		for _, snap := range items {
			d, err := database.SnapshotToApplyDesire(snap)
			if err != nil {
				return nil, err
			}
			l.Items = append(l.Items, *d)
		}
		return l, nil
	}
	return newDesireListWatch(ref, metrics.CollectionApplyDesires, convert, list)
}

type familySnapshots struct {
	requests     map[string]float64
	hist         map[string]metricstest.HistogramSample
	streamErrors map[string]float64
}

func snapshotFamilies(t *testing.T) familySnapshots {
	t.Helper()
	return familySnapshots{
		requests:     metricstest.CounterSnapshot(t, requestsFamily),
		hist:         metricstest.HistogramSnapshot(t, durationFamily),
		streamErrors: metricstest.CounterSnapshot(t, streamErrorsFamily),
	}
}

func histDelta(before, after familySnapshots, key string) uint64 {
	return after.hist[key].Count - before.hist[key].Count
}

func TestListWatchMetrics_Watch(t *testing.T) {
	srv := fakefirestore.Start(t)
	srv.Fail(fakefirestore.RPCListen, codes.PermissionDenied)
	lw := newApplyListWatch(t, srv)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	before := snapshotFamilies(t)
	w, err := lw.WatchWithContext(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("WatchWithContext() error = %v, want nil", err)
	}
	defer w.Stop()

	select {
	case ev, ok := <-w.ResultChan():
		if !ok {
			t.Fatalf("result channel closed before the watch.Error event")
		}
		if ev.Type != watch.Error {
			t.Fatalf("first event type = %v, want %v", ev.Type, watch.Error)
		}
		st, isStatus := ev.Object.(*metav1.Status)
		if !isStatus {
			t.Fatalf("event object = %T, want *metav1.Status", ev.Object)
		}
		if st.Code != 410 {
			t.Fatalf("event status code = %d, want 410", st.Code)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for the watch.Error event")
	}
	select {
	case _, ok := <-w.ResultChan():
		if ok {
			t.Fatalf("unexpected extra event after the watch.Error event")
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for the result channel to close")
	}
	w.Stop()
	after := snapshotFamilies(t)

	metricstest.AssertCounterDelta(t, before.requests, after.requests, map[string]float64{
		metricstest.Key("operation", "watch", "code", "OK", "database", "specs"): 1,
	})
	if got := histDelta(before, after, metricstest.Key("operation", "watch", "database", "specs")); got != 1 {
		t.Fatalf("watch histogram count delta = %d, want 1", got)
	}
	metricstest.AssertCounterDelta(t, before.streamErrors, after.streamErrors, map[string]float64{
		metricstest.Key("collection", "applydesires"): 1,
	})
}

func TestInformerList_Metrics(t *testing.T) {
	listKey := metricstest.Key("operation", "list", "database", "specs")

	t.Run("empty", func(t *testing.T) {
		srv := fakefirestore.Start(t)
		lw := newApplyListWatch(t, srv)

		before := snapshotFamilies(t)
		obj, err := lw.ListWithContext(context.Background(), metav1.ListOptions{})
		after := snapshotFamilies(t)

		if err != nil {
			t.Fatalf("ListWithContext() error = %v, want nil", err)
		}
		l, ok := obj.(*kubeapplier.ApplyDesireList)
		if !ok {
			t.Fatalf("list object = %T, want *kubeapplier.ApplyDesireList", obj)
		}
		if len(l.Items) != 0 {
			t.Fatalf("len(Items) = %d, want 0", len(l.Items))
		}
		metricstest.AssertCounterDelta(t, before.requests, after.requests, map[string]float64{
			metricstest.Key("operation", "list", "code", "OK", "database", "specs"): 1,
		})
		if got := histDelta(before, after, listKey); got != 1 {
			t.Fatalf("list histogram count delta = %d, want 1", got)
		}
	})

	t.Run("permission denied", func(t *testing.T) {
		srv := fakefirestore.Start(t)
		srv.Fail(fakefirestore.RPCRunQuery, codes.PermissionDenied)
		lw := newApplyListWatch(t, srv)

		before := snapshotFamilies(t)
		_, err := lw.ListWithContext(context.Background(), metav1.ListOptions{})
		after := snapshotFamilies(t)

		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("status.Code(%v) = %v, want PermissionDenied", err, status.Code(err))
		}
		metricstest.AssertCounterDelta(t, before.requests, after.requests, map[string]float64{
			metricstest.Key("operation", "list", "code", "PermissionDenied", "database", "specs"): 1,
		})
		if got := histDelta(before, after, listKey); got != 1 {
			t.Fatalf("list histogram count delta = %d, want 1", got)
		}
	})

	t.Run("decode failure", func(t *testing.T) {
		srv := fakefirestore.Start(t)
		srv.PutDocument("specs", database.CollectionApplyDesires, "bad", map[string]*firestorepb.Value{
			"spec": fakefirestore.StringValue("not-a-map"),
		})
		lw := newApplyListWatch(t, srv)

		before := snapshotFamilies(t)
		_, err := lw.ListWithContext(context.Background(), metav1.ListOptions{})
		after := snapshotFamilies(t)

		if err == nil {
			t.Fatalf("ListWithContext() error = nil, want a decode error")
		}
		metricstest.AssertCounterDelta(t, before.requests, after.requests, map[string]float64{
			metricstest.Key("operation", "list", "code", "OK", "database", "specs"): 1,
		})
	})
}
