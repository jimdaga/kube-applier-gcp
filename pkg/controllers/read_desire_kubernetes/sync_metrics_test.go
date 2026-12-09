package read_desire_kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/cache"

	"github.com/openshift-online/kube-applier-gcp/internal/database/listertesting"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics/metricstest"
	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/desirestatuswriter"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/keys"
)

// erroringStore returns a configured triple from GetByKey.
type erroringStore struct {
	cache.Store
	obj    any
	exists bool
	err    error
}

func (s erroringStore) GetByKey(string) (any, bool, error) { return s.obj, s.exists, s.err }

// stubStatusCRUD lets a test make the status document Get panic or fail.
type stubStatusCRUD struct {
	*listertesting.FakeCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire]
	panicValue any
	getErr     error
}

func (s *stubStatusCRUD) Get(ctx context.Context, documentID string) (*kubeapplier.ReadDesire, error) {
	if s.panicValue != nil {
		panic(s.panicValue)
	}
	if s.getErr != nil {
		return nil, s.getErr
	}
	return s.FakeCRUD.Get(ctx, documentID)
}

// metricsController builds a controller over the given informer, status CRUD
// and writer, targeting configmap cm1.
func metricsController(t *testing.T, informer cache.SharedIndexInformer, crud *stubStatusCRUD, writer desirestatuswriter.StatusWriter[kubeapplier.ReadDesire, keys.ReadDesireKey]) *ReadDesireKubernetesController {
	t.Helper()
	desire := newReadDesire(t, configMapTarget("cm1"))
	return &ReadDesireKubernetesController{
		key:            testKey(),
		spec:           desire.Spec,
		target:         configMapTarget("cm1"),
		specUpdateTime: time.Unix(1, 0),
		namespaced:     true,
		informer:       informer,
		fetcher:        &readDesireStatusFetcher{crud: crud},
		writer:         writer,
	}
}

func stubCRUD(t *testing.T) *stubStatusCRUD {
	t.Helper()
	desire := newReadDesire(t, configMapTarget("cm1"))
	return &stubStatusCRUD{FakeCRUD: crudWithDesire(t, desire)}
}

func erroringInformer(obj any, exists bool, err error) cache.SharedIndexInformer {
	return &fakeInformer{indexer: erroringStore{obj: obj, exists: exists, err: err}, synced: true}
}

// syncDelta runs one SyncOnce and returns the before/after snapshots and its error.
func syncDelta(t *testing.T, ctx context.Context, c *ReadDesireKubernetesController) (before, after map[string]float64, err error) {
	t.Helper()
	before = metricstest.SyncSnapshot(t)
	err = c.SyncOnce(ctx)
	after = metricstest.SyncSnapshot(t)
	return before, after, err
}

// --- Sync Metrics Tests ---

func TestSyncOnce_Metrics_TargetExists(t *testing.T) {
	cm := testConfigMap("cm1")
	desire := newReadDesire(t, configMapTarget("cm1"))
	statusDesire := desire.DeepCopy()
	statusDesire.Spec = kubeapplier.ReadDesireSpec{}
	writer := &recordingWriter{desire: statusDesire}

	c := &ReadDesireKubernetesController{
		key:            testKey(),
		spec:           desire.Spec,
		target:         configMapTarget("cm1"),
		specUpdateTime: time.Unix(1, 0),
		namespaced:     true,
		informer:       syncedInformer(cm),
		fetcher:        &readDesireStatusFetcher{crud: crudWithDesire(t, desire)},
		writer:         writer,
	}

	before := metricstest.SyncSnapshot(t)
	if err := c.SyncOnce(context.Background()); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	after := metricstest.SyncSnapshot(t)

	metricstest.AssertSyncIncrement(t, before, after, "read", "success", "NoErrors")
}

func TestSyncOnce_Metrics_ByteEqualNoErrors(t *testing.T) {
	cm := testConfigMap("cm1")
	cmJSON, _ := json.Marshal(cm)
	desire := newReadDesire(t, configMapTarget("cm1"))
	desire.Status.KubeContent = &runtime.RawExtension{Raw: cmJSON}
	writer := &recordingWriter{desire: desire}

	c := metricsController(t, syncedInformer(cm), &stubStatusCRUD{FakeCRUD: crudWithDesire(t, desire)}, writer)
	before, after, err := syncDelta(t, context.Background(), c)
	if err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	metricstest.AssertSyncIncrement(t, before, after, "read", "success", "NoErrors")
}

func TestSyncOnce_Metrics_NotSyncedSkipped(t *testing.T) {
	c := metricsController(t, unsyncedInformer(), stubCRUD(t), &recordingWriter{})
	before, after, err := syncDelta(t, context.Background(), c)
	if err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	metricstest.AssertSyncIncrement(t, before, after, "read", "success", "Skipped")
}

func TestSyncOnce_Metrics_StatusFetchFailed(t *testing.T) {
	crud := stubCRUD(t)
	crud.getErr = errors.New("status db unavailable")
	c := metricsController(t, syncedInformer(testConfigMap("cm1")), crud, &recordingWriter{})
	before, after, err := syncDelta(t, context.Background(), c)
	if err == nil {
		t.Fatal("expected error")
	}
	metricstest.AssertSyncIncrement(t, before, after, "read", "error", "StatusWriteFailed")
}

func TestSyncOnce_Metrics_ReadCacheError(t *testing.T) {
	desire := newReadDesire(t, configMapTarget("cm1"))
	writer := &recordingWriter{desire: desire}
	c := metricsController(t, erroringInformer(nil, false, errors.New("cache read failed")), stubCRUD(t), writer)
	before, after, err := syncDelta(t, context.Background(), c)
	if err != nil {
		t.Fatalf("SyncOnce returns the status write result, got %v", err)
	}
	metricstest.AssertSyncIncrement(t, before, after, "read", "error", "KubeAPIError")
}

func TestSyncOnce_Metrics_UnexpectedCachedType(t *testing.T) {
	desire := newReadDesire(t, configMapTarget("cm1"))
	writer := &recordingWriter{desire: desire}
	c := metricsController(t, erroringInformer("not-an-object", true, nil), stubCRUD(t), writer)
	before, after, err := syncDelta(t, context.Background(), c)
	if err != nil {
		t.Fatalf("SyncOnce returns the status write result, got %v", err)
	}
	metricstest.AssertSyncIncrement(t, before, after, "read", "error", "PreCheckFailed")
}

func TestSyncOnce_Metrics_MarshalError(t *testing.T) {
	bad := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "cm1", "namespace": "default"},
		"data":     map[string]any{"bad": math.NaN()},
	}}
	desire := newReadDesire(t, configMapTarget("cm1"))
	writer := &recordingWriter{desire: desire}
	c := metricsController(t, syncedInformer(bad), stubCRUD(t), writer)
	before, after, err := syncDelta(t, context.Background(), c)
	if err != nil {
		t.Fatalf("SyncOnce returns the status write result, got %v", err)
	}
	metricstest.AssertSyncIncrement(t, before, after, "read", "error", "KubeAPIError")
}

func TestSyncOnce_Metrics_StatusWriteFailed(t *testing.T) {
	c := metricsController(t, syncedInformer(testConfigMap("cm1")), stubCRUD(t), errorWriter{err: errors.New("status write failed")})
	before, after, err := syncDelta(t, context.Background(), c)
	if err == nil {
		t.Fatal("expected error")
	}
	metricstest.AssertSyncIncrement(t, before, after, "read", "error", "StatusWriteFailed")
}

func TestSyncOnce_Metrics_ReadCacheAndStatusWriteFail(t *testing.T) {
	c := metricsController(t, erroringInformer(nil, false, errors.New("cache read failed")), stubCRUD(t), errorWriter{err: errors.New("status write failed")})
	before, after, err := syncDelta(t, context.Background(), c)
	if err == nil {
		t.Fatal("expected error")
	}
	// The condition-derived reason wins over the write failure (D-04).
	metricstest.AssertSyncIncrement(t, before, after, "read", "error", "KubeAPIError")
}

func TestSyncOnce_Metrics_CancelledContextNotCounted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c := metricsController(t, syncedInformer(testConfigMap("cm1")), stubCRUD(t), errorWriter{err: context.Canceled})
	before, after, err := syncDelta(t, ctx, c)
	if err == nil {
		t.Fatal("expected error")
	}
	metricstest.AssertSyncUnchanged(t, before, after)
}

func TestSyncOnce_Metrics_CancelledContextNilReturnCounted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c := metricsController(t, unsyncedInformer(), stubCRUD(t), &recordingWriter{})
	before, after, err := syncDelta(t, ctx, c)
	if err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	metricstest.AssertSyncIncrement(t, before, after, "read", "success", "Skipped")
}

func TestSyncOnce_Metrics_Panic(t *testing.T) {
	crud := stubCRUD(t)
	crud.panicValue = "status boom"
	c := metricsController(t, syncedInformer(testConfigMap("cm1")), crud, &recordingWriter{})

	before := metricstest.SyncSnapshot(t)
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = c.SyncOnce(context.Background())
	}()
	after := metricstest.SyncSnapshot(t)

	if recovered != "status boom" {
		t.Fatalf("recovered = %v, want %q", recovered, "status boom")
	}
	metricstest.AssertSyncIncrement(t, before, after, "read", "error", "Panic")
}

func TestSyncOnce_Metrics_PanicWithCancelledContextCounted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	crud := stubCRUD(t)
	crud.panicValue = "status boom"
	c := metricsController(t, syncedInformer(testConfigMap("cm1")), crud, &recordingWriter{})

	before := metricstest.SyncSnapshot(t)
	func() {
		defer func() { _ = recover() }()
		_ = c.SyncOnce(ctx)
	}()
	after := metricstest.SyncSnapshot(t)

	// A panic has no return value, so the D-08 discard does not apply.
	metricstest.AssertSyncIncrement(t, before, after, "read", "error", "Panic")
}
