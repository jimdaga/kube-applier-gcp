package apply_desire

import (
	"context"
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clienttesting "k8s.io/client-go/testing"

	"github.com/openshift-online/kube-applier-gcp/internal/database/listertesting"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics/metricstest"
	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/conditions"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/desirestatuscleanup"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/desirestatuswriter"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/keys"
)

// --- Sync Metrics Tests ---

func TestSyncOnce_Metrics_Success(t *testing.T) {
	ctx := context.Background()
	gvr := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	dyn := fakeDynamic(t, map[schema.GroupVersionResource]string{gvr: "ConfigMapList"})
	dyn.PrependReactor("patch", "configmaps", func(action clienttesting.Action) (bool, runtime.Object, error) {
		return true, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": "cm1", "namespace": "default", "generation": int64(3)},
		}}, nil
	})

	specCRUD := listertesting.NewFakeCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]()
	statusCRUD := listertesting.NewFakeCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]()
	d := newApplyDesire(t, "cm1", configMapTarget("cm1"), validConfigMapJSON("cm1"))
	created, err := specCRUD.Create(ctx, d)
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	c := &ApplyDesireController{
		specFetcher: &applyDesireSpecFetcher{reader: specCRUD},
		dyn:         dyn,
		writer: desirestatuswriter.New[kubeapplier.ApplyDesire, keys.ApplyDesireKey, *kubeapplier.ApplyDesire](
			&applyDesireStatusFetcher{crud: statusCRUD}, &applyDesireReplacer{crud: statusCRUD}, &applyDesireCreator{crud: statusCRUD},
		),
	}

	before := metricstest.SyncSnapshot(t)
	if err := c.SyncOnce(ctx, mustKey(t, created)); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	after := metricstest.SyncSnapshot(t)

	metricstest.AssertSyncIncrement(t, before, after, "apply", "success", "NoErrors")
}

// nilFetcher returns (nil, nil), the "no desire" shape.
type nilFetcher struct{}

func (nilFetcher) Fetch(context.Context, keys.ApplyDesireKey) (*kubeapplier.ApplyDesire, error) {
	return nil, nil
}

// panicFetcher panics with the configured value.
type panicFetcher struct{ value any }

func (f panicFetcher) Fetch(context.Context, keys.ApplyDesireKey) (*kubeapplier.ApplyDesire, error) {
	panic(f.value)
}

// errStatusWriter fails every status write with err.
type errStatusWriter struct{ err error }

func (w errStatusWriter) UpdateStatus(context.Context, keys.ApplyDesireKey, desirestatuswriter.MutateFunc[kubeapplier.ApplyDesire]) error {
	return w.err
}

// failingDeleteCRUD fails Delete with err and otherwise behaves as the embedded FakeCRUD.
type failingDeleteCRUD struct {
	*listertesting.FakeCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]
	err error
}

func (c *failingDeleteCRUD) Delete(context.Context, string) error { return c.err }

// patchReactor makes every configmap SSA patch return err, or a generation-1
// object when err is nil.
func patchReactor(err error) clienttesting.ReactionFunc {
	return func(clienttesting.Action) (bool, runtime.Object, error) {
		if err != nil {
			return true, nil, err
		}
		return true, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": "cm1", "namespace": "default", "generation": int64(1)},
		}}, nil
	}
}

// syncFixture builds a controller whose spec exists in specCRUD, applies through
// a fake dynamic client using reactor, and writes status through writer. A nil
// writer selects the real status writer over a fresh in-memory status database.
func syncFixture(
	t *testing.T,
	target kubeapplier.ResourceReference,
	reactor clienttesting.ReactionFunc,
	writer desirestatuswriter.StatusWriter[kubeapplier.ApplyDesire, keys.ApplyDesireKey],
) (*ApplyDesireController, keys.ApplyDesireKey) {
	t.Helper()
	ctx := context.Background()
	gvr := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	dyn := fakeDynamic(t, map[schema.GroupVersionResource]string{gvr: "ConfigMapList"})
	dyn.PrependReactor("patch", "configmaps", reactor)

	specCRUD := listertesting.NewFakeCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]()
	statusCRUD := listertesting.NewFakeCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]()
	created, err := specCRUD.Create(ctx, newApplyDesire(t, "cm1", target, validConfigMapJSON("cm1")))
	if err != nil {
		t.Fatalf("create spec: %v", err)
	}
	if writer == nil {
		writer = desirestatuswriter.New[kubeapplier.ApplyDesire, keys.ApplyDesireKey, *kubeapplier.ApplyDesire](
			&applyDesireStatusFetcher{crud: statusCRUD}, &applyDesireReplacer{crud: statusCRUD}, &applyDesireCreator{crud: statusCRUD},
		)
	}
	return &ApplyDesireController{
		specFetcher: &applyDesireSpecFetcher{reader: specCRUD},
		dyn:         dyn,
		writer:      writer,
	}, mustKey(t, created)
}

func TestSyncOnce_Metrics_SpecDeleted(t *testing.T) {
	ctx := context.Background()
	specCRUD := listertesting.NewFakeCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]()
	statusCRUD := listertesting.NewFakeCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]()
	if _, err := statusCRUD.Create(ctx, newApplyDesire(t, "cm1", configMapTarget("cm1"), validConfigMapJSON("cm1"))); err != nil {
		t.Fatalf("create status: %v", err)
	}
	c := &ApplyDesireController{
		specFetcher: &applyDesireSpecFetcher{reader: specCRUD},
		cleaner: desirestatuscleanup.New[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire](
			"test", specCRUD, statusCRUD, desirestatuscleanup.Config{},
		),
	}

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(ctx, keys.ApplyDesireKey{ClusterID: "c1", Name: "cluster1--cm1"})
	after := metricstest.SyncSnapshot(t)

	if err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	metricstest.AssertSyncIncrement(t, before, after, "apply", "success", "SpecDeleted")
}

func TestSyncOnce_Metrics_CleanupFails(t *testing.T) {
	ctx := context.Background()
	specCRUD := listertesting.NewFakeCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]()
	statusCRUD := &failingDeleteCRUD{
		FakeCRUD: listertesting.NewFakeCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire](),
		err:      errors.New("status db unavailable"),
	}
	c := &ApplyDesireController{
		specFetcher: &applyDesireSpecFetcher{reader: specCRUD},
		cleaner: desirestatuscleanup.New[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire](
			"test", specCRUD, statusCRUD, desirestatuscleanup.Config{},
		),
	}

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(ctx, keys.ApplyDesireKey{ClusterID: "c1", Name: "cluster1--cm1"})
	after := metricstest.SyncSnapshot(t)

	if err == nil {
		t.Fatal("SyncOnce should return the cleanup error")
	}
	metricstest.AssertSyncIncrement(t, before, after, "apply", "error", "StatusWriteFailed")
}

func TestSyncOnce_Metrics_SpecFetchFailed(t *testing.T) {
	c := &ApplyDesireController{specFetcher: &errFetcher{err: errors.New("specs db unavailable")}}

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(context.Background(), keys.ApplyDesireKey{ClusterID: "c1", Name: "cluster1--cm1"})
	after := metricstest.SyncSnapshot(t)

	if err == nil {
		t.Fatal("SyncOnce should return the fetch error")
	}
	metricstest.AssertSyncIncrement(t, before, after, "apply", "error", "SpecFetchFailed")
}

func TestSyncOnce_Metrics_NilDesireSkipped(t *testing.T) {
	c := &ApplyDesireController{specFetcher: nilFetcher{}}

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(context.Background(), keys.ApplyDesireKey{ClusterID: "c1", Name: "cluster1--cm1"})
	after := metricstest.SyncSnapshot(t)

	if err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	metricstest.AssertSyncIncrement(t, before, after, "apply", "success", "Skipped")
}

func TestSyncOnce_Metrics_PreCheckFailed(t *testing.T) {
	c, key := syncFixture(t, kubeapplier.ResourceReference{Version: "v1", Resource: "configmaps"}, patchReactor(nil), nil)

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(context.Background(), key)
	after := metricstest.SyncSnapshot(t)

	var preCheck *conditions.PreCheckError
	if !errors.As(err, &preCheck) {
		t.Fatalf("want *PreCheckError, got %T: %v", err, err)
	}
	metricstest.AssertSyncIncrement(t, before, after, "apply", "error", "PreCheckFailed")
}

func TestSyncOnce_Metrics_KubeAPIError(t *testing.T) {
	c, key := syncFixture(t, configMapTarget("cm1"), patchReactor(apierrors.NewInternalError(errors.New("etcd down"))), nil)

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(context.Background(), key)
	after := metricstest.SyncSnapshot(t)

	if err == nil {
		t.Fatal("SyncOnce should return the apply error")
	}
	metricstest.AssertSyncIncrement(t, before, after, "apply", "error", "KubeAPIError")
}

func TestSyncOnce_Metrics_ApplyAndStatusFail(t *testing.T) {
	applyErr := apierrors.NewInternalError(errors.New("etcd down"))
	statusErr := errors.New("status write failed")
	c, key := syncFixture(t, configMapTarget("cm1"), patchReactor(applyErr), errStatusWriter{err: statusErr})

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(context.Background(), key)
	after := metricstest.SyncSnapshot(t)

	if !errors.Is(err, applyErr) || !errors.Is(err, statusErr) {
		t.Fatalf("returned error should carry both failures, got: %v", err)
	}
	// D-04: the primary failure wins; StatusWriteFailed is not recorded as well.
	metricstest.AssertSyncIncrement(t, before, after, "apply", "error", "KubeAPIError")
}

func TestSyncOnce_Metrics_StatusWriteFailedOnly(t *testing.T) {
	statusErr := errors.New("status write failed")
	c, key := syncFixture(t, configMapTarget("cm1"), patchReactor(nil), errStatusWriter{err: statusErr})

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(context.Background(), key)
	after := metricstest.SyncSnapshot(t)

	if !errors.Is(err, statusErr) {
		t.Fatalf("SyncOnce should return the status error, got: %v", err)
	}
	metricstest.AssertSyncIncrement(t, before, after, "apply", "error", "StatusWriteFailed")
}

func TestSyncOnce_Metrics_Panic(t *testing.T) {
	c := &ApplyDesireController{specFetcher: panicFetcher{value: "fetch boom"}}

	var recovered any
	before := metricstest.SyncSnapshot(t)
	func() {
		defer func() { recovered = recover() }()
		err := c.SyncOnce(context.Background(), keys.ApplyDesireKey{ClusterID: "c1", Name: "cluster1--cm1"})
		t.Errorf("SyncOnce returned %v, want a panic", err)
	}()
	after := metricstest.SyncSnapshot(t)

	if recovered != "fetch boom" {
		t.Fatalf("recovered = %v, want the original panic value", recovered)
	}
	metricstest.AssertSyncIncrement(t, before, after, "apply", "error", "Panic")
}

func TestSyncOnce_Metrics_RetriedFailureCountsEachPass(t *testing.T) {
	fetchErr := errors.New("specs db unavailable")
	c := &ApplyDesireController{specFetcher: &errFetcher{err: fetchErr}}
	key := keys.ApplyDesireKey{ClusterID: "c1", Name: "cluster1--cm1"}

	before := metricstest.SyncSnapshot(t)
	// Each failed pass must hand the error back to the workqueue, which is what
	// keeps the key retry-eligible; the second pass proves the first did not
	// mark it as handled.
	for pass := 1; pass <= 2; pass++ {
		if err := c.SyncOnce(context.Background(), key); !errors.Is(err, fetchErr) {
			t.Fatalf("pass %d: SyncOnce error = %v, want the injected fetch error", pass, err)
		}
	}
	after := metricstest.SyncSnapshot(t)

	want := metricstest.SyncKey("apply", "error", "SpecFetchFailed")
	if got := after[want] - before[want]; got != 2 {
		t.Fatalf("%s delta = %v, want 2", want, got)
	}
	for k, v := range after {
		if k != want && v != before[k] {
			t.Errorf("unexpected change on %s: %v -> %v", k, before[k], v)
		}
	}
}
