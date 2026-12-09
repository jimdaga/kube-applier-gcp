package delete_desire

import (
	"context"
	"errors"
	"net/http"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

func TestSyncOnce_Metrics_SuccessTargetAbsent(t *testing.T) {
	ctx := context.Background()
	dyn := fakeDynamic(t, map[schema.GroupVersionResource]string{configMapGVR: "ConfigMapList"})

	specCRUD := listertesting.NewFakeCRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire]()
	statusCRUD := listertesting.NewFakeCRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire]()
	created, err := specCRUD.Create(ctx, newDeleteDesire(t, "cm1", configMapTarget("cm1")))
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	c := &DeleteDesireController{
		specFetcher: &deleteDesireSpecFetcher{reader: specCRUD},
		dyn:         dyn,
		writer: desirestatuswriter.New[kubeapplier.DeleteDesire, keys.DeleteDesireKey, *kubeapplier.DeleteDesire](
			&deleteDesireStatusFetcher{crud: statusCRUD}, &deleteDesireReplacer{crud: statusCRUD}, &deleteDesireCreator{crud: statusCRUD},
		),
	}

	before := metricstest.SyncSnapshot(t)
	if err := c.SyncOnce(ctx, mustKey(t, created)); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	after := metricstest.SyncSnapshot(t)

	metricstest.AssertSyncIncrement(t, before, after, "delete", "success", "NoErrors")
}

// stubSpecReader is a database.SpecReader whose Get returns the configured pair,
// or panics with panicValue when that is non-nil.
type stubSpecReader struct {
	desire     *kubeapplier.DeleteDesire
	err        error
	panicValue any
}

func (r stubSpecReader) Get(context.Context, string) (*kubeapplier.DeleteDesire, error) {
	if r.panicValue != nil {
		panic(r.panicValue)
	}
	return r.desire, r.err
}

func (r stubSpecReader) List(context.Context) ([]*kubeapplier.DeleteDesire, error) {
	return nil, nil
}

// errStatusWriter fails every status write with err.
type errStatusWriter struct{ err error }

func (w errStatusWriter) UpdateStatus(context.Context, keys.DeleteDesireKey, desirestatuswriter.MutateFunc[kubeapplier.DeleteDesire]) error {
	return w.err
}

// failingDeleteCRUD fails Delete with err and otherwise behaves as the embedded FakeCRUD.
type failingDeleteCRUD struct {
	*listertesting.FakeCRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire]
	err error
}

func (c *failingDeleteCRUD) Delete(context.Context, string) error { return c.err }

func internalErr() error {
	return &apierrors.StatusError{ErrStatus: metav1.Status{
		Status: metav1.StatusFailure, Code: http.StatusInternalServerError,
		Reason: metav1.StatusReasonInternalError, Message: "internal",
	}}
}

// syncFixture builds a controller whose spec exists, whose target is served by a
// fake dynamic client configured through setup, and which writes status through
// writer. A nil writer selects the real status writer over an in-memory database.
func syncFixture(
	t *testing.T,
	target kubeapplier.ResourceReference,
	setup func(dyn interface {
		PrependReactor(verb, resource string, reaction clienttesting.ReactionFunc)
	}),
	writer desirestatuswriter.StatusWriter[kubeapplier.DeleteDesire, keys.DeleteDesireKey],
) (*DeleteDesireController, keys.DeleteDesireKey) {
	t.Helper()
	ctx := context.Background()
	dyn := fakeDynamic(t, map[schema.GroupVersionResource]string{configMapGVR: "ConfigMapList"})
	if setup != nil {
		setup(dyn)
	}

	specCRUD := listertesting.NewFakeCRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire]()
	statusCRUD := listertesting.NewFakeCRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire]()
	created, err := specCRUD.Create(ctx, newDeleteDesire(t, "cm1", target))
	if err != nil {
		t.Fatalf("create spec: %v", err)
	}
	if writer == nil {
		writer = desirestatuswriter.New[kubeapplier.DeleteDesire, keys.DeleteDesireKey, *kubeapplier.DeleteDesire](
			&deleteDesireStatusFetcher{crud: statusCRUD}, &deleteDesireReplacer{crud: statusCRUD}, &deleteDesireCreator{crud: statusCRUD},
		)
	}
	return &DeleteDesireController{
		specFetcher: &deleteDesireSpecFetcher{reader: specCRUD},
		dyn:         dyn,
		writer:      writer,
	}, mustKey(t, created)
}

// terminatingGet makes every get return a terminating configmap.
func terminatingGet(dyn interface {
	PrependReactor(verb, resource string, reaction clienttesting.ReactionFunc)
}) {
	dyn.PrependReactor("get", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, terminatingConfigMap("cm1"), nil
	})
}

// failingDelete makes get return an existing configmap and delete fail with 500.
func failingDelete(dyn interface {
	PrependReactor(verb, resource string, reaction clienttesting.ReactionFunc)
}) {
	dyn.PrependReactor("get", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, existingConfigMap("cm1"), nil
	})
	dyn.PrependReactor("delete", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, internalErr()
	})
}

func TestSyncOnce_Metrics_WaitingForDeletion_AlreadyTerminating(t *testing.T) {
	c, key := syncFixture(t, configMapTarget("cm1"), terminatingGet, nil)

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(context.Background(), key)
	after := metricstest.SyncSnapshot(t)

	if err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	metricstest.AssertSyncIncrement(t, before, after, "delete", "success", "WaitingForDeletion")
}

func TestSyncOnce_Metrics_WaitingForDeletion_PostDeletePresent(t *testing.T) {
	c, key := syncFixture(t, configMapTarget("cm1"), func(dyn interface {
		PrependReactor(verb, resource string, reaction clienttesting.ReactionFunc)
	}) {
		getCount := 0
		dyn.PrependReactor("get", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
			getCount++
			if getCount == 1 {
				return true, existingConfigMap("cm1"), nil
			}
			return true, terminatingConfigMap("cm1"), nil
		})
		dyn.PrependReactor("delete", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, nil
		})
	}, nil)

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(context.Background(), key)
	after := metricstest.SyncSnapshot(t)

	if err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	metricstest.AssertSyncIncrement(t, before, after, "delete", "success", "WaitingForDeletion")
}

func TestSyncOnce_Metrics_SpecDeleted(t *testing.T) {
	ctx := context.Background()
	specCRUD := listertesting.NewFakeCRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire]()
	statusCRUD := listertesting.NewFakeCRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire]()
	if _, err := statusCRUD.Create(ctx, newDeleteDesire(t, "cm1", configMapTarget("cm1"))); err != nil {
		t.Fatalf("create status: %v", err)
	}
	c := &DeleteDesireController{
		specFetcher: &deleteDesireSpecFetcher{reader: specCRUD},
		cleaner: desirestatuscleanup.New[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire](
			"test", specCRUD, statusCRUD, desirestatuscleanup.Config{},
		),
	}

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(ctx, keys.DeleteDesireKey{ClusterID: "c1", Name: "cluster1--cm1"})
	after := metricstest.SyncSnapshot(t)

	if err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	metricstest.AssertSyncIncrement(t, before, after, "delete", "success", "SpecDeleted")
}

func TestSyncOnce_Metrics_SpecDeletedTwiceCountsTwice(t *testing.T) {
	ctx := context.Background()
	specCRUD := listertesting.NewFakeCRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire]()
	statusCRUD := listertesting.NewFakeCRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire]()
	if _, err := statusCRUD.Create(ctx, newDeleteDesire(t, "cm1", configMapTarget("cm1"))); err != nil {
		t.Fatalf("create status: %v", err)
	}
	c := &DeleteDesireController{
		specFetcher: &deleteDesireSpecFetcher{reader: specCRUD},
		cleaner: desirestatuscleanup.New[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire](
			"test", specCRUD, statusCRUD, desirestatuscleanup.Config{},
		),
	}
	key := keys.DeleteDesireKey{ClusterID: "c1", Name: "cluster1--cm1"}

	before := metricstest.SyncSnapshot(t)
	// The second pass finds the status already gone and must still be counted.
	for i := 0; i < 2; i++ {
		if err := c.SyncOnce(ctx, key); err != nil {
			t.Fatalf("SyncOnce pass %d: %v", i+1, err)
		}
	}
	after := metricstest.SyncSnapshot(t)

	want := metricstest.SyncKey("delete", "success", "SpecDeleted")
	if got := after[want] - before[want]; got != 2 {
		t.Fatalf("%s delta = %v, want 2", want, got)
	}
	for k, v := range after {
		if k != want && v != before[k] {
			t.Errorf("unexpected change on %s: %v -> %v", k, before[k], v)
		}
	}
}

func TestSyncOnce_Metrics_CleanupFails(t *testing.T) {
	specCRUD := listertesting.NewFakeCRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire]()
	statusCRUD := &failingDeleteCRUD{
		FakeCRUD: listertesting.NewFakeCRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire](),
		err:      errors.New("status db unavailable"),
	}
	c := &DeleteDesireController{
		specFetcher: &deleteDesireSpecFetcher{reader: specCRUD},
		cleaner: desirestatuscleanup.New[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire](
			"test", specCRUD, statusCRUD, desirestatuscleanup.Config{},
		),
	}

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(context.Background(), keys.DeleteDesireKey{ClusterID: "c1", Name: "cluster1--cm1"})
	after := metricstest.SyncSnapshot(t)

	if err == nil {
		t.Fatal("SyncOnce should return the cleanup error")
	}
	metricstest.AssertSyncIncrement(t, before, after, "delete", "error", "StatusWriteFailed")
}

func TestSyncOnce_Metrics_SpecFetchFailed(t *testing.T) {
	c := &DeleteDesireController{specFetcher: &deleteDesireSpecFetcher{
		reader: stubSpecReader{err: errors.New("specs db unavailable")},
	}}

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(context.Background(), keys.DeleteDesireKey{ClusterID: "c1", Name: "cluster1--cm1"})
	after := metricstest.SyncSnapshot(t)

	if err == nil {
		t.Fatal("SyncOnce should return the fetch error")
	}
	metricstest.AssertSyncIncrement(t, before, after, "delete", "error", "SpecFetchFailed")
}

func TestSyncOnce_Metrics_NilDesireSkipped(t *testing.T) {
	c := &DeleteDesireController{specFetcher: &deleteDesireSpecFetcher{reader: stubSpecReader{}}}

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(context.Background(), keys.DeleteDesireKey{ClusterID: "c1", Name: "cluster1--cm1"})
	after := metricstest.SyncSnapshot(t)

	if err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	metricstest.AssertSyncIncrement(t, before, after, "delete", "success", "Skipped")
}

func TestSyncOnce_Metrics_PreCheckFailed(t *testing.T) {
	c, key := syncFixture(t, kubeapplier.ResourceReference{Version: "v1", Resource: "configmaps"}, nil, nil)

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(context.Background(), key)
	after := metricstest.SyncSnapshot(t)

	var preCheck *conditions.PreCheckError
	if !errors.As(err, &preCheck) {
		t.Fatalf("want *PreCheckError, got %T: %v", err, err)
	}
	metricstest.AssertSyncIncrement(t, before, after, "delete", "error", "PreCheckFailed")
}

func TestSyncOnce_Metrics_KubeAPIError(t *testing.T) {
	c, key := syncFixture(t, configMapTarget("cm1"), func(dyn interface {
		PrependReactor(verb, resource string, reaction clienttesting.ReactionFunc)
	}) {
		dyn.PrependReactor("get", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewInternalError(errors.New("etcd down"))
		})
	}, nil)

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(context.Background(), key)
	after := metricstest.SyncSnapshot(t)

	if err == nil {
		t.Fatal("SyncOnce should return the get error")
	}
	metricstest.AssertSyncIncrement(t, before, after, "delete", "error", "KubeAPIError")
}

func TestSyncOnce_Metrics_DeleteAndStatusFail(t *testing.T) {
	statusErr := errors.New("status write failed")
	c, key := syncFixture(t, configMapTarget("cm1"), failingDelete, errStatusWriter{err: statusErr})

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(context.Background(), key)
	after := metricstest.SyncSnapshot(t)

	var statusStatusErr *apierrors.StatusError
	if !errors.As(err, &statusStatusErr) || !errors.Is(err, statusErr) {
		t.Fatalf("returned error should carry both failures, got: %v", err)
	}
	// D-04: the primary failure wins; StatusWriteFailed is not recorded as well.
	metricstest.AssertSyncIncrement(t, before, after, "delete", "error", "KubeAPIError")
}

func TestSyncOnce_Metrics_StatusWriteFailedOnly(t *testing.T) {
	statusErr := errors.New("status write failed")
	c, key := syncFixture(t, configMapTarget("cm1"), nil, errStatusWriter{err: statusErr})

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(context.Background(), key)
	after := metricstest.SyncSnapshot(t)

	if !errors.Is(err, statusErr) {
		t.Fatalf("SyncOnce should return the status error, got: %v", err)
	}
	metricstest.AssertSyncIncrement(t, before, after, "delete", "error", "StatusWriteFailed")
}

func TestSyncOnce_Metrics_WaitingForDeletionStatusWriteFails(t *testing.T) {
	statusErr := errors.New("status write failed")
	c, key := syncFixture(t, configMapTarget("cm1"), terminatingGet, errStatusWriter{err: statusErr})

	before := metricstest.SyncSnapshot(t)
	err := c.SyncOnce(context.Background(), key)
	after := metricstest.SyncSnapshot(t)

	if !errors.Is(err, statusErr) {
		t.Fatalf("SyncOnce should return the status error, got: %v", err)
	}
	// The reconcile succeeded, only the write failed.
	metricstest.AssertSyncIncrement(t, before, after, "delete", "error", "StatusWriteFailed")
}

func TestSyncOnce_Metrics_Panic(t *testing.T) {
	c := &DeleteDesireController{specFetcher: &deleteDesireSpecFetcher{
		reader: stubSpecReader{panicValue: "fetch boom"},
	}}

	var recovered any
	before := metricstest.SyncSnapshot(t)
	func() {
		defer func() { recovered = recover() }()
		_ = c.SyncOnce(context.Background(), keys.DeleteDesireKey{ClusterID: "c1", Name: "cluster1--cm1"})
	}()
	after := metricstest.SyncSnapshot(t)

	if recovered != "fetch boom" {
		t.Fatalf("recovered = %v, want the original panic value", recovered)
	}
	metricstest.AssertSyncIncrement(t, before, after, "delete", "error", "Panic")
}
