package app

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/openshift-online/kube-applier-gcp/internal/database/informers"
	"github.com/openshift-online/kube-applier-gcp/internal/database/listers"
	"github.com/openshift-online/kube-applier-gcp/internal/database/listertesting"
	"github.com/openshift-online/kube-applier-gcp/internal/statuscache"
	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/apply_desire"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/keys"
)

// --- Desire Metrics Tests ---

// noWatchListLW opts a ListWatch out of WatchList semantics. Without it an
// informer over a fake watcher never syncs, because the reflector waits for a
// bookmark the fake never sends.
type noWatchListLW struct {
	*cache.ListWatch
}

func (noWatchListLW) IsWatchListSemanticsUnSupported() bool { return true }

// fakeDesireInformers implements informers.KubeApplierInformers over three
// informers fed by in-memory lists and one fake watcher per kind.
type fakeDesireInformers struct {
	applyInformer, deleteInformer, readInformer cache.SharedIndexInformer
	applyLister                                 listers.ApplyDesireLister
	deleteLister                                listers.DeleteDesireLister
	readLister                                  listers.ReadDesireLister

	applyWatch, deleteWatch, readWatch *watch.FakeWatcher
}

var _ informers.KubeApplierInformers = (*fakeDesireInformers)(nil)

func newFakeInformer(
	example runtime.Object, list runtime.Object, w *watch.FakeWatcher, resync time.Duration,
) cache.SharedIndexInformer {
	return cache.NewSharedIndexInformerWithOptions(
		noWatchListLW{&cache.ListWatch{
			ListWithContextFunc: func(context.Context, metav1.ListOptions) (runtime.Object, error) {
				return list, nil
			},
			WatchFuncWithContext: func(context.Context, metav1.ListOptions) (watch.Interface, error) {
				return w, nil
			},
		}},
		example,
		cache.SharedIndexInformerOptions{ResyncPeriod: resync},
	)
}

func newFakeDesireInformers(
	apply []kubeapplier.ApplyDesire, del []kubeapplier.DeleteDesire, read []kubeapplier.ReadDesire,
	resync time.Duration,
) *fakeDesireInformers {
	f := &fakeDesireInformers{
		applyWatch:  watch.NewFake(),
		deleteWatch: watch.NewFake(),
		readWatch:   watch.NewFake(),
	}
	applyList := &kubeapplier.ApplyDesireList{Items: apply}
	applyList.ResourceVersion = "0"
	deleteList := &kubeapplier.DeleteDesireList{Items: del}
	deleteList.ResourceVersion = "0"
	readList := &kubeapplier.ReadDesireList{Items: read}
	readList.ResourceVersion = "0"

	f.applyInformer = newFakeInformer(&kubeapplier.ApplyDesire{}, applyList, f.applyWatch, resync)
	f.deleteInformer = newFakeInformer(&kubeapplier.DeleteDesire{}, deleteList, f.deleteWatch, resync)
	f.readInformer = newFakeInformer(&kubeapplier.ReadDesire{}, readList, f.readWatch, resync)
	f.applyLister = listers.NewApplyDesireLister(f.applyInformer.GetIndexer())
	f.deleteLister = listers.NewDeleteDesireLister(f.deleteInformer.GetIndexer())
	f.readLister = listers.NewReadDesireLister(f.readInformer.GetIndexer())
	return f
}

func (f *fakeDesireInformers) ApplyDesires() (cache.SharedIndexInformer, listers.ApplyDesireLister) {
	return f.applyInformer, f.applyLister
}

func (f *fakeDesireInformers) DeleteDesires() (cache.SharedIndexInformer, listers.DeleteDesireLister) {
	return f.deleteInformer, f.deleteLister
}

func (f *fakeDesireInformers) ReadDesires() (cache.SharedIndexInformer, listers.ReadDesireLister) {
	return f.readInformer, f.readLister
}

func (f *fakeDesireInformers) RunWithContext(ctx context.Context) {
	go f.applyInformer.RunWithContext(ctx)
	go f.deleteInformer.RunWithContext(ctx)
	go f.readInformer.RunWithContext(ctx)
	<-ctx.Done()
}

// startAndSync runs the informers until ctx is done and waits for all three
// caches to sync.
func (f *fakeDesireInformers) startAndSync(ctx context.Context) error {
	go f.RunWithContext(ctx)
	syncCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if !cache.WaitForCacheSync(syncCtx.Done(),
		f.applyInformer.HasSynced, f.deleteInformer.HasSynced, f.readInformer.HasSynced) {
		return fmt.Errorf("informer caches did not sync")
	}
	return nil
}

// seedStatusSources lists the three decorated status CRUDs, as the cleaners do
// at startup.
func seedStatusSources(ctx context.Context, db *statuscache.Client) error {
	if _, err := db.ApplyDesireStatus().List(ctx); err != nil {
		return fmt.Errorf("list apply status: %w", err)
	}
	if _, err := db.DeleteDesireStatus().List(ctx); err != nil {
		return fmt.Errorf("list delete status: %w", err)
	}
	if _, err := db.ReadDesireStatus().List(ctx); err != nil {
		return fmt.Errorf("list read status: %w", err)
	}
	return nil
}

// scrape serves reg through promhttp, as Run does, and returns the body. It
// fails the test unless the response is HTTP 200.
func scrape(t *testing.T, reg prometheus.Gatherer) string {
	t.Helper()
	rec := httptest.NewRecorder()
	promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	res := rec.Result()
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read scrape body: %v", err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("scrape status = %d, want 200; body: %s", res.StatusCode, body)
	}
	return string(body)
}

// hasLine reports whether body has a line exactly equal to line.
func hasLine(body, line string) bool {
	for _, l := range strings.Split(body, "\n") {
		if l == line {
			return true
		}
	}
	return false
}

// hasLinePrefix reports whether body has a line starting with prefix.
func hasLinePrefix(body, prefix string) bool {
	for _, l := range strings.Split(body, "\n") {
		if strings.HasPrefix(l, prefix) {
			return true
		}
	}
	return false
}

func newConfigMapApplyDesire(name string) *kubeapplier.ApplyDesire {
	d := &kubeapplier.ApplyDesire{}
	d.SetDocumentID("cluster1--" + name)
	d.Spec = kubeapplier.ApplyDesireSpec{
		ManagementCluster: "mc-1",
		ClusterID:         "cluster1",
		GroupKey:          "group-1",
		NodePoolName:      "nodepool-1",
		TargetItem: kubeapplier.ResourceReference{
			Version: "v1", Resource: "configmaps", Namespace: "default", Name: name,
		},
		KubeContent: &runtime.RawExtension{Raw: []byte(
			`{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"` + name +
				`","namespace":"default"},"data":{"key":"value"}}`)},
	}
	return d
}

func TestDesireMetrics_EndToEnd(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fakeDB := listertesting.NewFakeKubeApplierDBClient()
	created, err := fakeDB.ApplyDesireSpecsCRUD().Create(ctx, newConfigMapApplyDesire("cm1"))
	if err != nil {
		t.Fatalf("seed apply spec: %v", err)
	}
	db := statuscache.NewClient(fakeDB)

	f := newFakeDesireInformers([]kubeapplier.ApplyDesire{*created}, nil, nil, 0)
	if err := f.startAndSync(ctx); err != nil {
		t.Fatal(err)
	}

	clock := clocktesting.NewFakePassiveClock(created.GetUpdateTime().Add(90 * time.Second))
	reg := prometheus.NewRegistry()
	reg.MustRegister(newDesireCollector(clock, f, db))

	// Scrape A: informers synced but status never listed, so everything is absent.
	if body := scrape(t, reg); hasLinePrefix(body, "kube_applier_desires") ||
		hasLinePrefix(body, "kube_applier_desire_convergence_lag_seconds") {
		t.Fatalf("scrape A: want no desire series before status is seeded, got:\n%s", body)
	}

	if err := seedStatusSources(ctx, db); err != nil {
		t.Fatal(err)
	}

	// Scrape B: the apply desire has no status document yet, so it is in no
	// state, while its age shows in the lag gauge.
	body := scrape(t, reg)
	for _, line := range []string{
		`kube_applier_desire_convergence_lag_seconds{desire_type="apply"} 90`,
		`kube_applier_desires{desire_type="apply",state="successful"} 0`,
		`kube_applier_desires{desire_type="apply",state="failing"} 0`,
		`kube_applier_desires{desire_type="apply",state="degraded"} 0`,
		`kube_applier_desires{desire_type="delete",state="successful"} 0`,
		`kube_applier_desires{desire_type="read",state="successful"} 0`,
		`kube_applier_desires{desire_type="read",state="failing"} 0`,
	} {
		if !hasLine(body, line) {
			t.Errorf("scrape B: missing line %q in:\n%s", line, body)
		}
	}
	if strings.Contains(body, `desire_type="read",state="degraded"`) {
		t.Errorf("scrape B: read must never report degraded:\n%s", body)
	}

	// Reconcile the desire through the real controller, observed only via the
	// decorated status CRUD.
	gvr := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{gvr: "ConfigMapList"})
	dyn.PrependReactor("patch", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": "cm1", "namespace": "default", "generation": int64(3)},
		}}, nil
	})
	applyInformer, _ := f.ApplyDesires()
	ctl, err := apply_desire.NewApplyDesireController(
		applyInformer, dyn, db.ApplyDesireSpecs(), db.ApplyDesireStatus(), apply_desire.Config{})
	if err != nil {
		t.Fatalf("new apply controller: %v", err)
	}
	key, err := keys.ApplyDesireKeyFromDesire(created)
	if err != nil {
		t.Fatalf("derive key: %v", err)
	}
	if err := ctl.SyncOnce(ctx, key); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}

	// Scrape C: successful 1, converged.
	body = scrape(t, reg)
	for _, line := range []string{
		`kube_applier_desires{desire_type="apply",state="successful"} 1`,
		`kube_applier_desire_convergence_lag_seconds{desire_type="apply"} 0`,
	} {
		if !hasLine(body, line) {
			t.Errorf("scrape C: missing line %q in:\n%s", line, body)
		}
	}
}
