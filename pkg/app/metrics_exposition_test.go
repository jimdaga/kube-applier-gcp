package app

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	clientgometrics "k8s.io/client-go/tools/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
	utilsclock "k8s.io/utils/clock"

	"github.com/openshift-online/kube-applier-gcp/internal/database/listertesting"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics"
	"github.com/openshift-online/kube-applier-gcp/internal/statuscache"
	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/apply_desire"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/delete_desire"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/keys"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/read_desire_kubernetes"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/read_desire_manager"
)

// --- Metrics Exposition Tests ---
//
// These tests gather from the real legacyregistry, the same registry that
// serves :8081/metrics. They deliberately do not import any component-base
// provider package: the production blank import in kube_applier.go is what
// installs the workqueue, leader-election and rest-client providers, so
// removing it must turn these tests red.

// familySpec pins one exported family: its name, its metric type as printed by
// the client model ("COUNTER", "GAUGE" or "HISTOGRAM"), and its exact label names.
type familySpec struct {
	name   string
	typ    string
	labels []string
}

// projectFamilies is the strict contract for the families this project owns.
// Label names are sorted. Extra families in the gather are tolerated; renaming,
// retyping or relabelling a pinned family is not. A failure here is always a
// regression in this repository.
var projectFamilies = []familySpec{
	{"kube_applier_health", "GAUGE", nil},
	{"kube_applier_sync_total", "COUNTER", []string{"desire_type", "reason", "result"}},
	{"kube_applier_firestore_requests_total", "COUNTER", []string{"code", "database", "operation"}},
	{"kube_applier_firestore_request_duration_seconds", "HISTOGRAM", []string{"database", "operation"}},
	{"kube_applier_watch_stream_errors_total", "COUNTER", []string{"collection"}},
	{"kube_applier_desires", "GAUGE", []string{"desire_type", "state"}},
	{"kube_applier_desire_convergence_lag_seconds", "GAUGE", []string{"desire_type"}},
}

// upgradeTripwireFamilies pins families owned by k8s.io/component-base and
// client-go (the workqueue, leader-election and rest-client providers). They
// exist to prove the provider blank import in kube_applier.go is installed
// and to flag, in review, that a dependency bump changed what /metrics
// exports (REGR-01). A failure here after a Renovate bump of component-base or
// client-go is expected: review the upstream change, then update this table
// deliberately. It does not by itself indicate a bug in this repository.
var upgradeTripwireFamilies = []familySpec{
	{"leader_election_master_status", "GAUGE", []string{"name"}},
	{"leader_election_slowpath_total", "COUNTER", []string{"name"}},

	{"rest_client_exec_plugin_call_total", "COUNTER", []string{"call_status", "code"}},
	{"rest_client_exec_plugin_certificate_rotation_age", "HISTOGRAM", nil},
	{"rest_client_exec_plugin_ttl_seconds", "GAUGE", nil},
	{"rest_client_rate_limiter_duration_seconds", "HISTOGRAM", []string{"host", "verb"}},
	{"rest_client_request_duration_seconds", "HISTOGRAM", []string{"host", "verb"}},
	{"rest_client_request_retries_total", "COUNTER", []string{"code", "host", "verb"}},
	{"rest_client_request_size_bytes", "HISTOGRAM", []string{"host", "verb"}},
	{"rest_client_requests_total", "COUNTER", []string{"code", "host", "method"}},
	{"rest_client_response_size_bytes", "HISTOGRAM", []string{"host", "verb"}},
	{"rest_client_transport_ca_reload_total", "COUNTER", []string{"reason", "result"}},
	{"rest_client_transport_cache_entries", "GAUGE", nil},
	{"rest_client_transport_cache_gc_calls_total", "COUNTER", []string{"result"}},
	{"rest_client_transport_cert_rotation_gc_calls_total", "COUNTER", nil},
	{"rest_client_transport_create_calls_total", "COUNTER", []string{"result"}},

	{"workqueue_adds_total", "COUNTER", []string{"name"}},
	{"workqueue_depth", "GAUGE", []string{"name"}},
	{"workqueue_longest_running_processor_seconds", "GAUGE", []string{"name"}},
	{"workqueue_queue_duration_seconds", "HISTOGRAM", []string{"name"}},
	{"workqueue_retries_total", "COUNTER", []string{"name"}},
	{"workqueue_unfinished_work_seconds", "GAUGE", []string{"name"}},
	{"workqueue_work_duration_seconds", "HISTOGRAM", []string{"name"}},

	// The informer_* families come from client-go's FIFO metrics provider and
	// appear only for informers built with an Identifier (INFM-01). Every
	// series carries the four labels, with group and version empty (D-05).
	{"informer_queued_items", "GAUGE", []string{"group", "name", "resource", "version"}},
	{"informer_processing_latency_seconds", "HISTOGRAM", []string{"group", "name", "resource", "version"}},
	{"informer_store_resource_version", "GAUGE", []string{"group", "name", "resource", "version"}},
}

// allowedWorkqueueNames is the complete set of workqueue name label values the
// binary may export. Per-document names must never return (CARD-01).
var allowedWorkqueueNames = []string{
	"ApplyDesireController",
	"DeleteDesireController",
	"ReadDesireInformerManagingController",
	"ReadDesireKubernetesController",
}

var (
	exerciseOnce sync.Once
	exerciseErr  error
)

// exerciseMetricSources makes every pinned family appear without a cluster. It
// runs once per test binary, because registering kube_applier_health twice on
// legacyregistry would panic.
func exerciseMetricSources(t *testing.T) {
	t.Helper()
	exerciseOnce.Do(func() { exerciseErr = setupMetricSources() })
	if exerciseErr != nil {
		t.Fatalf("exercise metric sources: %v", exerciseErr)
	}
}

func newNeverRunInformer(example runtime.Object) cache.SharedIndexInformer {
	// The informer is never Run, so the list and watch funcs are never called.
	return cache.NewSharedIndexInformer(&cache.ListWatch{}, example, 0, cache.Indexers{})
}

func setupMetricSources() error {
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())

	// 1. The three controllers, which create the fixed-name queues.
	applySpecs := listertesting.NewFakeCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]()
	applyStatus := listertesting.NewFakeCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]()
	if _, err := apply_desire.NewApplyDesireController(
		newNeverRunInformer(&kubeapplier.ApplyDesire{}), dyn, applySpecs, applyStatus, apply_desire.Config{},
	); err != nil {
		return fmt.Errorf("apply controller: %w", err)
	}
	deleteSpecs := listertesting.NewFakeCRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire]()
	deleteStatus := listertesting.NewFakeCRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire]()
	if _, err := delete_desire.NewDeleteDesireController(
		newNeverRunInformer(&kubeapplier.DeleteDesire{}), dyn, deleteSpecs, deleteStatus, delete_desire.Config{},
	); err != nil {
		return fmt.Errorf("delete controller: %w", err)
	}
	readSpecs := listertesting.NewFakeCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire]()
	readStatus := listertesting.NewFakeCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire]()
	if _, err := read_desire_manager.NewReadDesireInformerManagingController(
		newNeverRunInformer(&kubeapplier.ReadDesire{}), dyn, readSpecs, readStatus, read_desire_manager.Config{},
	); err != nil {
		return fmt.Errorf("read manager: %w", err)
	}

	// 2. Three ReadDesire children. They must all report under one queue name.
	target := kubeapplier.ResourceReference{Version: "v1", Resource: "configmaps", Namespace: "default", Name: "cm"}
	for i := 0; i < 3; i++ {
		key := keys.ReadDesireKey{ClusterID: "c", NodePoolName: "n", Name: fmt.Sprintf("d%d", i)}
		if _, err := read_desire_kubernetes.NewReadDesireKubernetesController(
			key, kubeapplier.ReadDesireSpec{TargetItem: target}, time.Unix(0, 1), dyn, readStatus,
		); err != nil {
			return fmt.Errorf("read child %s: %w", key.Name, err)
		}
	}

	// 3. A leader elector that runs once against a lock already held by itself,
	// which takes the slow path and emits both leader_election_* families.
	if err := runLeaderElectorOnce(); err != nil {
		return err
	}

	// 4. One REST List retried once after a 429 with Retry-After 0.
	if err := listWithOneRetry(); err != nil {
		return err
	}

	// 5. Three rest_client families have triggers a unit test cannot run
	// deterministically: the CA-file reload check runs at most once per five
	// minutes on an unexported real clock, transport cache GC calls fire from a
	// runtime cleanup after a garbage collection Go does not guarantee, and exec
	// plugin calls need an exec credential plugin. These hooks are the adapters
	// client-go itself calls; they are noops unless the production clientgo blank
	// import installed the component-base providers, so removing that import
	// still turns the test red. This runs after step 4, which triggers
	// component-base's lazy rest_client registration.
	clientgometrics.TransportCAReloads.Increment("success", "unchanged")
	clientgometrics.TransportCacheGCCalls.Increment("deleted")
	clientgometrics.ExecPluginCalls.Increment(0, "no_error")

	// 6. The health gauge, built through the same seam Run uses.
	newHealthGauge(legacyregistry.Registerer()).Set(1)

	// Steps 7 and 8 start informers that must outlive this function, because
	// the series they publish are gathered by later tests. The context is
	// deliberately never cancelled: setupMetricSources runs once per test
	// binary and the informers die with the process.
	ctx := context.Background()

	// 7. One informer with a bounded Identifier, so informer_queued_items and
	// informer_processing_latency_seconds appear.
	if err := runIdentifiedInformer(ctx); err != nil {
		return err
	}

	// 8. The desire collector over ready fake informers and a seeded status
	// cache, registered on the registry that serves /metrics.
	return registerDesireCollector(ctx)
}

// runIdentifiedInformer runs an informer over an empty list with the apply
// desires identity and waits for it to sync.
func runIdentifiedInformer(ctx context.Context) error {
	emptyList := &kubeapplier.ApplyDesireList{}
	emptyList.ResourceVersion = "0"
	informer := cache.NewSharedIndexInformerWithOptions(
		noWatchListLW{&cache.ListWatch{
			ListWithContextFunc: func(context.Context, metav1.ListOptions) (runtime.Object, error) {
				return emptyList, nil
			},
			WatchFuncWithContext: func(context.Context, metav1.ListOptions) (watch.Interface, error) {
				return watch.NewFake(), nil
			},
		}},
		&kubeapplier.ApplyDesire{},
		cache.SharedIndexInformerOptions{Identifier: metrics.InformerIdentity(metrics.InformerApplyDesires)},
	)
	go informer.RunWithContext(ctx)

	syncCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if !cache.WaitForCacheSync(syncCtx.Done(), informer.HasSynced) {
		return fmt.Errorf("identified informer did not sync within 10s")
	}
	return nil
}

// registerDesireCollector registers newDesireCollector over three synced fake
// informers holding one ApplyDesire spec and a seeded status cache.
func registerDesireCollector(ctx context.Context) error {
	spec := newConfigMapApplyDesire("exposition")
	fakeDB := listertesting.NewFakeKubeApplierDBClient()
	created, err := fakeDB.ApplyDesireSpecsCRUD().Create(ctx, spec)
	if err != nil {
		return fmt.Errorf("seed apply spec: %w", err)
	}
	db := statuscache.NewClient(fakeDB)

	f := newFakeDesireInformers([]kubeapplier.ApplyDesire{*created}, nil, nil, 0)
	if err := f.startAndSync(ctx); err != nil {
		return err
	}
	if err := seedStatusSources(ctx, db); err != nil {
		return err
	}
	if err := legacyregistry.Registerer().Register(newDesireCollector(utilsclock.RealClock{}, f, db)); err != nil {
		return fmt.Errorf("register desire collector: %w", err)
	}
	return nil
}

// selfHeldLock is an in-memory resourcelock.Interface whose record is always
// held by its own identity.
type selfHeldLock struct {
	updates atomic.Int64
	creates atomic.Int64
}

const exposureIdentity = "exposition-test"

func (l *selfHeldLock) Get(context.Context) (*resourcelock.LeaderElectionRecord, []byte, error) {
	now := metav1.NewTime(time.Now())
	rec := resourcelock.LeaderElectionRecord{
		HolderIdentity:       exposureIdentity,
		LeaseDurationSeconds: 15,
		AcquireTime:          now,
		RenewTime:            now,
	}
	// The elector compares raw records with bytes.Equal, so they must be non-empty.
	raw, err := json.Marshal(rec)
	if err != nil {
		return nil, nil, err
	}
	return &rec, raw, nil
}

func (l *selfHeldLock) Create(context.Context, resourcelock.LeaderElectionRecord) error {
	l.creates.Add(1)
	return nil
}

func (l *selfHeldLock) Update(context.Context, resourcelock.LeaderElectionRecord) error {
	l.updates.Add(1)
	return nil
}

func (l *selfHeldLock) RecordEvent(string) {}
func (l *selfHeldLock) Identity() string   { return exposureIdentity }
func (l *selfHeldLock) Describe() string   { return exposureIdentity }

func runLeaderElectorOnce() error {
	runCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var started atomic.Bool
	le, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock:          &selfHeldLock{},
		LeaseDuration: leaderElectionLeaseDuration,
		RenewDeadline: leaderElectionRenewDeadline,
		RetryPeriod:   leaderElectionRetryPeriod,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(context.Context) {
				started.Store(true)
				cancel()
			},
			OnStoppedLeading: func() {},
		},
		Name: "kube-applier",
	})
	if err != nil {
		return fmt.Errorf("leader elector: %w", err)
	}
	le.Run(runCtx)
	if !started.Load() {
		return fmt.Errorf("leader elector never acquired before the timeout")
	}
	return nil
}

func listWithOneRetry() error {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"ConfigMapList","metadata":{"resourceVersion":"1"},"items":[]}`))
	}))
	defer server.Close()

	client, err := dynamic.NewForConfig(&rest.Config{Host: server.URL})
	if err != nil {
		return fmt.Errorf("dynamic client: %w", err)
	}
	gvr := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	if _, err := client.Resource(gvr).Namespace("default").List(context.Background(), metav1.ListOptions{}); err != nil {
		return fmt.Errorf("list configmaps: %w", err)
	}
	if got := requests.Load(); got != 2 {
		return fmt.Errorf("server saw %d requests, want 2 (one 429, one retry)", got)
	}
	return nil
}

func TestMetricsExposition_ProjectFamilies(t *testing.T) {
	assertFamilies(t, projectFamilies, "")
}

// TestMetricsExposition_UpgradeTripwire fails when a component-base or
// client-go bump changes the shape of a third-party family served on /metrics.
// See upgradeTripwireFamilies before "fixing" a failure here.
func TestMetricsExposition_UpgradeTripwire(t *testing.T) {
	assertFamilies(t, upgradeTripwireFamilies,
		" (upgrade tripwire: if k8s.io/component-base or client-go was just bumped, review the upstream metric change and update upgradeTripwireFamilies)")
}

// assertFamilies checks each spec against the real legacyregistry gather.
// hint is appended to every failure message.
func assertFamilies(t *testing.T, specs []familySpec, hint string) {
	t.Helper()
	exerciseMetricSources(t)

	mfs, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	got := make(map[string]int, len(mfs))
	for i, mf := range mfs {
		got[mf.GetName()] = i
	}

	for _, want := range specs {
		idx, ok := got[want.name]
		if !ok {
			t.Errorf("family %q is missing from /metrics%s", want.name, hint)
			continue
		}
		mf := mfs[idx]
		if typ := mf.GetType().String(); typ != want.typ {
			t.Errorf("family %q has type %s, want %s%s", want.name, typ, want.typ, hint)
		}
		wantLabels := slices.Clone(want.labels)
		sort.Strings(wantLabels)
		for _, m := range mf.GetMetric() {
			var gotLabels []string
			for _, lp := range m.GetLabel() {
				gotLabels = append(gotLabels, lp.GetName())
			}
			sort.Strings(gotLabels)
			if !slices.Equal(gotLabels, wantLabels) {
				t.Errorf("family %q has label names %v, want %v%s", want.name, gotLabels, wantLabels, hint)
				break
			}
		}
	}
}

func TestMetricsExposition_WorkqueueNamesFixed(t *testing.T) {
	exerciseMetricSources(t)

	mfs, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}

	seenInAdds := map[string]bool{}
	for _, mf := range mfs {
		if !strings.HasPrefix(mf.GetName(), "workqueue_") {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() != "name" {
					continue
				}
				if !slices.Contains(allowedWorkqueueNames, lp.GetValue()) {
					t.Errorf("family %q has workqueue name %q, want one of %v",
						mf.GetName(), lp.GetValue(), allowedWorkqueueNames)
				}
				if mf.GetName() == "workqueue_adds_total" {
					seenInAdds[lp.GetValue()] = true
				}
			}
		}
	}
	for _, name := range allowedWorkqueueNames {
		if !seenInAdds[name] {
			t.Errorf("workqueue_adds_total has no series for queue %q", name)
		}
	}
}

// TestMetricsExposition_DesireSeriesBounded asserts the desire families on the
// served registry carry exactly the enumerated label sets.
func TestMetricsExposition_DesireSeriesBounded(t *testing.T) {
	exerciseMetricSources(t)

	mfs, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}

	wantPairs := []string{
		"desire_type=apply,state=degraded", "desire_type=apply,state=failing", "desire_type=apply,state=successful",
		"desire_type=delete,state=degraded", "desire_type=delete,state=failing", "desire_type=delete,state=successful",
		"desire_type=read,state=failing", "desire_type=read,state=successful",
	}
	var gotPairs, gotLag []string
	for _, mf := range mfs {
		switch mf.GetName() {
		case "kube_applier_desires":
			for _, m := range mf.GetMetric() {
				labels := labelMap(m.GetLabel())
				gotPairs = append(gotPairs, "desire_type="+labels["desire_type"]+",state="+labels["state"])
			}
		case "kube_applier_desire_convergence_lag_seconds":
			for _, m := range mf.GetMetric() {
				gotLag = append(gotLag, labelMap(m.GetLabel())["desire_type"])
			}
		}
	}
	sort.Strings(gotPairs)
	sort.Strings(gotLag)
	if !slices.Equal(gotPairs, wantPairs) {
		t.Errorf("kube_applier_desires label pairs = %v, want exactly %v", gotPairs, wantPairs)
	}
	if want := []string{"apply", "delete", "read"}; !slices.Equal(gotLag, want) {
		t.Errorf("kube_applier_desire_convergence_lag_seconds desire_type values = %v, want %v", gotLag, want)
	}
}

// labelMap indexes label pairs by name. It is generic over the pair type so the
// test needs no direct import of the client model module.
func labelMap[P interface {
	GetName() string
	GetValue() string
}](pairs []P) map[string]string {
	out := make(map[string]string, len(pairs))
	for _, lp := range pairs {
		out[lp.GetName()] = lp.GetValue()
	}
	return out
}

// TestMetricsExposition_InformerIdentitiesBounded asserts every informer_*
// series carries one of the four enumerated identities, with group and version
// present and empty (D-05). It never asserts an informer_store_resource_version
// value, which is an opaque resource version.
func TestMetricsExposition_InformerIdentitiesBounded(t *testing.T) {
	exerciseMetricSources(t)

	mfs, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}

	allowedResources := []string{
		string(metrics.InformerApplyDesires),
		string(metrics.InformerDeleteDesires),
		string(metrics.InformerReadDesires),
		string(metrics.InformerReadDesireKubeTargets),
	}
	resourcesByFamily := map[string][]string{}
	for _, mf := range mfs {
		if !strings.HasPrefix(mf.GetName(), "informer_") {
			continue
		}
		for _, m := range mf.GetMetric() {
			labels := map[string]*string{}
			for _, lp := range m.GetLabel() {
				v := lp.GetValue()
				labels[lp.GetName()] = &v
			}
			for _, name := range []string{"group", "version"} {
				v, present := labels[name]
				if !present {
					t.Errorf("family %q series has no %q label pair", mf.GetName(), name)
				} else if *v != "" {
					t.Errorf("family %q has %s=%q, want the empty string", mf.GetName(), name, *v)
				}
			}
			if v := labels["name"]; v == nil || *v != metrics.InformerIdentityName {
				t.Errorf("family %q has name label %v, want %q", mf.GetName(), v, metrics.InformerIdentityName)
			}
			resource := labels["resource"]
			if resource == nil || !slices.Contains(allowedResources, *resource) {
				t.Errorf("family %q has resource label %v, want one of %v", mf.GetName(), resource, allowedResources)
				continue
			}
			resourcesByFamily[mf.GetName()] = append(resourcesByFamily[mf.GetName()], *resource)
		}
	}

	if !slices.Contains(resourcesByFamily["informer_queued_items"], string(metrics.InformerApplyDesires)) {
		t.Errorf("informer_queued_items has no resource=%s series; got %v",
			metrics.InformerApplyDesires, resourcesByFamily["informer_queued_items"])
	}
	if !slices.Contains(resourcesByFamily["informer_store_resource_version"], string(metrics.InformerReadDesireKubeTargets)) {
		t.Errorf("informer_store_resource_version has no resource=%s series; got %v",
			metrics.InformerReadDesireKubeTargets, resourcesByFamily["informer_store_resource_version"])
	}
}
