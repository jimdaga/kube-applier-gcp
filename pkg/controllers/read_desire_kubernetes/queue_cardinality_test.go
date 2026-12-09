package read_desire_kubernetes

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/util/workqueue"
	// This test binary does not import pkg/app, so install the workqueue metrics
	// provider here. Without it a named queue emits no workqueue_* series.
	"k8s.io/component-base/metrics/legacyregistry"
	_ "k8s.io/component-base/metrics/prometheus/workqueue"

	"github.com/openshift-online/kube-applier-gcp/internal/database/listertesting"
	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/keys"
)

// --- Queue Cardinality Tests ---

const fixedQueueName = "ReadDesireKubernetesController"

// workqueueNameSeries gathers the legacyregistry and returns, for every
// workqueue_* family, the number of series per "name" label value. The registry
// is process-global, so callers filter to the names they own.
func workqueueNameSeries(t *testing.T) map[string]map[string]int {
	t.Helper()
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather legacyregistry: %v", err)
	}
	out := map[string]map[string]int{}
	for _, mf := range families {
		if !strings.HasPrefix(mf.GetName(), "workqueue_") {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() != "name" {
					continue
				}
				if out[mf.GetName()] == nil {
					out[mf.GetName()] = map[string]int{}
				}
				out[mf.GetName()][lp.GetValue()]++
			}
		}
	}
	return out
}

// readChildNames returns the sorted distinct name label values, across all
// workqueue_* families, that belong to this controller. The prefix only selects
// this controller's series; callers compare the result for exact equality.
func readChildNames(series map[string]map[string]int) []string {
	seen := map[string]bool{}
	for _, byName := range series {
		for name := range byName {
			if strings.HasPrefix(name, fixedQueueName) {
				seen[name] = true
			}
		}
	}
	names := make([]string, 0, len(seen))
	for n := range seen {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// fixedNameCounts returns the series count per family for the fixed queue name.
func fixedNameCounts(series map[string]map[string]int) map[string]int {
	counts := map[string]int{}
	for family, byName := range series {
		if n, ok := byName[fixedQueueName]; ok {
			counts[family] = n
		}
	}
	return counts
}

func newCardinalityChild(t *testing.T, i int) *ReadDesireKubernetesController {
	t.Helper()
	spec := kubeapplier.ReadDesireSpec{
		ClusterID:    "card-c",
		NodePoolName: "card-n",
		TargetItem: kubeapplier.ResourceReference{
			Version: "v1", Resource: "configmaps", Namespace: "default", Name: "cm",
		},
	}
	key := keys.ReadDesireKey{ClusterID: "card-c", NodePoolName: "card-n", Name: fmt.Sprintf("card-d%d", i)}
	c, err := NewReadDesireKubernetesController(
		key, spec, time.Unix(1, 0),
		dynamicfake.NewSimpleDynamicClient(runtime.NewScheme()),
		listertesting.NewFakeCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire](),
	)
	if err != nil {
		t.Fatalf("NewReadDesireKubernetesController: %v", err)
	}
	return c
}

func assertOnlyFixedName(t *testing.T, series map[string]map[string]int, when string) {
	t.Helper()
	names := readChildNames(series)
	if len(names) != 1 || names[0] != fixedQueueName {
		t.Fatalf("%s: workqueue name label values = %q, want exactly [%q]", when, names, fixedQueueName)
	}
	for _, family := range []string{"workqueue_adds_total", "workqueue_depth"} {
		if series[family][fixedQueueName] == 0 {
			t.Fatalf("%s: family %s has no series named %q; is the workqueue metrics provider installed?", when, family, fixedQueueName)
		}
	}
}

func TestQueueName_Cardinality_FixedAcrossChildren(t *testing.T) {
	children := []*ReadDesireKubernetesController{newCardinalityChild(t, 0)}

	one := workqueueNameSeries(t)
	assertOnlyFixedName(t, one, "after 1 child")
	countsOne := fixedNameCounts(one)

	for i := 1; i < 5; i++ {
		children = append(children, newCardinalityChild(t, i))
	}

	five := workqueueNameSeries(t)
	assertOnlyFixedName(t, five, "after 5 children")
	countsFive := fixedNameCounts(five)

	if fmt.Sprint(countsOne) != fmt.Sprint(countsFive) {
		t.Errorf("per-family series count changed with child count: 1 child %v, 5 children %v", countsOne, countsFive)
	}

	for family, byName := range five {
		for name := range byName {
			for _, id := range []string{"card-c", "card-n", "card-d"} {
				if strings.Contains(name, id) {
					t.Errorf("family %s has name label %q containing identifier %q", family, name, id)
				}
			}
		}
	}

	for _, c := range children {
		c.queue.ShutDown()
	}

	after := workqueueNameSeries(t)
	countsAfter := fixedNameCounts(after)
	for family := range countsFive {
		if countsAfter[family] == 0 {
			t.Errorf("family %s lost its %q series after shutting every child queue down", family, fixedQueueName)
		}
	}
	assertOnlyFixedName(t, after, "after shutting down every child")
}

// fixedQueueDepth returns the current value of the shared workqueue_depth
// series for the fixed queue name.
func fixedQueueDepth(t *testing.T) float64 {
	t.Helper()
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather legacyregistry: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() != "workqueue_depth" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "name" && lp.GetValue() == fixedQueueName {
					return m.GetGauge().GetValue()
				}
			}
		}
	}
	t.Fatalf("workqueue_depth has no series named %q; is the workqueue metrics provider installed?", fixedQueueName)
	return 0
}

// TestRun_RetiredChildLeavesNoDepthBehind pins that a child stopped with a key
// still queued does not leave that key counted in the shared workqueue_depth
// series. The key is re-added while a pass is in flight, as an informer event
// would, and the pass then fails because the context was cancelled, so the
// worker exits without taking the key again.
func TestRun_RetiredChildLeavesNoDepthBehind(t *testing.T) {
	desire := newReadDesire(t, configMapTarget("cm1"))
	key := testKey()
	writer := blockingWriter{started: make(chan struct{}), release: make(chan struct{})}
	c := &ReadDesireKubernetesController{
		key:            key,
		spec:           desire.Spec,
		target:         desire.Spec.TargetItem,
		specUpdateTime: desire.GetUpdateTime(),
		namespaced:     true,
		informer:       syncedInformer(),
		fetcher:        &readDesireStatusFetcher{crud: crudWithDesire(t, desire)},
		writer:         writer,
		queue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[keys.ReadDesireKey](),
			workqueue.TypedRateLimitingQueueConfig[keys.ReadDesireKey]{Name: QueueName},
		),
	}
	before := fixedQueueDepth(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		c.Run(ctx)
	}()

	select {
	case <-writer.started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not start a pass")
	}
	// The key is being processed, so this Add marks it dirty and counts it.
	c.queue.Add(key)
	cancel()
	// Wait for shutdown to begin so the release below is the only thing
	// the worker is waiting for.
	for deadline := time.Now().Add(5 * time.Second); !c.queue.ShuttingDown(); {
		if time.Now().After(deadline) {
			close(writer.release)
			t.Fatal("queue did not begin shutdown")
		}
		time.Sleep(time.Millisecond)
	}
	close(writer.release)

	select {
	case <-runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}
	if got := fixedQueueDepth(t); got != before {
		t.Errorf("workqueue_depth{name=%q} = %v after the child stopped, want %v: a retired child left its queued key counted", fixedQueueName, got, before)
	}
}
