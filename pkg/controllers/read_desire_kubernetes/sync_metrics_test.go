package read_desire_kubernetes

import (
	"context"
	"testing"
	"time"

	"github.com/openshift-online/kube-applier-gcp/internal/metrics/metricstest"
	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
)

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
