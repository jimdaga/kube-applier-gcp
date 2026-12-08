package read_desire_manager

import (
	"context"
	"testing"

	"github.com/openshift-online/kube-applier-gcp/internal/database/listertesting"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics/metricstest"
	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
)

// --- Sync Metrics Tests ---

func TestManagerSyncOnce_Metrics_Launch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	crud := listertesting.NewFakeCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire]()
	if _, err := crud.Create(ctx, newReadDesire(t, configMapTarget("x"))); err != nil {
		t.Fatalf("create: %v", err)
	}
	factory := &recordingFakeFactory{}
	c := newTestController(crud, factory, nil)
	defer c.stopAll()
	defer cancel()

	before := metricstest.SyncSnapshot(t)
	if err := c.SyncOnce(ctx, testKey()); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	<-factory.fakes[0].started
	after := metricstest.SyncSnapshot(t)

	metricstest.AssertSyncIncrement(t, before, after, "read", "success", "NoErrors")
}
