package delete_desire

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/openshift-online/kube-applier-gcp/internal/database/listertesting"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics/metricstest"
	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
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
