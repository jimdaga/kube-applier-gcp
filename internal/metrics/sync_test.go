package metrics

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/component-base/metrics/legacyregistry"

	"github.com/openshift-online/kube-applier-gcp/internal/metrics/metricstest"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/conditions"
)

// --- Sync Counter Tests ---

// syncWith runs one simulated SyncOnce: the RecordSync defer is registered
// directly, set is applied to the outcome, and retErr is returned.
func syncWith(dt DesireType, set func(*SyncOutcome), retErr error) (out error) {
	var o SyncOutcome
	defer RecordSync(dt, &o, &out)
	if set != nil {
		set(&o)
	}
	return retErr
}

// expectedSeries is the full pre-initialized set, written as literals so a
// renamed constant fails a test.
var expectedSeries = map[string]bool{}

func init() {
	add := func(dt string, result string, reasons ...string) {
		for _, r := range reasons {
			expectedSeries[metricstest.SyncKey(dt, result, r)] = true
		}
	}
	for _, dt := range []string{"apply", "read"} {
		add(dt, "success", "NoErrors", "Skipped", "SpecDeleted")
		add(dt, "error", "KubeAPIError", "PreCheckFailed", "StatusWriteFailed", "SpecFetchFailed", "Panic")
	}
	add("delete", "success", "NoErrors", "WaitingForDeletion", "Skipped", "SpecDeleted")
	add("delete", "error", "KubeAPIError", "PreCheckFailed", "StatusWriteFailed", "SpecFetchFailed", "Panic")
}

func TestSyncTotal_PreInitializedCombinations(t *testing.T) {
	snap := metricstest.SyncSnapshot(t)
	if len(expectedSeries) != 25 {
		t.Fatalf("test table has %d keys, want 25", len(expectedSeries))
	}
	var missing, extra []string
	for k := range expectedSeries {
		if _, ok := snap[k]; !ok {
			missing = append(missing, k)
		}
	}
	for k := range snap {
		if !expectedSeries[k] {
			extra = append(extra, k)
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	if len(missing) > 0 || len(extra) > 0 {
		t.Fatalf("series set mismatch\nmissing: %v\nextra: %v", missing, extra)
	}
}

func TestRecordSync_EachValidReason(t *testing.T) {
	success := map[string]bool{"NoErrors": true, "WaitingForDeletion": true, "Skipped": true, "SpecDeleted": true}
	for dt, reasons := range validReasons {
		for _, r := range reasons {
			t.Run(string(dt)+"/"+string(r), func(t *testing.T) {
				wantResult := "error"
				if success[string(r)] {
					wantResult = "success"
				}
				before := metricstest.SyncSnapshot(t)
				syncWith(dt, func(o *SyncOutcome) { o.Set(r) }, nil)
				after := metricstest.SyncSnapshot(t)
				metricstest.AssertSyncIncrement(t, before, after, string(dt), wantResult, string(r))
			})
		}
	}
}

func TestRecordSync_PanicRecordedAndRepanicked(t *testing.T) {
	panicking := func() {
		var o SyncOutcome
		var err error
		defer RecordSync(DesireTypeApply, &o, &err)
		panic("boom")
	}
	var recovered any
	before := metricstest.SyncSnapshot(t)
	func() {
		defer func() { recovered = recover() }()
		panicking()
	}()
	after := metricstest.SyncSnapshot(t)

	if recovered != "boom" {
		t.Fatalf("recovered = %v, want the original panic value %q", recovered, "boom")
	}
	metricstest.AssertSyncIncrement(t, before, after, "apply", "error", "Panic")
}

func TestRecordSync_PanicAfterSetRecordsOnlyPanic(t *testing.T) {
	panicking := func() {
		var o SyncOutcome
		var err error
		defer RecordSync(DesireTypeDelete, &o, &err)
		o.Set(ReasonNoErrors)
		panic("late boom")
	}
	before := metricstest.SyncSnapshot(t)
	func() {
		defer func() { _ = recover() }()
		panicking()
	}()
	after := metricstest.SyncSnapshot(t)
	metricstest.AssertSyncIncrement(t, before, after, "delete", "error", "Panic")
}

func TestRecordSync_Discard(t *testing.T) {
	before := metricstest.SyncSnapshot(t)
	syncWith(DesireTypeRead, func(o *SyncOutcome) { o.Set(ReasonKubeAPIError); o.Discard() }, errors.New("context canceled"))
	after := metricstest.SyncSnapshot(t)
	metricstest.AssertSyncUnchanged(t, before, after)
}

func TestRecordSync_UnsetOutcomeFallsBack(t *testing.T) {
	t.Run("nil error records NoErrors", func(t *testing.T) {
		before := metricstest.SyncSnapshot(t)
		syncWith(DesireTypeApply, nil, nil)
		after := metricstest.SyncSnapshot(t)
		metricstest.AssertSyncIncrement(t, before, after, "apply", "success", "NoErrors")
	})
	t.Run("non-nil error records KubeAPIError", func(t *testing.T) {
		before := metricstest.SyncSnapshot(t)
		syncWith(DesireTypeApply, nil, errors.New("unclassified"))
		after := metricstest.SyncSnapshot(t)
		metricstest.AssertSyncIncrement(t, before, after, "apply", "error", "KubeAPIError")
	})
	t.Run("nil outcome is treated as unset", func(t *testing.T) {
		before := metricstest.SyncSnapshot(t)
		func() {
			var err error
			defer RecordSync(DesireTypeRead, nil, &err)
		}()
		after := metricstest.SyncSnapshot(t)
		metricstest.AssertSyncIncrement(t, before, after, "read", "success", "NoErrors")
	})
}

func TestRecordSync_TwicePerKeyCountsTwice(t *testing.T) {
	before := metricstest.SyncSnapshot(t)
	for range 2 {
		syncWith(DesireTypeApply, func(o *SyncOutcome) { o.Set(ReasonSpecFetchFailed) }, errors.New("specs db unavailable"))
	}
	after := metricstest.SyncSnapshot(t)

	key := metricstest.SyncKey("apply", "error", "SpecFetchFailed")
	if got := after[key] - before[key]; got != 2 {
		t.Fatalf("%s delta = %v, want 2", key, got)
	}
	for k, v := range after {
		if k != key && v != before[k] {
			t.Errorf("unexpected change on %s: %v -> %v", k, before[k], v)
		}
	}
}

func TestRecordSync_ConcurrentWorkers(t *testing.T) {
	const okWorkers, errWorkers = 40, 24
	before := metricstest.SyncSnapshot(t)
	var wg sync.WaitGroup
	for i := 0; i < okWorkers+errWorkers; i++ {
		wg.Add(1)
		go func(failing bool) {
			defer wg.Done()
			if failing {
				syncWith(DesireTypeApply, func(o *SyncOutcome) { o.Set(ReasonKubeAPIError) }, errors.New("apply failed"))
				return
			}
			syncWith(DesireTypeApply, func(o *SyncOutcome) { o.Set(ReasonNoErrors) }, nil)
		}(i >= okWorkers)
	}
	wg.Wait()
	after := metricstest.SyncSnapshot(t)

	okKey := metricstest.SyncKey("apply", "success", "NoErrors")
	errKey := metricstest.SyncKey("apply", "error", "KubeAPIError")
	if got := after[okKey] - before[okKey]; got != okWorkers {
		t.Errorf("%s delta = %v, want %d", okKey, got, okWorkers)
	}
	if got := after[errKey] - before[errKey]; got != errWorkers {
		t.Errorf("%s delta = %v, want %d", errKey, got, errWorkers)
	}
	for k, v := range after {
		if k != okKey && k != errKey && v != before[k] {
			t.Errorf("unexpected change on %s: %v -> %v", k, before[k], v)
		}
	}
}

func TestReasonForError(t *testing.T) {
	base := errors.New("x")
	tests := []struct {
		name string
		err  error
		want Reason
	}{
		{"pre-check", conditions.NewPreCheckError(base), ReasonPreCheckFailed},
		{"wrapped pre-check", fmt.Errorf("wrap: %w", conditions.NewPreCheckError(base)), ReasonPreCheckFailed},
		{"plain", base, ReasonKubeAPIError},
		{"wrapped plain", fmt.Errorf("server-side apply: %w", base), ReasonKubeAPIError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ReasonForError(tt.err); got != tt.want {
				t.Errorf("ReasonForError = %q, want %q", got, tt.want)
			}
		})
	}

	// The metric reason must equal the reason conditions.SetSuccessful writes
	// into the condition, for wrapped and unwrapped errors alike.
	for _, err := range []error{
		conditions.NewPreCheckError(base),
		fmt.Errorf("wrap: %w", conditions.NewPreCheckError(base)),
		base,
		fmt.Errorf("wrap: %w", base),
	} {
		var conds []metav1.Condition
		conditions.SetSuccessful(&conds, err)
		if len(conds) != 1 {
			t.Fatalf("SetSuccessful wrote %d conditions, want 1", len(conds))
		}
		if got := string(ReasonForError(err)); got != conds[0].Reason {
			t.Errorf("ReasonForError(%T) = %q, condition reason = %q", err, got, conds[0].Reason)
		}
	}
}

func TestSyncTotal_LabelValuesFromFixedSets(t *testing.T) {
	allowed := map[string]map[string]bool{
		"desire_type": {"apply": true, "delete": true, "read": true},
		"result":      {"success": true, "error": true},
		"reason": {
			"NoErrors": true, "WaitingForDeletion": true, "Skipped": true, "SpecDeleted": true,
			"KubeAPIError": true, "PreCheckFailed": true, "StatusWriteFailed": true,
			"SpecFetchFailed": true, "Panic": true,
		},
	}
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	found := false
	for _, mf := range families {
		if mf.GetName() != "kube_applier_sync_total" {
			continue
		}
		found = true
		for _, m := range mf.GetMetric() {
			if len(m.GetLabel()) != 3 {
				t.Errorf("series has %d labels, want exactly 3", len(m.GetLabel()))
			}
			for _, lp := range m.GetLabel() {
				set, ok := allowed[lp.GetName()]
				if !ok {
					t.Errorf("unexpected label name %q", lp.GetName())
					continue
				}
				if !set[lp.GetValue()] {
					t.Errorf("label %s has value %q outside the fixed set", lp.GetName(), lp.GetValue())
				}
			}
		}
	}
	if !found {
		t.Fatal("kube_applier_sync_total not gathered")
	}
}
