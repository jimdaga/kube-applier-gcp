// Package metricstest provides gather-and-diff helpers for kube-applier-gcp's
// own metrics. It is test-only and may be imported only from _test.go files.
package metricstest

import (
	"fmt"
	"sort"
	"strings"
	"testing"

	"k8s.io/component-base/metrics/legacyregistry"
)

// SyncKey builds the map key SyncSnapshot uses for one kube_applier_sync_total series.
func SyncKey(desireType, result, reason string) string {
	return fmt.Sprintf("desire_type=%s,result=%s,reason=%s", desireType, result, reason)
}

// SyncSnapshot gathers the legacyregistry and returns the current value of every
// kube_applier_sync_total series keyed by SyncKey. It fails the test when the
// family is absent, so no test can pass vacuously.
func SyncSnapshot(t testing.TB) map[string]float64 {
	t.Helper()
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather legacyregistry: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() != "kube_applier_sync_total" {
			continue
		}
		snap := map[string]float64{}
		for _, m := range mf.GetMetric() {
			labels := map[string]string{}
			for _, lp := range m.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			snap[SyncKey(labels["desire_type"], labels["result"], labels["reason"])] = m.GetCounter().GetValue()
		}
		return snap
	}
	t.Fatalf("metric family kube_applier_sync_total not found in legacyregistry")
	return nil
}

func changed(before, after map[string]float64) map[string]float64 {
	delta := map[string]float64{}
	for k, v := range after {
		if v != before[k] {
			delta[k] = v - before[k]
		}
	}
	for k, v := range before {
		if _, ok := after[k]; !ok && v != 0 {
			delta[k] = -v
		}
	}
	return delta
}

func describe(delta map[string]float64) string {
	keys := make([]string, 0, len(delta))
	for k := range delta {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s: %+g", k, delta[k]))
	}
	return "[" + strings.Join(parts, "; ") + "]"
}

// AssertSyncIncrement fails unless exactly one series changed between the two
// snapshots, by exactly 1, and that series is the one named by the arguments.
func AssertSyncIncrement(t testing.TB, before, after map[string]float64, desireType, result, reason string) {
	t.Helper()
	want := SyncKey(desireType, result, reason)
	delta := changed(before, after)
	if len(delta) != 1 || delta[want] != 1 {
		t.Fatalf("want exactly %s +1, changed series: %s", want, describe(delta))
	}
}

// AssertSyncUnchanged fails when any series differs between the two snapshots.
func AssertSyncUnchanged(t testing.TB, before, after map[string]float64) {
	t.Helper()
	if delta := changed(before, after); len(delta) != 0 {
		t.Fatalf("want no change, changed series: %s", describe(delta))
	}
}
