package charttest

import (
	"reflect"
	"regexp"
	"testing"
)

// keepFilterRegex is the exact metricRelabeling keep-filter regex rendered by
// templates/podmonitoring.yaml for the default podMonitoring.keepPrefixes.
// Prometheus relabel regexes are fully anchored (compiled as ^(?s:<regex>)$),
// so the trailing .* is required for prefix matching: a bare alternation would
// keep only series whose entire name is exactly one of the prefixes, which is
// no real series, and Cloud Monitoring would receive nothing. The filter only
// executes inside the GMP collector, so these tests are the only place a wrong
// regex can be caught before it reaches Cloud Monitoring.
const keepFilterRegex = `^(?:(kube_applier_|workqueue_|rest_client_|leader_election_|informer_|go_|process_).*)$`

// promAnchored compiles re the way Prometheus does for relabel regexes.
func promAnchored(re string) *regexp.Regexp {
	return regexp.MustCompile("^(?s:" + re + ")$")
}

// --- Keep Filter Tests ---

// TestKeepFilter checks the shipped keep regex under Prometheus anchoring.
func TestKeepFilter(t *testing.T) {
	re := promAnchored(keepFilterRegex)
	if !re.MatchString("kube_applier_desires") {
		t.Error("filter drops kube_applier_desires")
	}
	if re.MatchString("promhttp_metric_handler_requests_total") {
		t.Error("filter keeps promhttp_metric_handler_requests_total")
	}
}

// --- PodMonitoring Render Tests ---

// TestPodMonitoringRender renders the whole chart with helm in both flag
// states and checks the PodMonitoring contract structurally.
func TestPodMonitoringRender(t *testing.T) {
	t.Run("default_renders_none", func(t *testing.T) {
		docs := decodeDocs(t, mustRender(t))
		if got := docsOfKind(docs, "PodMonitoring"); len(got) != 0 {
			t.Fatalf("default render has %d PodMonitoring documents, want 0", len(got))
		}
	})

	t.Run("enabled_renders_one", func(t *testing.T) {
		docs := decodeDocs(t, mustRender(t, "--set", "podMonitoring.enabled=true"))
		pms := docsOfKind(docs, "PodMonitoring")
		if len(pms) != 1 {
			t.Fatalf("enabled render has %d PodMonitoring documents, want 1", len(pms))
		}
		pm := pms[0]
		if got := pm["apiVersion"]; got != "monitoring.googleapis.com/v1" {
			t.Errorf("apiVersion = %v, want monitoring.googleapis.com/v1", got)
		}

		deployments := docsOfKind(docs, "Deployment")
		if len(deployments) != 1 {
			t.Fatalf("render has %d Deployments, want 1", len(deployments))
		}
		dep := deployments[0]

		spec := asMap(t, pm["spec"], "PodMonitoring spec")
		endpoints := asSlice(t, spec["endpoints"], "PodMonitoring endpoints")
		if len(endpoints) != 1 {
			t.Fatalf("PodMonitoring has %d endpoints, want 1", len(endpoints))
		}
		ep := asMap(t, endpoints[0], "endpoint")
		if ep["port"] != "metrics" {
			t.Errorf("endpoint port = %v, want metrics", ep["port"])
		}
		if !deploymentHasPort(t, dep, "metrics") {
			t.Error("rendered Deployment declares no container port named metrics")
		}

		selector := asMap(t, asMap(t, spec["selector"], "selector")["matchLabels"], "matchLabels")
		depSpec := asMap(t, dep["spec"], "Deployment spec")
		tmpl := asMap(t, depSpec["template"], "pod template")
		podLabels := asMap(t, asMap(t, tmpl["metadata"], "template metadata")["labels"], "pod labels")
		if !reflect.DeepEqual(selector, podLabels) {
			t.Errorf("selector matchLabels = %v, want Deployment pod labels %v", selector, podLabels)
		}

		relabels := asSlice(t, ep["metricRelabeling"], "metricRelabeling")
		if len(relabels) == 0 {
			t.Fatal("endpoint has no metricRelabeling")
		}
		rule := asMap(t, relabels[0], "relabel rule")
		if rule["regex"] != keepFilterRegex {
			t.Errorf("rendered regex = %v, want %v", rule["regex"], keepFilterRegex)
		}
	})
}

// asMap asserts v is a JSON-style object.
func asMap(t *testing.T, v any, what string) map[string]any {
	t.Helper()
	m, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("%s is %T, want object", what, v)
	}
	return m
}

// asSlice asserts v is a JSON-style array.
func asSlice(t *testing.T, v any, what string) []any {
	t.Helper()
	s, ok := v.([]any)
	if !ok {
		t.Fatalf("%s is %T, want array", what, v)
	}
	return s
}

// deploymentHasPort reports whether any container of dep declares a
// containerPort named name.
func deploymentHasPort(t *testing.T, dep map[string]any, name string) bool {
	t.Helper()
	spec := asMap(t, dep["spec"], "Deployment spec")
	tmpl := asMap(t, spec["template"], "pod template")
	podSpec := asMap(t, tmpl["spec"], "pod spec")
	for _, c := range asSlice(t, podSpec["containers"], "containers") {
		for _, p := range asSlice(t, asMap(t, c, "container")["ports"], "ports") {
			if asMap(t, p, "port")["name"] == name {
				return true
			}
		}
	}
	return false
}
