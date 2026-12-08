package charttest

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"testing"

	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
)

// chartPath is the chart under test, relative to this package's directory
// (go test runs with the package directory as the working directory).
const chartPath = "../../charts/kube-applier-gcp"

// requiredSets are the values every render needs: deployment.yaml fails the
// whole render when mcProjectId, mcName or image.tag is unset.
var requiredSets = []string{
	"--set", "mcProjectId=p",
	"--set", "mcName=m",
	"--set", "image.tag=t",
}

// helmBin returns the helm binary to use: HELM_BIN when set, else the one on
// PATH. When helm is missing it fails the test if REQUIRE_HELM is "1" and
// skips it otherwise.
func helmBin(t *testing.T) string {
	t.Helper()
	if p := os.Getenv("HELM_BIN"); p != "" {
		return p
	}
	p, err := exec.LookPath("helm")
	if err != nil {
		if os.Getenv("REQUIRE_HELM") == "1" {
			t.Fatal("helm not found on PATH and REQUIRE_HELM=1")
		}
		t.Skip("helm not found on PATH; skipping render test (set REQUIRE_HELM=1 to fail instead)")
	}
	return p
}

// renderChart runs helm template over the whole chart with the required
// values plus the caller's raw helm flags, and returns the combined output
// and the command error. The whole chart is rendered because --show-only
// fails when a gated template renders nothing.
func renderChart(t *testing.T, args ...string) (string, error) {
	t.Helper()
	all := append([]string{"template", "ka", chartPath}, requiredSets...)
	all = append(all, args...)
	out, err := exec.CommandContext(t.Context(), helmBin(t), all...).CombinedOutput()
	return string(out), err
}

// mustRender is renderChart that fails the test on a render error.
func mustRender(t *testing.T, args ...string) string {
	t.Helper()
	out, err := renderChart(t, args...)
	if err != nil {
		t.Fatalf("helm template: %v\n%s", err, out)
	}
	return out
}

// decodeDocs decodes a multi-document helm render into maps, skipping
// documents that hold only comments (they decode to nil).
func decodeDocs(t *testing.T, rendered string) []map[string]any {
	t.Helper()
	dec := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader([]byte(rendered)), 4096)
	var docs []map[string]any
	for {
		var doc map[string]any
		if err := dec.Decode(&doc); err != nil {
			if errors.Is(err, io.EOF) {
				return docs
			}
			t.Fatalf("decode rendered chart: %v", err)
		}
		if doc != nil {
			docs = append(docs, doc)
		}
	}
}

// docsOfKind returns the documents whose kind equals kind.
func docsOfKind(docs []map[string]any, kind string) []map[string]any {
	var out []map[string]any
	for _, d := range docs {
		if k, _ := d["kind"].(string); k == kind {
			out = append(out, d)
		}
	}
	return out
}
