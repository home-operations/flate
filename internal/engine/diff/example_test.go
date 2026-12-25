package diff_test

import (
	"bytes"
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	appsv1 "k8s.io/api/apps/v1"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/pkg/manifest"
)

// Example compares explicitly attributed documents and retains chart metadata
// even when normalization strips the chart label from the compared manifests.
func Example() {
	parent := &manifest.HelmRelease{Namespace: "media", Name: "sonarr"}
	deployment := func(chartVer, image string) map[string]any {
		return manifesttest.Document(
			&appsv1.Deployment{
				Labels:    map[string]string{"helm.sh/chart": "app-template-" + chartVer},
				Name:      "sonarr",
				Namespace: "media",
				Spec: appsv1.DeploymentSpec{
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{Containers: []corev1.Container{{Image: image, Name: "main"}}},
					},
				},
			},
		)
	}
	base := diff.Snapshot{Manifests: []manifest.DocumentBatch{{
		Parent: parent, Documents: []map[string]any{deployment("4.0.0", "ghcr.io/home-operations/sonarr:4.0.0")},
	}}}
	head := diff.Snapshot{Manifests: []manifest.DocumentBatch{{
		Parent: parent, Documents: []map[string]any{deployment("4.1.0", "ghcr.io/home-operations/sonarr:4.1.0")},
	}}}

	comparison, err := diff.Compare(
		[]diff.Group{{Orig: base, Current: head}},
		diff.Options{Format: diff.FormatJSON, StripAttrs: diff.DefaultStripAttrs, StripFields: diff.DefaultStripFields},
	)
	if err != nil {
		panic(err)
	}
	var output bytes.Buffer
	if err := comparison.Write(&output, nil); err != nil {
		panic(err)
	}
	var report struct {
		Changes []diff.Change `json:"changes"`
	}
	if err := json.Unmarshal(output.Bytes(), &report); err != nil {
		panic(err)
	}
	{
		cValues := report.Changes
		for cIndex := range cValues {
			c := cValues[cIndex]
			fmt.Printf("%s %s %s/%s (chart %s -> %s)\n", c.Status, c.Kind, c.Namespace, c.Name, c.OldChart, c.NewChart)
		}
	}
	// Output:
	// changed Deployment media/sonarr (chart app-template-4.0.0 -> app-template-4.1.0)
}
