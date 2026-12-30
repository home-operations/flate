package resourceset_test

import (
	"errors"
	"testing"

	"sigs.k8s.io/kustomize/api/types"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRender_ListItems(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name:      "list",
		Namespace: "default",
		ResourcesTemplate: manifesttest.YAML(
			manifesttest.List(
				manifesttest.ConfigMap("", "first", nil),
				manifesttest.ConfigMap("", "second", nil),
				manifesttest.ConfigMap("", "first", nil),
				&corev1.ConfigMap{
					Name:        "excluded",
					Annotations: map[string]string{"fluxcd.controlplane.io/reconcile": "disabled"},
				},
			),
		),
	}
	docs, _, err := renderProviders(rs, nil, nil)
	assert.NoError(t, err)
	names := make([]string, 0, len(docs))
	for _, doc := range docs {
		metadata := manifest.DocMetadata(doc.Document)
		name, ns := metadata.Name, metadata.Namespace
		names = append(names, name)
		assert.ErrorIf(t, ns != "", "namespace = %q", ns)
	}
	assert.Diff(t, names, []string{"first", "second"})
	items := func(entries ...any) string {
		return manifesttest.YAML(map[string][]any{"items": entries})
	}
	directive := &metav1.PartialObjectMetadata{
		APIVersion: types.KustomizationVersion,
		Kind:       types.KustomizationKind,
		Name:       "directive",
	}
	nested := manifesttest.Document(manifesttest.List(manifesttest.ConfigMap("", "nested", nil)))
	delete(nested, "apiVersion")
	for _, tc := range []struct {
		name, template string
		count          int
		wantErr        bool
	}{
		{"ordinary missing name", manifesttest.YAML(manifesttest.ConfigMap("", "", nil)), 0, false},
		{"ordinary missing kind", manifesttest.YAML(&metav1.PartialObjectMetadata{APIVersion: corev1.SchemeGroupVersion.String(), Name: "excluded"}), 0, false},
		{"ordinary missing apiVersion", manifesttest.YAML(&metav1.PartialObjectMetadata{Kind: manifest.KindConfigMap, Name: "excluded"}), 0, false},
		{"mixed case directive", manifesttest.YAML(&metav1.PartialObjectMetadata{APIVersion: types.KustomizationVersion, Kind: "kUsToMiZaTiOn", Name: "excluded"}), 0, false},
		{"non directive group", manifesttest.Manifests(&metav1.PartialObjectMetadata{APIVersion: "another.example/v1", Kind: "Kustomization", Name: "kept"}), 1, false},
		{"items without suffix", items(manifesttest.Document(manifesttest.ConfigMap("", "item", nil))), 1, false},
		{"suffix without items", manifesttest.Manifests(&metav1.PartialObjectMetadata{APIVersion: "example.test/v1", Kind: "WidgetList", Name: "ordinary"}), 1, false},
		{"typed incomplete items", manifesttest.YAML(&corev1.ConfigMapList{Items: []corev1.ConfigMap{{Name: "kindless"}, {APIVersion: "v1", Kind: "ConfigMap"}}}), 2, false},
		{"nested list stays wrapped", items(nested), 1, false},
		{"directive item survives", items(manifesttest.Document(directive)), 1, false},
		{"invalid YAML", manifesttest.YAML(manifesttest.ConfigMap("", "invalid", nil)) + "[unterminated", 0, true},
		{"null member", items(nil), 0, true},
		{"scalar member", items("plain"), 0, true},
	} {
		t.Run(
			tc.name,
			func(t *testing.T) { t.Parallel(); testRenderListItemsCase(t, &tc) },
		)
	}
}

func testRenderListItemsCase(t *testing.T, testCaseInput *struct {
	name     string
	template string
	count    int
	wantErr  bool
},
) {
	t.Helper()

	candidate := &manifest.ResourceSet{
		Name:              "boundary",
		Namespace:         "apps",
		ResourcesTemplate: testCaseInput.template,
	}
	got, _, err := renderProviders(candidate, nil, nil)
	if testCaseInput.wantErr {
		assert.FatalIf(
			t,
			!errors.Is(err, manifest.ErrInput) || !errors.Is(err, manifest.ErrFlux),
			"error = %v, want classified malformed list error",
			err,
		)
		return
	}
	assert.NoError(t, err)
	assert.Equal(t, len(got), testCaseInput.count)
	if testCaseInput.name == "typed incomplete items" && len(got) == 2 {
		assert.Equal(t, manifest.DocKind(got[0].Document), "")
		assert.Equal(t, manifest.DocAPIVersion(got[0].Document), "")
		metadata2 := manifest.DocMetadata(got[1].Document)
		name := metadata2.Name
		assert.Equal(t, name, "")
	}
	if testCaseInput.name == "nested list stays wrapped" && len(got) == 1 {
		assert.Equal(t, manifest.DocKind(got[0].Document), "List")
		assert.Equal(t, len(got[0].Document["items"].([]any)), 1)
	}
}
