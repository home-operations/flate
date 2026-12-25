package loader

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestFinalizeIndex_MixedKustomizationDataFile(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"mixed", "mixed_producer", "duplicate_record", "duplicate_store_object"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			testFinalizeIndexMixedKustomizationDataFileCase(
				t,
				&mode,
			)
		},
		)
	}
}

func testFinalizeIndexMixedKustomizationDataFileCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	root := t.TempDir()
	testutil.WriteManifests(t, root, "flux/ks.yaml", manifesttest.Kustomization("flux-system", "owner", "./apps"))
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "apps", Resources: []string{"bundle.yaml"}}),
	)
	bundle := manifesttest.YAML(manifesttest.Kustomization("apps", "child", "./child"))
	if (*testCaseInput) == "mixed_producer" {
		externalSecret := &unstructured.Unstructured{
			Object: manifesttest.Document(
				&metav1.PartialObjectMetadata{
					APIVersion: "external-secrets.io/v1",
					Kind:       "ExternalSecret",
					Name:       "producer",
				},
			),
		}
		externalSecret.Object["spec"] = map[string]any{"target": map[string]any{"name": "values"}}
		bundle += "---\n" + manifesttest.YAML(externalSecret)
	} else {
		bundle += "---\n" + manifesttest.YAML(
			manifesttest.ConfigMap("apps", "values", map[string]string{"value": "fixture"}),
		)
	}
	testutil.WriteFile(t, root, "apps/bundle.yaml", bundle)
	if strings.HasPrefix((*testCaseInput), "duplicate") {
		testutil.WriteManifests(
			t,
			root,
			"flux/shadow.yaml",
			manifesttest.ConfigMap("apps", "values", map[string]string{"value": "shadow"}),
		)
	}
	l := loaderFixture(store.New(), nil)
	var existing *manifest.ConfigMap
	if (*testCaseInput) == "duplicate_store_object" {
		existing = &manifest.ConfigMap{
			Name:      "values",
			Namespace: "apps",
			Data:      map[string]any{"value": "shadow"},
		}
		l.Store.AddObject(existing)
	}
	l.PreferExisting = true
	l.SourceRoot = root
	for _, dir := range []string{"flux", "apps"} {
		{
			_, err := loadForTest(t.Context(), t, l, filepath.Join(root, dir))
			assert.NoError(t, err)
		}
	}
	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.NoError(t, err)
	}
	idx := l.Index
	owner := testutil.KustomizationID("flux-system", "owner")
	child := testutil.KustomizationID("apps", "child")
	values := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "values"}
	assert.FatalIf(
		t,
		existing != nil && l.Store.GetObject(values) != existing,
		"%s",
		"pre-existing data object was replaced",
	)
	{
		record, _ := l.Index.Lookup(child)
		assert.FatalIf(t, record.Parent != owner, "child parent = %s, want %s", record.Parent, owner)
	}
	if (*testCaseInput) == "mixed_producer" {
		{
			declarations := testutil.Declarations(
				l.Store.Productions(secretID("apps", "values"), idx),
			)
			assert.FatalIf(t, len(
				declarations,
			) == 0, "%s", "mixed-file raw producer is missing")
		}
	} else if record, _ := l.Index.Lookup(values); !slices.Contains(testutil.Owners(record.Productions), owner) {
		t.Fatalf("mixed-file data renderers = %v, want %s", testutil.Owners(record.Productions), owner)
	}
}
