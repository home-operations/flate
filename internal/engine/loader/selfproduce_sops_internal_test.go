package loader

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestFinalizeIndex_DeclaredOutputsStayUnpublished(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"apps/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Namespace:  "secure",
				Resources:  []string{"./declared.yaml", "./datafrom.yaml", "./preexisting.yaml"},
			},
		),
	)
	producer2 := manifesttest.ExternalSecret("", "app", "app-secret")
	assert.NoError(
		t,
		unstructured.SetNestedStringMap(
			producer2.Object,
			map[string]string{"HOST": "{{ .h }}", "TOKEN": "{{ .t }}"},
			"spec",
			"target",
			"template",
			"data",
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"apps/declared.yaml",
		manifesttest.YAML(producer2),
	)
	producer3 := manifesttest.ExternalSecret("", "dyn", "dyn-secret")
	assert.NoError(
		t,
		unstructured.SetNestedSlice(
			producer3.Object,
			[]any{map[string]any{"extract": map[string]any{"key": "vault/dyn"}}},
			"spec",
			"dataFrom",
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"apps/datafrom.yaml",
		manifesttest.YAML(producer3),
	)
	producer4 := manifesttest.ExternalSecret("", "pre", "pre-secret")
	assert.NoError(
		t,
		unstructured.SetNestedStringMap(
			producer4.Object,
			map[string]string{"K": "{{ .k }}"},
			"spec",
			"target",
			"template",
			"data",
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"apps/preexisting.yaml",
		manifesttest.YAML(producer4),
	)

	s := store.New()
	s.AddObject(&manifest.Kustomization{
		Name: "apps", Namespace: "flux-system",
		Path: "./apps",
	})
	existing := &manifest.Secret{Name: "pre-secret", Namespace: "secure", StringData: map[string]any{"K": "real"}}
	s.AddObject(existing)

	producer5 := manifesttest.ExternalSecret("", "deferred", "deferred-secret")
	assert.NoError(
		t,
		unstructured.SetNestedStringMap(
			producer5.Object,
			map[string]string{"KEY": "placeholder"},
			"spec",
			"target",
			"template",
			"data",
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"implicit/deep/declared.yaml",
		manifesttest.YAML(producer5),
	)
	deferred := &manifest.Kustomization{
		Name:            "deferred",
		Namespace:       "flux-system",
		Path:            "./implicit",
		TargetNamespace: "secure",
	}
	s.AddObject(deferred)
	idx := rendererFixture(t, loaderFixture(s, nil), dir)
	assert.Diff(
		t,
		idx.Readers["implicit/deep/declared.yaml"],
		[]manifest.FileReader{{Reader: deferred.Named(), Source: manifest.BootstrapSourceID}},
	)
	assert.FatalIf(t, s.GetObject(secretID("secure", "deferred-secret")) != nil ||
		len(
			idx.Records[secretID("secure", "deferred-secret")].Productions,
		) != 0, "%s", "implicit producer was registered or synthesized before rendering")
	assert.FatalIf(t, s.GetObject(secretID("secure", "app-secret")) != nil ||
		len(
			s.Productions(secretID("secure", "app-secret"), idx),
		) == 0, "%s", "declared keys must retain production evidence without canonical publication")

	if obj := s.GetObject(secretID("secure", "dyn-secret")); obj != nil {
		t.Errorf("dataFrom-only ExternalSecret must NOT be synthesized; got %#v", obj)
	}
	if obj := s.GetObject(secretID("secure", "pre-secret")); obj != manifest.BaseManifest(existing) {
		t.Errorf("a real Secret on the target id must not be clobbered; got %#v", obj)
	}
}

func TestFinalizeIndex_DeclaredOutputRemainsAbsent(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"apps/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Namespace:  "secure",
				Resources:  []string{"./es.yaml"},
			},
		),
	)
	producer6 := manifesttest.ExternalSecret("", "app", "app-secret")
	assert.NoError(
		t,
		unstructured.SetNestedStringMap(
			producer6.Object,
			map[string]string{"TOKEN": "{{ .t }}"},
			"spec",
			"target",
			"template",
			"data",
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"apps/es.yaml",
		manifesttest.YAML(producer6),
	)

	s := store.New()
	s.AddObject(&manifest.Kustomization{
		Name: "apps", Namespace: "flux-system",
		Path: "./apps",
	})

	l := loaderFixture(s, nil)
	rendererFixture(t, l, dir)

	if obj := s.GetObject(secretID("secure", "app-secret")); obj != nil {
		t.Errorf("declared output must remain absent; got %#v", obj)
	}
}
