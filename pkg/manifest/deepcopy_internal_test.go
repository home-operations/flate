package manifest

import (
	"testing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/fluxcd/pkg/apis/kustomize"

	"github.com/home-operations/flate/internal/testutil/assert"
)

// DeepCopyMap must produce an independent tree — mutating the copy
// can't bleed into the original or vice versa. Used by Kustomization.
// Clone and HelmRelease.Clone to isolate reconcile-time mutations.
func TestDeepCopyMap_Isolation(t *testing.T) {
	t.Parallel()
	src := map[string]any{
		"top": "scalar",
		"nested": map[string]any{
			"k": "v",
			"list": []any{
				map[string]any{"x": "y"},
				"z",
			},
		},
	}
	dst := DeepCopyMap(src)

	// Mutate the copy at every nesting level. Source should be intact.
	dst["top"] = "MUTATED"
	dst["nested"].(map[string]any)["k"] = "MUTATED"
	dst["nested"].(map[string]any)["list"].([]any)[0].(map[string]any)["x"] = "MUTATED"
	dst["nested"].(map[string]any)["list"].([]any)[1] = "MUTATED"
	assert.ErrorIf(t, src["top"] != "scalar",
		"source top leaked: %v", src["top"])
	assert.ErrorIf(t, src["nested"].(map[string]any)["k"] != "v",
		"source nested leaked: %v", src["nested"])

	assert.ErrorIf(
		t,
		src["nested"].(map[string]any)["list"].([]any)[0].(map[string]any)["x"] != "y",
		"source deep nested leaked",
	)
	assert.ErrorIf(t, src["nested"].(map[string]any)["list"].([]any)[1] != "z", "source list leaked")
}

func TestDeepCopyMap_Nil(t *testing.T) {
	t.Parallel()
	assert.ErrorIf(t, DeepCopyMap(nil) != nil, "nil source should produce nil")
}

// HelmRelease.Clone must produce a HR whose mutable fields don't alias
// the source — critical for the store-immutability contract.
func TestHelmRelease_Clone_Isolation(t *testing.T) {
	t.Parallel()
	src := &HelmRelease{
		Name: "plex", Namespace: "media",
		Values:           map[string]any{"replicas": 1, "nested": map[string]any{"k": "v"}},
		ChartValuesFiles: []string{"values.yaml"},
	}
	dst := src.Clone()
	dst.Values["replicas"] = 99
	dst.Values["nested"].(map[string]any)["k"] = "MUTATED"
	dst.ChartValuesFiles[0] = "MUTATED"
	assert.ErrorIf(t, src.Values["replicas"] != 1,
		"source Values aliased: %v", src.Values["replicas"])
	assert.ErrorIf(t, src.Values["nested"].(map[string]any)["k"] != "v",
		"source nested Values aliased: %v", src.Values["nested"])
	assert.ErrorIf(t, src.ChartValuesFiles[0] != "values.yaml",
		"source ChartValuesFiles aliased: %v", src.ChartValuesFiles)
}

func TestKustomization_Clone_Isolation(t *testing.T) {
	t.Parallel()
	owner := manifesttest.Kustomization("flux-system", "apps", "")
	owner.Labels = map[string]string{"owner": "original"}
	owner.Annotations = map[string]string{"note": "original"}
	owner.Spec.Patches = []kustomize.Patch{
		{Patch: "original", Target: &kustomize.Selector{Kind: KindConfigMap, Name: "original"}},
	}
	owner.Spec.Components = []string{"original"}
	owner.Spec.CommonMetadata = &kustomizev1.CommonMetadata{Labels: map[string]string{"team": "original"}}
	doc := manifesttest.Document(owner)
	spec := doc["spec"].(map[string]any)
	spec["patches"] = append(spec["patches"].([]any), nil)
	common := spec["commonMetadata"].(map[string]any)
	common["labels"].(map[string]any)["app"] = nil
	common["annotations"] = map[string]any{"note": nil}
	src, err := parseKustomization(doc)
	assert.NoError(t, err)
	snapshot := Fingerprint(src.Content(nil, nil, false))
	rawSpec := doc["spec"].(map[string]any)
	rawSpec["patches"].([]any)[0].(map[string]any)["target"].(map[string]any)["name"] = "raw-edit"
	rawSpec["commonMetadata"].(map[string]any)["labels"].(map[string]any)["team"] = "raw-edit"
	assert.Equal(t, Fingerprint(src.Content(nil, nil, false)), snapshot)
	dst := src.Clone()
	dst.Patches[0].Patch = "changed"
	dst.Patches[0].Target.Name = "changed"
	dst.Components[0] = "changed"
	dst.CommonMetadata.Labels["app"] = "changed"
	dst.CommonMetadata.Annotations["note"] = "changed"
	dst.Labels["owner"] = "changed"
	dst.Annotations["note"] = "changed"
	assert.Equal(t, src.Labels["owner"], "original")
	assert.Equal(t, src.Annotations["note"], "original")
	assert.Equal(t, Fingerprint(src.Content(nil, nil, false)), snapshot)
	assert.FatalIf(
		t,
		Fingerprint(dst.Content(nil, nil, false)) == snapshot,
		"%s",
		"typed input edits did not invalidate content",
	)
}

// TestHelmRelease_Clone_DeepCopiesEmbeddedSpec pins the deep-copy of
// the embedded helmv2.HelmReleaseSpec pointer/slice fields. The pre-fix
// shallow `out := *h` aliased these to the canonical store-owned HR,
// so a future code path mutating, e.g., Install.DisableHooks on a Clone
// would corrupt the store. Iterate every pointer-shaped field the
// spec exposes — any one regressing breaks the immutability contract.
func TestHelmRelease_Clone_DeepCopiesEmbeddedSpec(t *testing.T) {
	t.Parallel()
	src := &HelmRelease{
		Name: "plex", Namespace: "media",
		Install:   &helmv2.Install{DisableHooks: false},
		Upgrade:   &helmv2.Upgrade{DisableHooks: false},
		Rollback:  &helmv2.Rollback{DisableHooks: false},
		Uninstall: &helmv2.Uninstall{DisableHooks: false},
		Test:      &helmv2.Test{Enable: false},
		DriftDetection: &helmv2.DriftDetection{
			Mode: helmv2.DriftDetectionWarn,
		},
		ValuesFrom: []helmv2.ValuesReference{
			{Kind: "ConfigMap", Name: "src-cm"},
		},
		DependsOn: []helmv2.DependencyReference{
			{Name: "src-dep"},
		},
	}
	dst := src.Clone()
	dst.Install.DisableHooks = true
	dst.Upgrade.DisableHooks = true
	dst.Rollback.DisableHooks = true
	dst.Uninstall.DisableHooks = true
	dst.Test.Enable = true
	dst.DriftDetection.Mode = helmv2.DriftDetectionEnabled
	dst.ValuesFrom[0].Name = "MUTATED"
	dst.HelmReleaseSpec.DependsOn[0].Name = "MUTATED"

	assert.ErrorIf(t, src.Install.DisableHooks, "source Install aliased after Clone mutation")
	assert.ErrorIf(t, src.Upgrade.DisableHooks, "source Upgrade aliased after Clone mutation")
	assert.ErrorIf(t, src.Rollback.DisableHooks, "source Rollback aliased after Clone mutation")
	assert.ErrorIf(t, src.Uninstall.DisableHooks, "source Uninstall aliased after Clone mutation")
	assert.ErrorIf(t, src.Test.Enable, "source Test aliased after Clone mutation")
	assert.ErrorIf(
		t,
		src.DriftDetection.Mode != helmv2.DriftDetectionWarn,
		"source DriftDetection aliased after Clone mutation",
	)
	assert.ErrorIf(t, src.ValuesFrom[0].Name != "src-cm",
		"source ValuesFrom aliased: %v", src.ValuesFrom[0].Name)
	assert.ErrorIf(t, src.HelmReleaseSpec.DependsOn[0].Name != "src-dep",
		"source spec DependsOn aliased: %v", src.HelmReleaseSpec.DependsOn[0].Name)
}

// TestKustomization_Clone_DeepCopiesEmbeddedSpec pins the deep-copy of
// the embedded kustomizev1.KustomizationSpec pointer/slice fields.
// Pre-fix the spec's PostBuild.Substitute map, Patches slice, Images
// slice etc. aliased the canonical store-owned Kustomization.
func TestKustomization_Clone_DeepCopiesEmbeddedSpec(t *testing.T) {
	t.Parallel()
	src := &Kustomization{
		Name: "apps", Namespace: "flux-system",
		PostBuild: &kustomizev1.PostBuild{
			Substitute: map[string]string{"K": "v"},
		},
		Patches: []kustomize.Patch{
			{Patch: "src-patch"},
		},
		Components: []string{"src-comp"},
		DependsOn: []kustomizev1.DependencyReference{
			{Name: "src-dep"},
		},
	}
	dst := src.Clone()
	dst.PostBuild.Substitute["K"] = "MUTATED"
	dst.Patches[0].Patch = "MUTATED"
	dst.Components[0] = "MUTATED"
	dst.KustomizationSpec.DependsOn[0].Name = "MUTATED"
	assert.ErrorIf(t, src.PostBuild.Substitute["K"] != "v",
		"source PostBuild.Substitute aliased: %v", src.PostBuild.Substitute["K"])
	assert.ErrorIf(t, src.Patches[0].Patch != "src-patch",
		"source Patches aliased: %v", src.Patches[0].Patch)
	assert.ErrorIf(t, src.Components[0] != "src-comp",
		"source Components aliased: %v", src.Components[0])
	assert.ErrorIf(t, src.KustomizationSpec.DependsOn[0].Name != "src-dep",
		"source spec DependsOn aliased: %v", src.KustomizationSpec.DependsOn[0].Name)
}

func TestWithNamespace_Copy(t *testing.T) {
	t.Parallel()
	ks := &Kustomization{Name: "app", Namespace: "authored"}
	ks.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: KindConfigMap, Name: "values"}},
	}
	for _, tc := range []struct{ name, namespace string }{
		{"projected", "effective"}, {"cleared", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			projected := ks.WithNamespace(tc.namespace).(*Kustomization)
			assert.Equal(
				t,
				projected.Named(),
				NamedResource{
					Group:     FluxKustomizeDomain,
					Kind:      KindKustomization,
					Namespace: tc.namespace,
					Name:      "app",
				},
			)
			assert.Equal(
				t,
				ks.Named(),
				NamedResource{Group: FluxKustomizeDomain, Kind: KindKustomization, Namespace: "authored", Name: "app"},
			)
			assert.Diff(
				t,
				ks.PostBuild,
				&kustomizev1.PostBuild{
					SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: KindConfigMap, Name: "values"}},
				},
			)
			assert.Diff(t, projected.PostBuild, ks.PostBuild)
		})
	}
}
