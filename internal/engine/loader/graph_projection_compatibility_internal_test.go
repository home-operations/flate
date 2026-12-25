package loader

import (
	"path/filepath"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func testAdmitGraphProjectionProjectionCompatibility(t *testing.T) {
	t.Helper()

	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"app/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Namespace: "apps",
				Resources: []string{"sibling.yaml", "source.yaml", "ns.yaml"},
				Replacements: []types.ReplacementField{
					{
						Source: &types.SourceSelector{Kind: "Namespace", FieldPath: "metadata.name"},
						Targets: []*types.TargetSelector{
							{
								Select: &types.Selector{
									Kind:  kustomizev1.KustomizationKind,
									Group: "kustomize.toolkit.fluxcd.io",
								},
								FieldPaths: []string{"spec.targetNamespace"},
								Options:    &types.FieldOptions{Create: true},
							},
						},
					},
				},
			},
		),
	)
	sibling := manifesttest.Kustomization("flux-system", "sibling", "./leaf")
	sibling.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{
			{Kind: "ConfigMap", Name: "settings"},
			{Kind: "Secret", Name: "credentials"},
			{Kind: "ConfigMap", Name: "optional", Optional: true},
		},
	}
	testutil.WriteManifests(t, root, "app/sibling.yaml", sibling)
	testutil.WriteFile(
		t,
		root,
		"app/source.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository("", "source", "https://fixture.invalid/repo"),
		),
	)
	testutil.WriteManifests(t, root, "app/ns.yaml", &corev1.Namespace{Name: "apps"})
	l := New(store.New())
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))

	id := testutil.KustomizationID("apps", "sibling")
	candidate, ok := l.candidates[id].Obj.(*manifest.Kustomization)
	if !ok || candidate.TargetNamespace != "apps" || l.Store.GetObject(id) != candidate {
		t.Fatalf("initial projection = %+v, published=%v", candidate, l.Store.GetObject(id))
	}
	refs := l.Index.Records[id].Refs
	assert.Diff(
		t,
		refs,
		[]manifest.NamedResource{
			{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "settings"},
			{Kind: manifest.KindSecret, Namespace: "apps", Name: "credentials"},
			{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "optional"},
		},
	)
	file := filepath.Join(root, "app", "sibling.yaml")
	authored := l.authoredObject(file, testutil.KustomizationID("flux-system", "sibling")).Obj.(*manifest.Kustomization)
	snapshot := authored.Clone()
	sourceID := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "source",
	}
	source, ok := l.candidates[sourceID].Obj.(*manifest.GitRepository)

	assert.FatalIf(
		t,
		!ok || l.Store.GetObject(sourceID) != source,
		"%s",
		"projected source missing from candidate or store",
	)

	publishedSource := source.WithNamespace(source.Namespace)
	l.Store.DeleteObject(sourceID)
	l.Store.AddObject(publishedSource)
	assert.Equal(t, l.Store.GetObject(sourceID), publishedSource)
	assert.Equal(t, l.projectAuthored(root, nil), false)
	assert.Equal(t, l.candidates[id].Obj, manifest.BaseManifest(candidate))
	assert.Equal(t, l.Store.GetObject(id), manifest.BaseManifest(candidate))
	assert.Equal(t, l.candidates[sourceID].Obj, manifest.BaseManifest(source))
	assert.Equal(t, l.Store.GetObject(sourceID), publishedSource)
	{
		got := l.Index.Records[id].Refs
		assert.FatalIf(
			t,
			len(got) != 3 || len(refs) != 3 || &got[0] != &refs[0],
			"%s",
			"stable projected identity replaced retained references",
		)
	}

	published := candidate.Clone()
	l.Store.DeleteObject(id)
	l.Store.AddObject(published)
	assert.Equal(t, l.Store.GetObject(id), manifest.BaseManifest(published))
	assert.Equal(t, l.projectAuthored(root, nil), false)
	assert.Equal(t, l.candidates[id].Obj, manifest.BaseManifest(candidate))
	assert.Equal(t, l.Store.GetObject(id), manifest.BaseManifest(published))

	incompatible := candidate.Clone()
	incompatible.TargetNamespace = "media"
	l.Store.AddObject(incompatible)
	assert.Equal(t, l.projectAuthored(root, nil), true)
	assert.Equal(t, l.candidates[id].Obj, manifest.BaseManifest(candidate))
	assert.Equal(t, l.Store.GetObject(id), manifest.BaseManifest(candidate))

	stale := candidate.Clone()
	stale.TargetNamespace = "media"
	child := l.candidates[id]
	child.Obj = stale
	l.candidates[id] = child
	l.Store.AddObject(stale)
	assert.Equal(t, l.projectAuthored(root, nil), true)
	refreshed, ok := l.candidates[id].Obj.(*manifest.Kustomization)
	assert.FatalIf(
		t,
		!ok || refreshed == stale || refreshed.TargetNamespace != "apps" || refreshed.Named() != id,
		"stale candidate masked prediction: %+v",
		refreshed,
	)
	assert.Equal(t, l.Store.GetObject(id), manifest.BaseManifest(refreshed))
	assert.Equal(t, manifest.Equal(authored, snapshot), true)
	assert.Equal(t, l.authoredObject(file, snapshot.Named()).Obj, manifest.BaseManifest(authored))
}
