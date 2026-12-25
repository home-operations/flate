package loader

import (
	"maps"
	"path/filepath"
	"slices"
	"testing"
	"time"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestNativeRootFacts_GraphMembershipAndBuildState(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"other/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{ConfigMapGenerator: []types.ConfigMapArgs{{Name: "unimported"}}}),
	)
	testutil.WriteFile(t, root, "entry/kustomization.yaml", manifesttest.Resources("../shared", "../shared-secret"))
	testutil.WriteFile(
		t,
		root,
		"shared-secret/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{SecretGenerator: []types.SecretArgs{{Name: "imported-secret"}}}),
	)
	testutil.WriteFile(
		t,
		root,
		"shared/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Namespace:          "apps",
				Resources:          []string{"release.yaml"},
				ConfigMapGenerator: []types.ConfigMapArgs{{Name: "imported"}},
			},
		),
	)
	release := testutil.HelmRelease(
		"release",
		"",
		"demo",
		manifest.NamedResource{Kind: sourcev1.HelmRepositoryKind, Name: "demo"},
	)
	release.Spec.Interval.Duration = time.Hour
	testutil.WriteManifests(t, root, "shared/release.yaml", release)
	st := store.New()
	admitForTest(st, root)
	owner := &manifest.Kustomization{Name: "other", Namespace: "apps", Path: "other"}
	st.AddObject(owner)
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Roots: []manifest.NamedResource{
		{Group: manifest.HelmReleaseDomain, Kind: manifest.KindHelmRelease},
	}})
	entry := filepath.Join(root, "entry")
	_, err := l.Load(t.Context(), entry, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	before := l.SourceFacts(manifest.BootstrapSourceID, nil).Context.Roots
	assert.FatalIf(t, len(before) != 1, "native roots = %v", before)
	assert.Equal(t, before[0].Path, "entry")
	assert.Diff(t, before[0].GeneratorFiles, []string{"shared/kustomization.yaml", "shared-secret/kustomization.yaml"})
	claims := maps.Clone(before[0].Index.Claims)
	assert.FatalIf(t, len(claims) == 0, "missing physical owner claim")
	assert.Equal(t, slices.Contains(before[0].Identities, testutil.HelmReleaseID("apps", "release")), true)
	assert.Equal(t, selection.Root(selection.RootEvidence{Native: &before[0]}).Construction, true)
	_, _, registrationErr := l.RegisterBuilt(t.Context(), supportedBuiltInputForTest(l, &BuiltInput{
		Root: entry, Source: manifest.BootstrapSourceID,
		Owner: manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{}).Named(),
	}), nil)
	assert.NoError(t, registrationErr)
	registered := l.SourceFacts(manifest.BootstrapSourceID, nil).Context.Roots
	assert.Equal(t, registered[0].Built, true)
	assert.Equal(t, selection.Root(selection.RootEvidence{Native: &registered[0]}).Construction, false)
	assert.Equal(t, before[0].Built, false)
	assert.Equal(t, selection.Root(selection.RootEvidence{Native: &before[0]}).Construction, true)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	after := l.SourceFacts(manifest.BootstrapSourceID, nil).Context.Roots
	assert.FatalIf(t, len(after) != 1, "native roots = %v", after)
	assert.Equal(t, selection.Root(selection.RootEvidence{Native: &after[0]}).Construction, false)
	assert.Equal(t, selection.Root(selection.RootEvidence{Native: &before[0]}).Construction, true)
	st.DeleteObject(owner.Named())
	assert.NoError(t, l.Admit(t.Context(), root))
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	assert.Equal(t, len(l.SourceFacts(manifest.BootstrapSourceID, nil).Context.Roots[0].Index.Claims), 0)
	assert.Diff(t, before[0].Index.Claims, claims)
}
