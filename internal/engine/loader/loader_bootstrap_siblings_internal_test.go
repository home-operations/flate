package loader

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestLoader_DiscoveryPicksUpBootstrapSiblingKS(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"repositories/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Resources:  []string{"./source.yaml"},
				Generators: []string{"# flux-entry.yaml"},
			},
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"repositories/source.yaml",
		manifesttest.YAML(
			&sourcev1.OCIRepository{
				Name:      "chart",
				Namespace: "flux-system",
				Spec: sourcev1.OCIRepositorySpec{
					URL:       "oci://example.com/chart",
					Reference: &sourcev1.OCIRepositoryRef{Tag: "1.0.0"},
				},
			},
		),
	)
	owner := manifesttest.KustomizationFrom(
		"flux-system",
		"flux-entry-repos",
		"./repositories",
		manifesttest.GitSource("", "cluster"),
	)
	owner.Spec.Interval.Duration = 10 * time.Minute
	testutil.WriteManifests(t, dir, "repositories/# flux-entry.yaml", owner)
	testutil.WriteManifests(
		t,
		dir,
		"repositories/stray-hr.yaml",
		&helmv2.HelmRelease{
			Name:      "stray",
			Namespace: "flux-system",
			Spec: helmv2.HelmReleaseSpec{
				ChartRef: &helmv2.CrossNamespaceSourceReference{
					Kind:      sourcev1.OCIRepositoryKind,
					Name:      "chart",
					Namespace: "flux-system",
				},
			},
		},
	)

	s := store.New()
	l := loaderFixture(s, nil)
	l.SourceRoot = dir
	{
		_, err := loadForTest(context.Background(), t, l, dir)
		assert.FatalIf(t, err != nil, "Load: %v", err)
	}

	ksID := testutil.KustomizationID("flux-system", "flux-entry-repos")
	assert.ErrorIf(t, s.GetObject(ksID) != nil ||
		selection.Root(
			rootAtForTest(
				l,
				l.IndexedObject(ksID, l.Index.Records[ksID]).Obj,
				filepath.Join(dir, "repositories", "# flux-entry.yaml"),
			),
		).Admitted, "%s", "unlisted declaration became runnable")
	{
		got, want := filesForTest(l.Index)[ksID], "repositories/# flux-entry.yaml"
		assert.ErrorIf(t, got != want, "SourceFiles[KS] = %q; want %q", got, want)
	}

	hrID := testutil.HelmReleaseID("flux-system", "stray")
	assert.ErrorIf(
		t,
		s.GetObject(hrID) != nil,
		"sibling HR must NOT be picked up by the bootstrap scan (scope is Flux KS only)",
	)
	{
		_, ok := l.Index.Lookup(hrID)
		assert.ErrorIf(t, ok, "sibling HR must NOT be recorded in Existence either — it's not in the kustomize graph")
	}
}

// TestLoader_BootstrapSiblingScanDedupesWithResources guards the
// "in BOTH places" edge case: a Flux KS file listed in resources AND
// sitting beside the kustomization.yaml must load exactly once. The
// dedup key is the resolved absolute path on each side.
func TestLoader_BootstrapSiblingScanDedupesWithResources(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Resources:  []string{"./entry.yaml"},
			},
		),
	)
	entry := manifesttest.KustomizationFrom("flux-system", "entry", "./", manifesttest.GitSource("", "cluster"))
	entry.Spec.Interval.Duration = 10 * time.Minute
	testutil.WriteManifests(t, dir, "entry.yaml", entry)
	s := store.New()
	l := loaderFixture(s, nil)
	l.SourceRoot = dir
	{
		_, err := loadForTest(context.Background(), t, l, dir)
		assert.FatalIf(t, err != nil, "Load: %v", err)
	}
	{
		got := len(s.ListObjects(manifest.FluxKustomizeDomain, manifest.KindKustomization))
		assert.ErrorIf(t, got != 1, "expected exactly 1 Kustomization (no double-load), got %d", got)
	}
}

// TestLoader_BootstrapSiblingHonorsKrmignore guards the ignore
// integration: a Flux KS sibling that matches a .krmignore pattern
// must NOT be loaded. Otherwise the bootstrap scan would silently
// override the user's explicit "don't look here" directive — the rest
// of the loader honors .krmignore for ad-hoc and resource paths.
func TestLoader_BootstrapSiblingHonorsKrmignore(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, ".krmignore", "flux-entry.yaml\n")
	testutil.WriteFile(
		t,
		dir,
		"kustomization.yaml",
		manifesttest.Resources()+manifesttest.YAML(
			types.Kustomization{APIVersion: types.KustomizationVersion, Kind: types.KustomizationKind},
		),
	)
	ignored := manifesttest.KustomizationFrom("flux-system", "ignored", "./", manifesttest.GitSource("", "cluster"))
	ignored.Spec.Interval.Duration = 10 * time.Minute
	testutil.WriteManifests(t, dir, "flux-entry.yaml", ignored)
	s := store.New()
	l := loaderFixture(s, nil)
	l.SourceRoot = dir
	{
		_, err := loadForTest(context.Background(), t, l, dir)
		assert.FatalIf(t, err != nil, "Load: %v", err)
	}
	{
		got := len(s.ListObjects(manifest.FluxKustomizeDomain, manifest.KindKustomization))
		assert.ErrorIf(t, got != 0, "ignored bootstrap-sibling KS must NOT load, got %d in Store", got)
	}
}
