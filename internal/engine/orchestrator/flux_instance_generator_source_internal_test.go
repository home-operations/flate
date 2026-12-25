package orchestrator

import (
	"cmp"
	"context"
	"fmt"
	"io/fs"
	"path/filepath"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRender_FluxInstanceGeneratorSource(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, ref, material string
		provider            store.SourceProvider
	}{
		{name: "checkout", ref: "main", material: "checkout", provider: store.ProviderAlias},
		{name: "digest", ref: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", material: "upstream"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root, upstream := testutil.TempDir(t), t.TempDir()
			checkoutTree := fluxInstanceGeneratorFixture{
				ref: tc.ref, name: "{namespace}-{app}", copyGlob: "base/**", material: "checkout",
			}
			writeFluxInstanceGeneratorTree(t, root, &checkoutTree)
			upstreamTree := checkoutTree
			upstreamTree.material = "upstream"
			if tc.provider != store.ProviderFetch {
				upstreamTree.name, upstreamTree.copyGlob = "{app}", "base/cert-manager/**"
			}
			writeFluxInstanceGeneratorTree(t, upstream, &upstreamTree)
			o, err := newTestOrchestrator(t, Tree{Path: filepath.Join(root, "entry"), RepoRoot: root},
				Config{Concurrency: 2})
			assert.NoError(t, err)
			fetcher := &generatedOCIFetcher{root: upstream}
			o.src.Fetchers[manifest.KindOCIRepository] = fetcher
			assert.NoError(t, o.bootstrap(t.Context()))
			assert.NoError(t, o.run(t.Context()))
			assert.Equal(t, fetcher.calls.Load() != 0, tc.provider == store.ProviderFetch)
			selected := assertFluxInstanceGeneratorSource(t, o.store, tc.provider, tc.material)
			id := testutil.KustomizationID("flux-system", "consumer")
			docs := outputByParent(o.collectManifests())[id]
			assert.FatalIf(t, len(docs) != 1, "consumer documents: %v", docs)
			assert.Diff(t, docs[0]["data"], map[string]any{"value": tc.material})

			nextRoot := testutil.TempDir(t)
			checkoutTree.material = tc.material + "-updated"
			writeFluxInstanceGeneratorTree(t, nextRoot, &checkoutTree)
			nextInput := testDirectoryInput(t, nextRoot)
			next := selected.WithSourceView(nextInput.FS)
			next.Content = nextInput.Content
			o.store.SetArtifact(fluxInstanceTestSourceID(), next)
			o.tasks.Go(t.Context(), "generator", func(ctx context.Context) {
				run := o.agc.ReconcileNode(ctx, fluxInstanceTestGeneratorID(), manifest.DrainCascade, schedule.Result{})
				defer run.Close()
				assert.Equal(t, run.Outcome(), schedule.Terminal)
			})
			o.tasks.BlockTillDone()
			assertFluxInstanceGeneratorSource(t, o.store, tc.provider, checkoutTree.material)
		})
	}
}

func TestRenderTrees_ChangedOnlyAndDiff_FluxInstanceGeneratorSource(t *testing.T) {
	t.Parallel()
	materials := [2]string{"before", "after"}
	trees := make([]Tree, len(materials))
	for side, material := range materials {
		root := testutil.TempDir(t)
		writeFluxInstanceGeneratorTree(t, root, &fluxInstanceGeneratorFixture{
			ref: "main", name: "{namespace}-{app}", copyGlob: "base/**", material: material,
		})
		trees[side] = Tree{
			Path: filepath.Join(root, "entry"), RepoRoot: root,
			ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
		}
	}
	for side := range trees {
		trees[side].Input = testDirectoryInput(t, trees[side].RepoRoot)
		trees[side].BaseInput = trees[0].Input
	}
	results, err := renderTreesForTest(t.Context(), t, trees, Config{
		Concurrency: 2, Selection: selection.Request{Changed: true},
	})
	assert.NoError(t, err)
	assert.Equal(t, len(results), len(trees))
	for side := range results {
		result := &results[side]
		assert.NoError(t, result.Err)
		assertFluxInstanceGeneratorSource(t, result.store, store.ProviderAlias, materials[side])
		docs := outputByParent(result.Result.Manifests)[testutil.KustomizationID("flux-system", "consumer")]
		assert.FatalIf(t, len(docs) != 1, "consumer documents on side %d: %v", side, docs)
		assert.Diff(t, docs[0]["data"], map[string]any{"value": materials[side]})
	}
}

func TestRenderTrees_FluxInstanceOCISourceVersion(t *testing.T) {
	t.Parallel()
	versions := [2]string{"2.5.x", "2"}
	want := [2]string{manifest.SourceDomain + "/v1beta2", manifest.SourceDomain + "/v1"}
	var trees [2]Tree
	for side, version := range versions {
		root := testutil.TempDir(t)
		writeFluxInstanceGeneratorTree(t, root, &fluxInstanceGeneratorFixture{
			ref: "main", name: "{namespace}-{app}", copyGlob: "base/**", material: "same", version: version,
		})
		tree := Tree{
			Path: filepath.Join(root, "entry"), RepoRoot: root, Input: testDirectoryInput(t, root),
			ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
		}
		results, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{
			Concurrency: 2, CacheDir: t.TempDir(),
		})
		assert.NoError(t, err)
		assert.FatalIf(t, len(results) != 1, "full side %d returned %d results", side, len(results))
		assertFluxInstanceOCISourceVersion(t, fmt.Sprintf("full side %d", side), &results[0], want[side])
		tree.ID.Side = manifest.TreeSide(side)
		trees[side] = tree
	}
	for side := range trees {
		trees[side].BaseInput = trees[0].Input
	}
	results, err := renderTreesForTest(t.Context(), t, trees[:], Config{
		Concurrency: 2, CacheDir: t.TempDir(), Selection: selection.Request{Changed: true},
	})
	assert.NoError(t, err)
	assert.FatalIf(t, len(results) != len(trees), "changed-only render returned %d results", len(results))
	for side := range results {
		assertFluxInstanceOCISourceVersion(t, fmt.Sprintf("changed-only side %d", side), &results[side], want[side])
	}
}

func assertFluxInstanceOCISourceVersion(t *testing.T, label string, run *Rendered, want string) {
	t.Helper()
	assert.NoError(t, run.Err)
	id := fluxInstanceTestSourceID()
	artifact, _ := run.store.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
	assert.FatalIf(t, !artifact.Available(), "%s source %s is unreadable", label, id)
	assert.Equal(t, artifact.Provider, store.ProviderAlias)
	var versions []string
	for _, batch := range run.Result.Manifests {
		for _, doc := range batch.Documents {
			if manifest.DocIdentity(doc) == id {
				versions = append(versions, manifest.DocAPIVersion(doc))
			}
		}
	}
	t.Logf("%s source %s output API versions %v", label, id, versions)
	assert.Diff(t, versions, []string{want})
}

func fluxInstanceTestGeneratorID() manifest.NamedResource {
	return manifest.NamedResource{
		Group: manifest.SourceExtensionsDomain, Kind: manifest.KindArtifactGenerator,
		Namespace: "flux-system", Name: "apps",
	}
}

func fluxInstanceTestSourceID() manifest.NamedResource {
	return manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindOCIRepository, Namespace: "flux-system", Name: "sync",
	}
}

type fluxInstanceGeneratorFixture struct {
	ref, name, copyGlob, material, version string
}

func writeFluxInstanceGeneratorTree(t *testing.T, root string, fixture *fluxInstanceGeneratorFixture) {
	t.Helper()
	testutil.WriteFile(t, root, "entry/kustomization.yaml", manifesttest.Resources("apps", "checkout.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"entry/checkout.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"checkout",
			"./base/cert-manager",
			kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "sync"},
		),
	)
	testutil.WriteFile(
		t,
		root,
		"entry/apps/kustomization.yaml",
		manifesttest.Resources("release.yaml", "generator.yaml", "consumer.yaml"),
	)
	testutil.WriteManifests(
		t,
		root,
		"entry/apps/release.yaml",
		testutil.HelmRelease(
			"instance",
			"flux-system",
			"chart",
			manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "flux-system"},
		),
	)
	testutil.WriteFile(t, root, "chart/Chart.yaml", manifesttest.ChartMetadata("instance", "1.0.0"))
	testutil.WriteFile(
		t,
		root,
		"chart/templates/instance.yaml",
		manifesttest.YAML(
			&fluxopv1.FluxInstance{
				Name:      "instance",
				Namespace: "flux-system",
				Spec: fluxopv1.FluxInstanceSpec{
					Distribution: fluxopv1.Distribution{Version: cmp.Or(fixture.version, "2.6.x")},
					Sync: &fluxopv1.Sync{
						Name: "sync",
						Kind: sourcev1.OCIRepositoryKind,
						URL:  "oci://127.0.0.1:0/sync",
						Ref:  fixture.ref,
						Path: "./entry/apps",
					},
				},
			},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"entry/apps/generator.yaml",
		&watcherv1.ArtifactGenerator{
			Name:      "apps",
			Namespace: "flux-system",
			Spec: watcherv1.ArtifactGeneratorSpec{
				Sources: []watcherv1.SourceReference{
					{Alias: "repo", Kind: sourcev1.OCIRepositoryKind, Name: "sync"},
				},
				PathPattern: "@repo/apps/{namespace}/{app}",
				OutputArtifacts: []watcherv1.OutputArtifact{
					{
						Name: fixture.name,
						Copy: []watcherv1.CopyOperation{{From: "@repo/" + fixture.copyGlob, To: "@artifact/"}},
					},
				},
			},
		},
	)
	testutil.WriteManifests(
		t,
		root,
		"entry/apps/consumer.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"consumer",
			"./cert-manager",
			kustomizev1.CrossNamespaceSourceReference{
				Kind: sourcev1.ExternalArtifactKind,
				Name: "cert-manager-clusterissuer",
			},
		),
	)
	testutil.WriteFile(t, root, "apps/cert-manager/clusterissuer/marker.txt", "app path")
	testutil.WriteFile(t, root, "base/cert-manager/kustomization.yaml", manifesttest.Resources("payload.yaml"))
	testutil.WriteFile(t, root, "base/cert-manager/payload.yaml", fluxInstanceGeneratorPayload(fixture.material))
}

func fluxInstanceGeneratorPayload(material string) string {
	return manifesttest.YAML(manifesttest.ConfigMap("", "copied", map[string]string{"value": material}))
}

func assertFluxInstanceGeneratorSource(
	t *testing.T, st *store.Store, provider store.SourceProvider, material string,
) *store.SourceArtifact {
	t.Helper()
	id := fluxInstanceTestGeneratorID()
	object, document, emission := st.GetEmission(id)
	defer emission.Finish()
	assert.FatalIf(t, object == nil || document == nil, "missing generator declaration")
	spec := document["spec"].(map[string]any)
	assert.Diff(t, object.(*manifest.RawObject).Spec, spec)
	assert.Diff(t, spec["artifacts"], []any{map[string]any{
		"name": "{namespace}-{app}", "copy": []any{map[string]any{"from": "@repo/base/**", "to": "@artifact/"}},
	}})
	artifact, _ := st.GetArtifact(fluxInstanceTestSourceID(), store.ArtifactContent).(*store.SourceArtifact)
	assert.FatalIf(t, !artifact.Available(), "sync source is unreadable")
	assert.Equal(t, artifact.Provider, provider)
	data, err := fs.ReadFile(artifact.FS, "base/cert-manager/payload.yaml")
	assert.NoError(t, err)
	assert.Equal(t, string(data), fluxInstanceGeneratorPayload(material))
	output := manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindExternalArtifact,
		Namespace: "flux-system", Name: "cert-manager-clusterissuer",
	}
	targets := manifest.ProducerTargets(object, output)
	assert.Equal(t, len(targets), 1)
	assert.Equal(t, targets[0].NamedResource, output)
	generated, _ := st.GetArtifact(output, store.ArtifactContent).(*store.SourceArtifact)
	assert.FatalIf(t, !generated.Available(), "generated artifact %s is unreadable", output)
	got, err := fs.ReadFile(generated.FS, "cert-manager/payload.yaml")
	assert.NoError(t, err)
	assert.Equal(t, string(got), fluxInstanceGeneratorPayload(material))
	return artifact
}
