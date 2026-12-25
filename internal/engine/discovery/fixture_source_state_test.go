package discovery_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/discovery"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	sourceOrigin       = "git://source.invalid/cluster"
	sourceTag          = "v1.0.0"
	bootstrapNamespace = "flux-system"
)

func pinnedSource(namespace, name string) *sourcev1.GitRepository {
	source := manifesttest.GitRepository(namespace, name, sourceOrigin)
	source.Spec.Reference = &sourcev1.GitRepositoryRef{Tag: sourceTag}
	return source
}

func delayedSources(files map[string]string, target string) {
	ref := manifesttest.GitSource(bootstrapNamespace, bootstrapNamespace)
	files["flux/stage.yaml"] = manifesttest.YAML(
		manifesttest.KustomizationFrom(bootstrapNamespace, "stage", "./stage", ref),
	)
	files["stage/kustomization.yaml"] = manifesttest.Resources("source.yaml")
	pub := manifesttest.KustomizationFrom(bootstrapNamespace, "z-sources", "./sources", ref)
	pub.Spec.TargetNamespace = target
	files["stage/source.yaml"] = manifesttest.YAML(pub)
	files["sources/kustomization.yaml"] = manifesttest.Resources("repo.yaml")
}

func discoverHeld(t *testing.T, root, path string) *store.Store {
	t.Helper()
	l := loader.New(store.New())
	l.SourceRoot = root
	_, err := l.Load(t.Context(), filepath.Join(root, path), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	assert.FatalIf(t, !errors.Is(l.EntryFailure(t.Context(), root), manifest.ErrInput), "expected held decode error")
	st := store.New()
	res, err := discovery.Run(t.Context(), discovery.Config{Path: filepath.Join(root, "flux"), Store: st})
	assert.NoError(t, err)
	t.Cleanup(res.Close)
	return st
}

func TestDiscovery_FixtureLatePinnedSources(t *testing.T) {
	t.Parallel()
	for _, variant := range []string{"apps-first-flux-system", "apps-first-cluster", "sources-first-flux-system", "sources-first-cluster"} {
		t.Run(variant, func(t *testing.T) {
			t.Parallel()
			source := pinnedSource(bootstrapNamespace, "pinned")
			app := manifesttest.KustomizationFrom(
				bootstrapNamespace,
				"apps",
				"./apps",
				manifesttest.GitSource(source.Namespace, source.Name),
			)
			parent := manifesttest.GitSource(bootstrapNamespace, bootstrapNamespace)
			if strings.HasSuffix(variant, "-cluster") {
				parent.Name = "cluster"
			}
			pub := manifesttest.KustomizationFrom(bootstrapNamespace, "z-sources", "./sources", parent)
			first, last := "flux/a.yaml", "flux/z.yaml"
			if strings.HasPrefix(variant, "sources-first") {
				first, last = last, first
			}
			files := map[string]string{
				first: manifesttest.YAML(app), last: manifesttest.YAML(pub),
				"sources/repo.yaml":          manifesttest.YAML(source),
				"sources/kustomization.yaml": manifesttest.Resources("repo.yaml"),
				"apps/kustomization.yaml":    manifesttest.Resources("cm.yaml", "deleted.yaml", "extra.yaml"),
			}
			for name, file := range map[string]string{"hello": "cm.yaml", "deleted": "deleted.yaml", "extra": "extra.yaml"} {
				files["apps/"+file] = manifesttest.YAML(manifesttest.ConfigMap("apps", name, nil))
			}
			root, repo := testutil.TaggedTree(t, sourceOrigin, sourceTag, files)
			assert.NoError(t, os.Remove(filepath.Join(root, "apps", "deleted.yaml")))
			testutil.GitCommitAll(
				t,
				repo,
				"remove child",
				&git.CommitOptions{Author: &object.Signature{Name: "test", Email: "test@example.invalid"}},
			)
			testutil.WriteFile(t, root, "apps/cm.yaml", manifesttest.YAML(manifesttest.ConfigMap("apps", "dirty", nil)))
			testutil.WriteFile(
				t,
				root,
				"apps/extra.yaml",
				manifesttest.Truncated(manifesttest.ConfigMap("apps", "extra", nil)),
			)
			st := store.New()
			result, err := discovery.Run(
				t.Context(),
				discovery.Config{Path: filepath.Join(root, "flux"), Store: st},
			)
			assert.NoError(t, err)
			t.Cleanup(result.Close)
			artifact, ok := st.GetArtifact(manifest.NamedResource{Group: sourcev1.GroupVersion.Group, Kind: manifest.KindGitRepository, Namespace: source.Namespace, Name: source.Name}, store.ArtifactContent).(*store.SourceArtifact)
			assert.FatalIf(
				t,
				!ok || artifact.LocalPath == root,
				"expected committed source artifact, got %+v",
				artifact,
			)
			for _, file := range []struct{ name, path string }{{"hello", "cm.yaml"}, {"deleted", "deleted.yaml"}, {"extra", "extra.yaml"}} {
				id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: file.name}
				record, indexed := result.Index.Lookup(id)
				assert.FatalIf(
					t,
					!indexed || record.Path != filepath.Join(artifact.LocalPath, "apps", file.path) ||
						filepath.Join(root, filepath.FromSlash(record.File)) != record.Path,
					"pinned discovery metadata for %s: indexed=%t path=%q file=%q",
					id,
					indexed,
					record.Path,
					record.File,
				)
			}
		})
	}
}

func TestDiscovery_FixtureHeldErrorsAcrossNamespaces(t *testing.T) {
	t.Parallel()
	for _, variant := range []string{"external-source", "working-tree-source"} {
		t.Run(variant, func(t *testing.T) {
			t.Parallel()
			source := pinnedSource("alpha", "cluster")
			alpha := manifesttest.KustomizationFrom(
				source.Namespace,
				"apps",
				"./broken",
				manifesttest.GitSource("", source.Name),
			)
			beta := alpha.DeepCopy()
			beta.Namespace, beta.Spec.Suspend = "beta", true
			alternate := manifesttest.GitRepository(beta.Namespace, source.Name, sourceOrigin)
			if variant == "external-source" {
				alternate.Spec.URL += "-other"
			}
			pub := manifesttest.KustomizationFrom(
				source.Namespace,
				"z-sources",
				"./sources",
				manifesttest.GitSource(bootstrapNamespace, bootstrapNamespace),
			)
			data := manifesttest.ConfigMap("apps", "hello", map[string]string{"value": "pinned"})
			root, _ := testutil.TaggedTree(t, sourceOrigin, sourceTag, map[string]string{
				"flux/alpha.yaml":            manifesttest.YAML(alpha),
				"flux/beta.yaml":             manifesttest.Manifests(beta, alternate),
				"flux/sources.yaml":          manifesttest.YAML(pub),
				"sources/repo.yaml":          manifesttest.YAML(source),
				"sources/kustomization.yaml": manifesttest.Resources("repo.yaml"),
				"broken/cm.yaml":             manifesttest.YAML(data),
				"broken/kustomization.yaml":  manifesttest.Resources("cm.yaml"),
			})
			invalid := manifesttest.Truncated(data)
			testutil.WriteFile(t, root, "broken/cm.yaml", invalid)
			st := discoverHeld(t, root, "broken")
			assertHeldSource(t, st, alpha.Namespace)
			assertHeldSource(t, st, beta.Namespace)
			id := manifest.NamedResource{
				Group:     sourcev1.GroupVersion.Group,
				Kind:      manifest.KindGitRepository,
				Namespace: "alpha",
				Name:      "cluster",
			}
			artifact, ok := st.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
			assert.FatalIf(
				t,
				!ok || artifact.LocalRoot != root || artifact.LocalPath == root || artifact.Key == "" ||
					artifact.FS == nil,
				"expected alpha committed source artifact, got %+v",
				artifact,
			)
			pinned, err := fs.ReadFile(artifact.FS, "broken/cm.yaml")
			assert.NoError(t, err)
			assert.Equal(t, string(pinned), manifesttest.YAML(data))
			if variant == "working-tree-source" {
				id.Namespace = "beta"
				beta, ok := st.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
				assert.FatalIf(
					t,
					!ok || beta.LocalRoot != root || beta.LocalPath == root || beta.LocalPath == artifact.LocalPath || beta.Key != "" ||
						beta.FS == nil,
					"expected beta working-tree artifact, got %+v",
					beta,
				)
				current, err := fs.ReadFile(beta.FS, "broken/cm.yaml")
				assert.NoError(t, err)
				assert.Equal(t, string(current), invalid)
			}
		})
	}
}

func TestDiscovery_FixtureInheritedHeldErrors(t *testing.T) {
	t.Parallel()
	for _, variant := range []struct {
		name, namespace string
		pinned          bool
	}{
		{name: "explicit-source-namespace", namespace: "flux-system"},
		{name: "implicit-source-namespace", namespace: "shifted"},
		{name: "pinned-inherited-namespace", namespace: "shifted", pinned: true},
		{name: "external-source-in-other-inherited-namespace", namespace: "shifted"},
		{name: "pinned-namespace-free-source", namespace: "shifted", pinned: true},
	} {
		t.Run(variant.name, func(t *testing.T) {
			t.Parallel()
			bootstrap := manifesttest.GitSource(bootstrapNamespace, bootstrapNamespace)
			reader := manifesttest.KustomizationFrom("", "a-held", "./held", manifesttest.GitSource("", "unknown"))
			reader.Spec.Suspend = true
			if variant.name == "explicit-source-namespace" {
				reader.Spec.SourceRef.Namespace = bootstrapNamespace
			}
			claim := manifesttest.KustomizationFrom(bootstrapNamespace, "claim", "./entries/nested", bootstrap)
			claim.Spec.TargetNamespace = "shifted"
			source := manifesttest.GitRepository(bootstrapNamespace, "pulse", sourceOrigin)
			var target string
			switch variant.name {
			case "pinned-inherited-namespace":
				source = pinnedSource(claim.Spec.TargetNamespace, reader.Spec.SourceRef.Name)
			case "pinned-namespace-free-source":
				source = pinnedSource("", reader.Spec.SourceRef.Name)
				target = claim.Spec.TargetNamespace
			case "external-source-in-other-inherited-namespace":
				source = manifesttest.GitRepository("", reader.Spec.SourceRef.Name, sourceOrigin+"-other")
				target = "beta"
			}
			data := manifesttest.ConfigMap("", "held", nil)
			files := map[string]string{
				"flux/entry.yaml": manifesttest.YAML(
					manifesttest.KustomizationFrom(bootstrapNamespace, "entry", "./entries", bootstrap),
				),
				"entries/kustomization.yaml":        manifesttest.Resources("nested/child.yaml"),
				"entries/nested/kustomization.yaml": manifesttest.Resources("child.yaml"),
				"entries/nested/child.yaml":         manifesttest.YAML(reader),
				"sources/repo.yaml":                 manifesttest.Manifests(claim, source),
				"held/broken.yaml":                  manifesttest.YAML(data),
				"held/kustomization.yaml":           manifesttest.Resources("broken.yaml"),
			}
			delayedSources(files, target)
			root, _ := testutil.TaggedTree(t, sourceOrigin, sourceTag, files)
			testutil.WriteFile(t, root, "held/broken.yaml", manifesttest.Truncated(data))
			st := discoverHeld(t, root, "held")
			ks, ok := st.Get[*manifest.Kustomization](testutil.KustomizationID("shifted", "a-held"))
			assert.FatalIf(
				t,
				!ok || ks.Path != "./held" || ks.SourceRef.Name != "unknown",
				"expected surviving inherited consumer, got %+v",
				ks,
			)
			var sourceRef manifest.NamedResource
			for ref := range manifest.References(ks, manifest.ReferenceRelations) {
				if ref.Use == "source" {
					sourceRef = ref.NamedResource
					break
				}
			}
			assert.Equal(t, sourceRef.Namespace, variant.namespace)
			if variant.pinned {
				artifact, ok := st.GetArtifact(sourceRef, store.ArtifactContent).(*store.SourceArtifact)
				assert.FatalIf(
					t,
					!ok || artifact.LocalRoot != root || artifact.LocalPath == root,
					"expected genuine inherited source pin, got %+v",
					artifact,
				)
			}
		})
	}
}

func assertHeldSource(t *testing.T, st *store.Store, namespace string) {
	t.Helper()
	ks, ok := st.Get[*manifest.Kustomization](testutil.KustomizationID(namespace, "apps"))
	assert.FatalIf(
		t,
		!ok || ks.SourceRef.Namespace != "" || ks.Path != "./broken",
		"expected implicit source in consumer namespace, got %+v",
		ks,
	)
	for ref := range manifest.References(ks, manifest.ReferenceRelations) {
		if ref.Use == "source" {
			assert.Equal(t, ref.Namespace, namespace)
			return
		}
	}
	t.Fatal("missing source reference")
}
