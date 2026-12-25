package source

import (
	"path/filepath"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/discovery"
	src "github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/controllertest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestController_FixtureLocalSourcesNeverFetch(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindGitRepository, manifest.KindOCIRepository, manifest.KindBucket} {
		t.Run("missing/"+kind, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			consumer := &manifest.Kustomization{
				Name: "consumer", Namespace: "apps", Path: "./payload",
				SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: kind, Name: "shared", Namespace: "sources"},
			}
			st.AddObject(consumer)
			result, err := runDiscovery(t.Context(), discovery.Config{Path: root, Store: st})
			assert.NoError(t, err)
			t.Cleanup(result.Close)
			id := consumer.SourceID()
			artifact, ok := st.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
			assert.Equal(t, ok, true)
			assert.Equal(t, (artifact.Provider == store.ProviderAlias), true)
			child, resolved, _, err := result.Admission.Resolve(t.Context(), id, st.GetObject(id), nil)
			assert.NoError(t, err)
			assert.Equal(t, child.Obj == st.GetObject(id), true)
			assert.Equal(t, resolved == artifact, true)
			fetcher := &fakeFetcher{}
			controller, isolated := newController(t, map[string]src.Fetcher{kind: fetcher})
			isolated.AddObject(child.Obj)
			isolated.SetArtifact(id, artifact)
			info := controllertest.DispatchToFixpoint(t.Context(), t, controllertest.Dispatch{
				Tasks: controller.Tasks, Store: isolated, ID: id, ReconcileNode: controller.ReconcileNode,
			})
			assert.Equal(t, info.Status, store.StatusReady)
			assert.Equal(t, fetcher.calls, 0)
		})
	}
	for _, variant := range []string{"tag", "commit", "semver", "head", "no-ref", "inherited", "root", "late", "early"} {
		t.Run(variant, func(t *testing.T) {
			t.Parallel()
			root := localSourceTree(t, variant)
			st := store.New()
			result, err := runDiscovery(t.Context(), discovery.Config{Path: filepath.Join(root, "flux"), Store: st})
			assert.NoError(t, err)
			t.Cleanup(result.Close)
			fetcher := &fakeFetcher{}
			var admitted int
			for _, source := range st.ListAs[*manifest.GitRepository](sourcev1.GroupVersion.Group, manifest.KindGitRepository) {
				artifact, ok := st.GetArtifact(source.Named(), store.ArtifactContent).(*store.SourceArtifact)
				if !ok || artifact.FS == nil {
					continue
				}
				admitted++
				controller, isolated := newController(t, map[string]src.Fetcher{manifest.KindGitRepository: fetcher})
				isolated.AddObject(source)
				isolated.SetArtifact(source.Named(), artifact)
				info := controllertest.DispatchToFixpoint(
					t.Context(),
					t,
					controllertest.Dispatch{
						Tasks:         controller.Tasks,
						Store:         isolated,
						ID:            source.Named(),
						ReconcileNode: controller.ReconcileNode,
					},
				)
				assert.FatalIf(
					t,
					info.Status != store.StatusReady,
					"admitted source %s status = %+v",
					source.Named(),
					info,
				)
			}
			assert.FatalIf(t, admitted == 0, "fixture supplied no admitted source")
			assert.Equal(t, fetcher.calls, 0)
		})
	}
}

func localSourceTree(t *testing.T, variant string) string {
	t.Helper()
	const tag, tip = "v1.0.0", "v2.0.0"
	source := manifesttest.GitRepository("flux-system", "pinned", "git://source.invalid/cluster")
	app := manifesttest.KustomizationFrom(
		source.Namespace,
		"apps",
		"./apps",
		manifesttest.GitSource("", source.Name),
	)
	cm := manifesttest.ConfigMap(app.Namespace, app.Name, nil)
	files := map[string]string{
		"apps/cm.yaml":            manifesttest.YAML(cm),
		"apps/kustomization.yaml": manifesttest.Resources("cm.yaml"),
	}
	if variant == "root" {
		app.Spec.Path = "./"
		files["kustomization.yaml"] = manifesttest.Resources("apps")
	}
	root, repo := testutil.TaggedTree(t, source.Spec.URL, tag, files)
	base, err := repo.Head()
	assert.NoError(t, err)
	cm.Name = tip
	testutil.WriteFile(t, root, "apps/cm.yaml", manifesttest.YAML(cm))
	hash := testutil.GitCommitAll(
		t,
		repo,
		tip,
		&git.CommitOptions{Author: &object.Signature{Name: "test", Email: "test@example.invalid"}},
	)
	_, err = repo.CreateTag(tip, hash, nil)
	assert.NoError(t, err)
	cm.Name = "dirty"
	testutil.WriteFile(t, root, "apps/cm.yaml", manifesttest.YAML(cm))
	source.Spec.Reference = &sourcev1.GitRepositoryRef{Tag: tag}
	entry, declaration := "flux/a.yaml", "flux/z.yaml"
	switch variant {
	case "commit":
		source.Spec.Reference = &sourcev1.GitRepositoryRef{Commit: base.Hash().String()}
	case "semver":
		source.Spec.Reference = &sourcev1.GitRepositoryRef{SemVer: "<2.0.0"}
	case "head":
		source.Spec.Reference.Tag = tip
	case "no-ref":
		source.Spec.Reference = nil
	case "early", "late", "inherited":
		pub := manifesttest.KustomizationFrom(
			source.Namespace,
			"publisher",
			"./sources",
			manifesttest.GitSource("", source.Namespace),
		)
		if variant == "early" {
			entry, declaration = declaration, entry
		}
		if variant == "late" {
			pub.Spec.SourceRef.Name = "cluster"
		}
		if variant == "inherited" {
			pub.Spec.TargetNamespace, source.Namespace = source.Namespace, ""
		}
		testutil.WriteFile(t, root, declaration, manifesttest.YAML(pub))
		testutil.WriteFile(t, root, "sources/kustomization.yaml", manifesttest.Resources("source.yaml"))
		declaration = "sources/source.yaml"
	}
	testutil.WriteFile(t, root, entry, manifesttest.YAML(app))
	testutil.WriteFile(t, root, declaration, manifesttest.YAML(source))
	return root
}
