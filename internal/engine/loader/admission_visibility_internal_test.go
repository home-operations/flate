package loader

import (
	"testing"
	"testing/fstest"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func settingsConsumer() *kustomizev1.Kustomization {
	return &kustomizev1.Kustomization{Name: "consumer", Namespace: "apps", Spec: kustomizev1.KustomizationSpec{
		Path: "./app",
		PostBuild: &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: "settings"}},
		},
	}}
}

func duplicateAdmissionInputPair(t *testing.T, scenario string) ([2]*Loader, [2]*store.Store) {
	t.Helper()
	var loaders [2]*Loader
	var stores [2]*store.Store
	for side := range loaders {
		root := t.TempDir()
		data := manifesttest.ConfigMap("apps", "settings", map[string]string{"VALUE": "old"})
		files := fstest.MapFS{
			"flux/consumer.yaml":     manifesttest.ManifestFile(settingsConsumer()),
			"app/kustomization.yaml": {Data: []byte(manifesttest.Resources())},
			"a/settings.yaml":        manifesttest.ManifestFile(data),
			"b/settings.yaml":        manifesttest.ManifestFile(data),
			".sourceignore":          {},
		}
		if side == 1 {
			ignore := "a/settings.yaml\n"
			if scenario == "last_hidden" {
				ignore += "b/settings.yaml\n"
			}
			files[".sourceignore"].Data = []byte(ignore)
			if scenario == "changed_content" {
				data.Data["VALUE"] = "new"
				files["b/settings.yaml"] = manifesttest.ManifestFile(data)
			}
		}
		view, _, err := gittree.New(
			t.Context(),
			nil,
			plumbing.ZeroHash,
			gittree.ViewOptions{Mode: gittree.Source, Current: files},
		)
		assert.NoError(t, err)
		st := store.New()
		stores[side] = st
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: view},
		)
		l := New(st)
		loaders[side] = l
		l.SourceRoot = root
		configureSelection(t, l, selection.Request{Changed: true})

		_, err = l.Load(t.Context(), root, manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	}
	return loaders, stores
}

func admissionVisibilityPair(t *testing.T, policy string, hide bool) ([2]*Loader, [2]*store.Store) {
	t.Helper()
	var loaders [2]*Loader
	var stores [2]*store.Store
	for side := range loaders {
		root := t.TempDir()
		st := store.New()
		stores[side] = st
		ignore := "# unchanged visibility\n"
		if side == 1 {
			ignore = "# new comment\n"
			if hide {
				ignore += "settings.yaml\n"
				if policy == "krmignore" {
					ignore += "unused.yaml\nready.yaml\n"
				}
			}
		}
		ordering := manifesttest.Kustomization("apps", "ordering", "./ordering")
		ordering.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "ready"}}
		files := fstest.MapFS{
			".krmignore": {Data: []byte(ignore)},
			"opaque.yaml": manifesttest.ManifestFile(
				&helmv2.HelmRelease{
					Name:      "opaque",
					Namespace: "apps",
					Spec: helmv2.HelmReleaseSpec{
						ChartRef: &helmv2.CrossNamespaceSourceReference{
							Kind: sourcev1.OCIRepositoryKind,
							Name: "absent",
						},
					},
				},
			),
			"consumer.yaml": manifesttest.ManifestFile(settingsConsumer()),
			"stable.yaml":   manifesttest.ManifestFile(manifesttest.Kustomization("apps", "stable", "./stable")),
			"ordering.yaml": manifesttest.ManifestFile(ordering),
			"ready.yaml":    manifesttest.ManifestFile(manifesttest.Kustomization("apps", "ready", "./ready")),
			"settings.yaml": manifesttest.ManifestFile(
				manifesttest.ConfigMap("apps", "settings", map[string]string{"VALUE": "unchanged"}),
			),
			"unused.yaml": manifesttest.ManifestFile(
				manifesttest.GitRepository("apps", "unused", "https://fixture.invalid/unused"),
			),
		}
		for _, directory := range []string{"app", "stable", "ordering", "ready"} {
			files[directory+"/kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.Resources())}
		}
		input, _, err := gittree.New(
			t.Context(),
			nil,
			plumbing.ZeroHash,
			gittree.ViewOptions{Mode: gittree.Direct, Current: files},
		)
		assert.NoError(t, err)
		if policy != "krmignore" {
			delete(files, ".krmignore")
			view := gittree.ViewOptions{Mode: gittree.Source, Current: files}
			if policy == "sourceignore" {
				files[".sourceignore"] = &fstest.MapFile{Data: []byte(ignore)}
			} else {
				view.Ignore = ignore
			}
			input, _, err = gittree.New(t.Context(), nil, plumbing.ZeroHash, view)
			assert.NoError(t, err)
		}
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
		)
		l := New(st)
		loaders[side] = l
		l.SourceRoot = root
		configureSelection(t, l, selection.Request{Changed: true})

		_, err = l.Load(t.Context(), root, manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	}
	return loaders, stores
}
