package loader

import (
	"cmp"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/fstest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestEntryFrontier_MetadataComponents(t *testing.T) {
	t.Parallel()
	const root = "apps/workload"
	const shared = "shared/kustomization.yaml"
	component := types.Kustomization{
		APIVersion: types.ComponentVersion, Kind: types.ComponentKind,
		CommonAnnotations: map[string]string{"team": "ops"},
	}
	withResource := component
	withResource.Resources = []string{"extra.yaml"}
	opaque := component
	opaque.Patches = []types.Patch{{Path: "patch.yaml"}}
	cycle := component
	cycle.Components = []string{"."}
	data := manifesttest.ConfigMap("apps", "settings", nil)
	owner := manifesttest.Kustomization("apps", "owner", "./entry")
	for _, tc := range []struct {
		name      string
		component string
		files     map[string]string
		build     bool
	}{
		{name: "data", component: manifesttest.YAML(component)},
		{name: "component data", component: manifesttest.YAML(withResource), files: map[string]string{
			"shared/extra.yaml": manifesttest.YAML(manifesttest.ConfigMap("apps", "extra", nil)),
		}},
		{name: "application", component: manifesttest.YAML(component), files: map[string]string{
			root + "/object.yaml": manifesttest.YAML(owner),
		}, build: true},
		{name: "component application", component: manifesttest.YAML(withResource), files: map[string]string{
			"shared/extra.yaml": manifesttest.YAML(owner),
		}, build: true},
		{name: "incomplete data", component: manifesttest.YAML(component), files: map[string]string{
			root + "/object.yaml": manifesttest.Truncated(data),
		}, build: true},
		{name: "uncertain identity", component: manifesttest.YAML(component), files: map[string]string{
			root + "/object.yaml": manifesttest.YAML(manifesttest.ConfigMap("apps", "${NAME}", nil)),
		}, build: true},
		{name: "conflicting declarations", component: manifesttest.YAML(component), files: map[string]string{
			root + "/object.yaml": manifesttest.Manifests(data,
				manifesttest.ConfigMap("apps", "settings", map[string]string{"color": "blue"})),
		}, build: true},
		{name: "ambiguous component", component: manifesttest.YAML(component), files: map[string]string{
			"shared/Kustomization": manifesttest.YAML(component),
		}, build: true},
		{name: "missing component", build: true},
		{name: "missing component resource", component: manifesttest.YAML(withResource), build: true},
		{name: "wrong kind", component: manifesttest.Resources(), build: true},
		{name: "patch", component: manifesttest.YAML(opaque), build: true},
		{name: "cycle", component: manifesttest.YAML(cycle), build: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			files := fstest.MapFS{
				root + "/kustomization.yaml": {Data: []byte(manifesttest.YAML(types.Kustomization{
					Resources: []string{"object.yaml"}, Components: []string{"../../shared"},
				}))},
				root + "/object.yaml": manifesttest.ManifestFile(data),
			}
			if tc.component != "" {
				files[shared] = &fstest.MapFile{Data: []byte(tc.component)}
			}
			for name, body := range tc.files {
				files[name] = &fstest.MapFile{Data: []byte(body)}
			}
			l := New(store.New())
			input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: files}
			_, packages, err := l.ApplicationPackages(t.Context(), input, ApplicationPackageScope{Root: root})
			assert.NoError(t, err)
			if tc.build {
				assert.FatalIf(t, len(packages) != 1, "packages = %v", packages)
				assert.Equal(t, packages[0].RequiresBuild, true)
			} else {
				assert.Equal(t, len(packages), 0)
			}
			generated := &store.SourceArtifact{Provider: store.ProviderGenerator, LocalPath: input.LocalPath, FS: files}
			filter := selection.EntryFilter{
				Inputs: []manifest.NamedResource{{Kind: manifest.KindConfigMap, Name: "other"}},
			}
			match, err := l.EntryFrontier(t.Context(), generated, root, filter)
			assert.NoError(t, err)
			assert.Equal(t, match == selection.EntryPossible, tc.build)
		})
	}
}

func TestEntryFrontier_CopiedPackage(t *testing.T) {
	t.Parallel()
	const root = "inputs/bundle"
	const data = "data.yaml"
	for _, tc := range []struct {
		name, recipe string
		want         selection.EntryMatch
	}{
		{name: "data", recipe: manifesttest.Resources(data), want: selection.EntryDataOnly},
		{name: "application", recipe: manifesttest.Resources("owner.yaml"), want: selection.EntryPossible},
		{name: "missing resource", recipe: manifesttest.Resources("missing.yaml"), want: selection.EntryPossible},
		{name: "outside copy", recipe: manifesttest.Resources("../data.yaml"), want: selection.EntryPossible},
		{name: "missing recipe", want: selection.EntryPossible},
		{name: "component", recipe: manifesttest.YAML(types.Kustomization{
			APIVersion: types.ComponentVersion, Kind: types.ComponentKind, Resources: []string{data},
		}), want: selection.EntryPossible},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cm := manifesttest.ManifestFile(manifesttest.ConfigMap("apps", "settings", nil))
			files := fstest.MapFS{
				root + "/data.yaml":  cm,
				"inputs/data.yaml":   cm,
				root + "/owner.yaml": manifesttest.ManifestFile(manifesttest.Kustomization("apps", "owner", "./app")),
			}
			if tc.recipe != "" {
				files[root+"/kustomization.yaml"] = &fstest.MapFile{Data: []byte(tc.recipe)}
			}
			input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: files}
			l := New(store.New())
			defer l.Close()
			match, err := l.EntryFrontier(t.Context(), input, ".", selection.EntryFilter{ProducerRoot: root})
			assert.NoError(t, err)
			assert.Equal(t, match, tc.want)
		})
	}
}

func TestEntryFrontier_GeneratedPackageInputs(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	files := fstest.MapFS{
		"kustomization.yaml": {Data: []byte(manifesttest.YAML(types.Kustomization{
			Resources: []string{"data.yaml"}, Components: []string{"shared"},
		}))},
		"shared/kustomization.yaml": {Data: []byte(manifesttest.YAML(types.Kustomization{
			APIVersion: types.ComponentVersion, Kind: types.ComponentKind,
			CommonAnnotations: map[string]string{"team": "ops"},
		}))},
		"data.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("apps", "settings", nil)),
	}
	var reads atomic.Int64
	input := &store.SourceArtifact{Provider: store.ProviderGenerator, LocalPath: root, FS: parsedReadFS{
		FS: files, reads: map[string]*atomic.Int64{
			"kustomization.yaml": &reads, "shared/kustomization.yaml": &reads, "data.yaml": &reads,
		},
	}}
	l := New(store.New())
	l.documents.setSources(map[string]*store.SourceArtifact{root: input})
	l.documents.compact = true
	l.documents.intent = manifest.IncidentalDocuments
	l.documents.read(root)
	l.documents.read(filepath.Join(root, "shared"))
	file := filepath.Join(root, "data.yaml")
	l.documents.read(file)
	_, err := l.documents.censusFile(t.Context(), file, manifest.ParseDocOptions{})
	assert.NoError(t, err)
	l.frozen = true
	filter := selection.EntryFilter{
		Inputs: []manifest.NamedResource{{Kind: manifest.KindConfigMap, Name: "other"}},
	}
	match, err := l.EntryFrontier(t.Context(), input, ".", filter)
	assert.NoError(t, err)
	assert.Equal(t, match, selection.EntryDataOnly)
	match, err = l.EntryFrontier(t.Context(), input, ".", selection.EntryFilter{})
	assert.NoError(t, err)
	assert.Equal(t, match, selection.EntryPossible)
	_, packages, err := l.ApplicationPackages(t.Context(), input, ApplicationPackageScope{Root: "."})
	assert.NoError(t, err)
	assert.Equal(t, len(packages), 0)
	assert.Equal(t, reads.Load(), int64(3))

	replaced := input.WithSourceView(fstest.MapFS{
		"kustomization.yaml": files["kustomization.yaml"],
		"data.yaml":          files["data.yaml"],
		"shared/kustomization.yaml": {Data: []byte(manifesttest.YAML(types.Kustomization{
			APIVersion: types.ComponentVersion, Kind: types.ComponentKind, Resources: []string{"entry.yaml"},
		}))},
		"shared/entry.yaml": manifesttest.ManifestFile(manifesttest.Kustomization("apps", "entry", "./cluster")),
	})
	match, err = l.EntryFrontier(t.Context(), replaced, ".", filter)
	assert.NoError(t, err)
	assert.Equal(t, match, selection.EntryPossible)
	assert.Equal(t, l.documents.artifacts[root], input)
}

func TestEntryFrontier_GeneratedSourceTargets(t *testing.T) {
	t.Parallel()
	wanted := manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindExternalArtifact, Namespace: "apps", Name: "site-a",
	}
	for _, tc := range []struct {
		name, output, namespace string
		substitute              bool
		want                    selection.EntryMatch
	}{
		{name: "unrelated output", output: "db-{app}", want: selection.EntryNoMatch},
		{name: "target namespace", output: "site-{app}", want: selection.EntryPossible},
		{name: "explicit namespace", output: "site-{app}", namespace: "other", want: selection.EntryNoMatch},
		{name: "post-build name", output: "${PREFIX}-{app}", substitute: true, want: selection.EntryPossible},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			owner := &manifest.Kustomization{Name: "owner", Namespace: "infra"}
			owner.Path, owner.TargetNamespace = "app", "apps"
			if tc.substitute {
				owner.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"PREFIX": "site"}}
			}
			generator := &watcherv1.ArtifactGenerator{
				Name: "generate", Namespace: "infra",
				Spec: watcherv1.ArtifactGeneratorSpec{
					PathPattern:     "@repo/apps/{app}",
					OutputArtifacts: []watcherv1.OutputArtifact{{Name: tc.output, Namespace: tc.namespace}},
				},
			}
			input := &store.SourceArtifact{Provider: store.ProviderGenerator, LocalPath: t.TempDir(), FS: fstest.MapFS{
				"app/kustomization.yaml": {Data: []byte(manifesttest.Resources("generator.yaml"))},
				"app/generator.yaml":     manifesttest.ManifestFile(generator),
			}}
			l := New(store.New())
			defer l.Close()
			match, err := l.EntryFrontier(t.Context(), input, owner.Path, selection.EntryFilter{
				SourceOwner: owner, Inputs: []manifest.NamedResource{wanted},
			})
			assert.NoError(t, err)
			assert.Equal(t, match, tc.want)
		})
	}
}

func TestEntryFrontier_GeneratedSourceOwner(t *testing.T) {
	t.Parallel()
	wanted := manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindExternalArtifact, Namespace: "apps", Name: "bundle",
	}
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
	owner.Path, owner.TargetNamespace, owner.Components = "app", "apps", []string{"../shared"}
	filter := selection.EntryFilter{SourceOwner: owner, Inputs: []manifest.NamedResource{wanted}}
	component := types.Kustomization{
		APIVersion: types.ComponentVersion, Kind: types.ComponentKind, Resources: []string{"extra.yaml"},
	}
	patched := func(kind, body string) *types.Kustomization {
		c := component
		c.Patches = []types.Patch{{Target: &types.Selector{Kind: kind}, Patch: body}}
		return &c
	}
	data := manifesttest.ConfigMap("", "${APP}-settings", nil)
	service := &corev1.Service{Name: "status"}
	generator := &watcherv1.ArtifactGenerator{Name: "${APP}", Spec: watcherv1.ArtifactGeneratorSpec{
		OutputArtifacts: []watcherv1.OutputArtifact{{Name: wanted.Name}},
	}}
	ordinary := manifesttest.ManifestFile(service)
	plainList := manifesttest.ManifestFile(manifesttest.List(service, data))
	hidden := manifesttest.ManifestFile(manifesttest.List(service, generator))
	version, kind := manifesttest.Document(service), manifesttest.Document(service)
	version["apiVersion"], kind["kind"] = "${API}", "${KIND}"
	for _, tc := range []struct {
		name      string
		component *types.Kustomization
		extra     *fstest.MapFile
		chart     string
		want      selection.EntryMatch
	}{
		{name: "missing component", want: selection.EntryPossible},
		{name: "missing resource", component: &component, want: selection.EntryPossible},
		{name: "untracked resource", component: &component, extra: ordinary, want: selection.EntryNoMatch},
		{name: "list with data", component: &component, extra: plainList, want: selection.EntryNoMatch},
		{name: "templated data", component: &component, extra: manifesttest.ManifestFile(data), want: selection.EntryNoMatch},
		{name: "generator inside list", component: &component, extra: hidden, want: selection.EntryPossible},
		{
			name: "dynamic API", component: &component, want: selection.EntryPossible,
			extra: &fstest.MapFile{Data: []byte(manifesttest.YAML(version))},
		},
		{
			name: "dynamic kind", component: &component, want: selection.EntryPossible,
			extra: &fstest.MapFile{Data: []byte(manifesttest.YAML(kind))},
		},
		{
			name: "service patch", extra: ordinary, want: selection.EntryNoMatch,
			component: patched("Service", manifesttest.YAML(service)),
		},
		{
			name: "kind selector pattern", extra: ordinary, want: selection.EntryPossible,
			component: patched("Service|HelmRelease", manifesttest.YAML(service)),
		},
		{
			name: "JSON kind change", extra: ordinary, want: selection.EntryPossible,
			component: patched("Service", manifesttest.JSONPatch("replace", "/kind", manifest.KindArtifactGenerator)),
		},
		{
			name: "merge source change", extra: ordinary, want: selection.EntryPossible,
			component: patched(manifest.KindHelmRelease, manifesttest.YAML(testutil.HelmRelease("app", "apps", "", wanted))),
		},
		{
			name: "component patch", extra: ordinary, want: selection.EntryPossible,
			component: patched(manifest.KindHelmRelease, manifesttest.JSONPatch("replace", "/spec/chartRef/name", wanted.Name)),
		},
		{name: "release reads source", component: &component, extra: ordinary, chart: wanted.Name, want: selection.EntryPossible},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ref := wanted
			ref.Name = cmp.Or(tc.chart, "other")
			files := fstest.MapFS{
				"app/kustomization.yaml": {Data: []byte(manifesttest.YAML(types.Kustomization{
					Resources:          []string{"release.yaml"},
					ConfigMapGenerator: []types.ConfigMapArgs{{Name: "settings", LiteralSources: []string{"mode=on"}}},
				}))},
				"app/release.yaml": manifesttest.ManifestFile(testutil.HelmRelease("app", "apps", "", ref)),
			}
			if tc.component != nil {
				files["shared/kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.YAML(tc.component))}
			}
			if tc.extra != nil {
				files["shared/extra.yaml"] = tc.extra
			}
			l := New(store.New())
			defer l.Close()
			input := &store.SourceArtifact{Provider: store.ProviderGenerator, LocalPath: t.TempDir(), FS: files}
			match, err := l.EntryFrontier(t.Context(), input, owner.Path, filter)
			assert.NoError(t, err)
			assert.Equal(t, match, tc.want)
		})
	}
}
