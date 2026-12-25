package discovery

import (
	"errors"
	"path/filepath"
	"testing"
	"testing/fstest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestPlan_ResolvedEntryDeclarations(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	owner := manifesttest.Kustomization("apps", "owner", "./entry")
	owner.Spec.PostBuild = &kustomizev1.PostBuild{
		Substitute: map[string]string{"SYNC_PATH": "./entry", "SYNC_NAME": "content"},
	}
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
		"owner.yaml":               manifesttest.ManifestFile(owner),
		"entry/kustomization.yaml": {Data: []byte(manifesttest.Resources("instance.yaml", "child.yaml"))},
		"entry/instance.yaml": manifesttest.ManifestFile(
			&fluxopv1.FluxInstance{
				Name:      "instance",
				Namespace: "apps",
				Spec: fluxopv1.FluxInstanceSpec{
					Sync: &fluxopv1.Sync{
						Kind: sourcev1.GitRepositoryKind,
						URL:  "https://fixture.invalid/checkout.git",
						Ref:  "refs/heads/main",
						Path: "${SYNC_PATH}",
						Name: "${SYNC_NAME}",
					},
				},
			},
		),
		"entry/child.yaml": manifesttest.ManifestFile(
			manifesttest.KustomizationFrom("apps", "child", "${SYNC_PATH}", manifesttest.GitSource("", "${SYNC_NAME}")),
		),
	}}
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, input)
	d := newDiscoverer(&Config{Path: root, Input: input, Store: st, Trees: testTrees(t)})
	t.Cleanup(d.Close)
	configureSelection(t, d.loader, selection.Request{Changed: true})
	d.loader.SourceRoot = root
	_, err := d.loader.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, d.loader.FinalizeIndex(t.Context(), root, false))

	source := &manifest.GitRepository{Name: "content", Namespace: "apps"}
	want := manifest.EntryApplication{Source: source.Named(), Path: "./entry"}
	child, known := d.loader.Occurrence(testutil.KustomizationID("apps", "child"))
	assert.Equal(t, known, true)
	assert.Equal(t, child.Declaration.File, "entry/child.yaml")
	authored, _ := manifest.ApplicationFor(child.EffectiveObject())
	assert.FatalIf(t, authored == want, "checkout fixture did not distinguish authored and resolved application")

	planner := entryPlanner{session: d, inputs: map[string]*store.SourceArtifact{root: input}}
	instance, known := d.loader.Occurrence(manifest.NamedResource{
		Group: manifest.FluxOperatorDomain, Kind: fluxopv1.FluxInstanceKind, Namespace: "apps", Name: "instance",
	})
	assert.Equal(t, known, true)
	generated, err := planner.scopeGeneration(&instance, instance.EffectiveObject())
	assert.NoError(t, err)
	assert.FatalIf(t, len(generated) != 2, "generated %d declarations, want 2", len(generated))
	assert.Equal(t, generated[0].Identity, want.Source)
	application, applies := generated[1].EntryApplication()
	assert.Equal(t, applies, true)
	assert.Equal(t, application, want)

	policy := &countedCheckoutPolicy{BaseManifest: child.EffectiveObject()}
	child.Object = policy
	invalidNamespace := child
	mismatch := *policy.BaseManifest.(*manifest.Kustomization)
	mismatch.TargetNamespace = "elsewhere"
	invalidNamespace.Object = &mismatch
	outside := child
	outside.Declaration.File = "outside/child.yaml"
	scope := rootScope{occurrences: []selection.OccurrenceFacts{instance, child, invalidNamespace, outside}}
	entry, err := planner.scopedEntry(t.Context(), source.Named(), source, &scope)
	assert.NoError(t, err)
	assert.Equal(t, entry, entryAccepted)
	calls := policy.calls
	assert.ErrorIf(t, calls == 0, "checkout did not read the Kustomization emission policy")
	admission := d.admission()
	targets := scope.targets
	assert.FatalIf(t, len(targets) != 2, "checkout yielded %d candidates, want two Kustomizations", len(targets))

	selected := scopedSource{object: source}
	for i, path := range []string{filepath.Join(root, "entry"), ""} {
		target := &targets[i]
		assert.Equal(t, target.application, want)
		assert.Equal(t, admission.checkoutTarget(
			&target.application, target.occurrence, target.occurrence.EffectiveObject(), &selected,
		), path)
	}
	assert.ErrorIf(t, policy.calls != calls, "checkout reread the emission policy for the same input")

	replacement := *input
	replacement.LocalRoot = t.TempDir()
	admission.input = &replacement
	entry, err = planner.scopedEntry(t.Context(), source.Named(), source, &scope)
	assert.NoError(t, err)
	assert.Equal(t, entry, entryAccepted)
	assert.FatalIf(t, len(scope.targets) != 2, "replacement yielded %d candidates, want two", len(scope.targets))
	assert.Equal(t, scope.targets[0].checkoutPath, filepath.Join(replacement.LocalRoot, "entry"))
	target := &scope.targets[0]
	assert.Equal(t, admission.checkoutTarget(
		&target.application, target.occurrence, target.occurrence.EffectiveObject(), &selected,
	), filepath.Join(replacement.LocalRoot, "entry"))
	assert.ErrorIf(t, policy.calls != calls, "checkout reread the emission policy for the replacement input")

	unrelated := replacement
	unrelated.LocalPath = t.TempDir()
	unrelated.LocalRoot = ""
	admission.input = &unrelated
	entry, err = planner.scopedEntry(t.Context(), source.Named(), source, &scope)
	assert.NoError(t, err)
	assert.Equal(t, entry, entryUnscoped)
	assert.Equal(t, scope.targets[0].checkoutPath, "")
}

type entryPlannerSyncCase struct {
	name, file, path string
	mounted, reject  bool
	want             bool
}

func TestEntryPlanner_SyncScope(t *testing.T) {
	t.Parallel()
	for _, tc := range []entryPlannerSyncCase{
		{name: "mounted", file: "other/instance.yaml", path: "./elsewhere", mounted: true, want: true},
		{name: "rejected", file: "entry/instance.yaml", path: "./entry", reject: true},
		{name: "replaced pair", file: "other/instance.yaml", path: "./elsewhere"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testEntryPlannerSyncScope(t, &tc)
		})
	}
}

func testEntryPlannerSyncScope(t *testing.T, tc *entryPlannerSyncCase) {
	t.Helper()
	root := t.TempDir()
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}}
	st := store.New()
	cfg := testConfig(t, Config{Store: st, Input: input, RepoRoot: root, Path: filepath.Join(root, "entry")})
	d := newDiscoverer(&cfg)
	t.Cleanup(d.Close)
	d.resolvedSources = &entrySourcePublisher{store: st, mutable: map[manifest.NamedResource]entryResolution{}}

	var source manifest.BaseManifest = &manifest.OCIRepository{
		Name: "sync", Namespace: "apps", URL: "oci://fixture.invalid/repo",
	}
	if !tc.mounted && !tc.reject {
		source = &manifest.GitRepository{Name: "sync", Namespace: "apps", URL: "https://fixture.invalid/repo"}
	}
	id := source.Named()
	app := manifest.NewEntryKustomization(id, tc.path, manifest.NamedResource{})
	app.Name, app.Namespace = "sync", "apps"
	previousApp := *app
	previousApp.Path = "./entry"
	previous := &syncSource{source: source, application: &previousApp}
	mount := &store.SourceArtifact{Provider: store.ProviderAlias, LocalPath: t.TempDir(), LocalRoot: root, FS: input.FS}
	d.resolvedSources.record(id, &entryResolution{
		object: source, input: input, artifact: mount, entry: true, projected: true,
		sync: previous, provider: store.ProviderAlias,
	})
	selected := selection.OccurrenceFacts{
		Identity: id, Object: source, Declaration: selection.OccurrenceID{Source: root, File: tc.file},
	}
	if tc.mounted {
		selected.Declaration.Source, selected.Mounted = mount.LocalPath, mount
	}
	application := d.loader.ProducerFacts(app).Occurrence
	application.Declaration, application.Mounted = selected.Declaration, selected.Mounted
	scope := rootScope{occurrences: []selection.OccurrenceFacts{selected, application}}
	if tc.reject {
		other := &manifest.GitRepository{Name: "other", Namespace: "apps"}
		st.AddObject(other)
		st.SetArtifact(other.Named(), input)
		narrow := manifest.NewEntryKustomization(other.Named(), "./entry/nested", manifest.NamedResource{})
		narrow.Name, narrow.Namespace = "narrow", "apps"
		occurrence := d.loader.ProducerFacts(narrow).Occurrence
		occurrence.Declaration = selection.OccurrenceID{Source: root, File: "entry/nested/ks.yaml"}
		scope.occurrences = append(scope.occurrences, occurrence)
	}
	sourceChild := store.Child{Obj: source, VisibleGeneration: true}
	planner := entryPlanner{
		session: d,
		inputs:  map[string]*store.SourceArtifact{selected.Declaration.Source: selected.Mounted},
		objects: map[occurrenceKey]store.Child{
			objectKey(&selected, selected.Mounted):    sourceChild,
			objectKey(&application, selected.Mounted): {Obj: app, VisibleGeneration: true},
		},
	}
	_, err := planner.source(t.Context(), &clusterRoot{}, &rootApplication{
		visit: &rootVisit{scope: &scope, occurrence: &application}, application: manifest.EntryApplication{Source: id},
	}, &manifest.Reference{NamedResource: id})
	assert.Equal(t, errors.Is(err, errPendingSources), tc.want)
	if !tc.want {
		assert.NoError(t, err)
	}
	binding := d.resolvedSources.snapshot()[id]
	assert.Equal(t, binding.artifact != nil, tc.want)
	if tc.want {
		assert.Equal(t, binding.sync, previous)
	} else {
		assert.Equal(t, binding.sync == nil, true)
	}
}

func TestPlan_ExternalURLBootstrapSource(t *testing.T) {
	t.Parallel()
	for _, scan := range []string{".", "tenants/x"} {
		t.Run(scan, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			source := manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindGitRepository,
				Namespace: "flux-system",
				Name:      "external",
			}
			input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
				"tenants/x/ks.yaml": manifesttest.ManifestFile(
					manifesttest.KustomizationFrom(
						source.Namespace,
						"sync",
						"./",
						manifesttest.GitSource("", "external"),
					),
				),
				"tenants/x/source.yaml": manifesttest.ManifestFile(
					manifesttest.GitRepository("flux-system", "external", "https://other.invalid/other.git"),
				),
			}}
			entries, err := Plan(t.Context(), testConfig(t, Config{Input: input, Path: filepath.Join(root, scan)}))
			assert.NoError(t, err)
			assert.FatalIf(t, len(entries) != 1, "got %d planned entries, want one", len(entries))
			binding := entries[0].prepared.sources[source]
			assert.FatalIf(t, binding.artifact == nil, "no checkout binding for %s", source)
			assert.Equal(t, (binding.artifact.Provider == store.ProviderAlias), true)
			assert.Equal(t, binding.artifact.OriginPath(binding.artifact.LocalPath), root)
		})
	}
}
