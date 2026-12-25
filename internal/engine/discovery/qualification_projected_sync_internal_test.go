package discovery

import (
	"cmp"
	"errors"
	"io/fs"
	"path/filepath"
	"slices"
	"testing"
	"testing/fstest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

type projectedSyncSourceCase struct {
	name, namespace, file, syncPath, rootPath, otherFile, otherSyncPath       string
	targetOnly, blocked, pending, foreignMount                                bool
	otherTargetOnly, authored, route, foreignRoute, want                      bool
	duplicateTemplate, requiresDeclaration, consumerTemplate, removeOtherPair bool
	parentProducer, releaseObjects, otherSuspended                            bool
}

func TestEntryPlanner_ProjectedSyncSourceAuthority(t *testing.T) {
	t.Parallel()
	for _, tc := range []projectedSyncSourceCase{
		{name: "located pair", namespace: "gitops-system", file: "entry/release.yaml", want: true},
		{
			name: "child and parent producer", namespace: "gitops-system", file: "entry/release.yaml",
			parentProducer: true, want: true,
		},
		{name: "mixed chart", namespace: "gitops-system", file: "entry/release.yaml", consumerTemplate: true, want: true},
		{
			name:      "sole projection outside its root with matching route",
			namespace: "gitops-system", file: "other/release.yaml", rootPath: "entry", route: true,
		},
		{name: "foreign namespace", namespace: "foreign", file: "entry/release.yaml"},
		{name: "outside entry", namespace: "gitops-system", file: "other/release.yaml"},
		{name: "outside entry with matching route", namespace: "gitops-system", file: "other/release.yaml", route: true, want: true},
		{name: "outside entry with foreign route", namespace: "gitops-system", file: "other/release.yaml", route: true, foreignRoute: true},
		{name: "route with a foreign sync target", namespace: "gitops-system", file: "other/release.yaml", route: true, syncPath: "./elsewhere"},
		{name: "index-only pair", namespace: "gitops-system"},
		{name: "target only", namespace: "gitops-system", file: "entry/release.yaml", targetOnly: true},
		{
			name: "target with consuming template", namespace: "gitops-system", file: "entry/release.yaml",
			targetOnly: true, consumerTemplate: true,
		},
		{
			name: "competing templates in one producer", namespace: "gitops-system", file: "entry/release.yaml",
			duplicateTemplate: true,
		},
		{
			name: "requires declaration", namespace: "gitops-system", file: "entry/release.yaml",
			requiresDeclaration: true,
		},
		{name: "blocked producer", namespace: "gitops-system", file: "entry/release.yaml", blocked: true},
		{name: "requires build", namespace: "gitops-system", file: "entry/release.yaml", pending: true},
		{name: "foreign mount", namespace: "gitops-system", file: "entry/release.yaml", foreignMount: true},
		{
			name: "competing projections in one root", namespace: "gitops-system", file: "entry/release.yaml",
			rootPath: "entry", otherFile: "entry/another.yaml", releaseObjects: true,
		},
		{
			name: "active and suspended producers in one root", namespace: "gitops-system", file: "entry/release.yaml",
			rootPath: "entry", otherFile: "entry/another.yaml", releaseObjects: true, otherSuspended: true, want: true,
		},
		{
			name: "projection with target-only producer in one root", namespace: "gitops-system", file: "entry/release.yaml",
			rootPath: "entry", otherFile: "entry/another.yaml", otherTargetOnly: true, want: true,
		},
		{
			name: "projections on the same route with different destinations", namespace: "gitops-system",
			file: "other/release.yaml", rootPath: ".", otherFile: "other/another.yaml",
			otherSyncPath: "./elsewhere", route: true, want: true,
		},
		{
			name: "projection with patched-out pair in one root", namespace: "gitops-system",
			file: "entry/release.yaml", rootPath: "entry", otherFile: "entry/another.yaml",
			removeOtherPair: true, want: true,
		},
		{
			name: "projections in disjoint roots", namespace: "gitops-system", file: "entry/release.yaml",
			rootPath: "entry", otherFile: "other/another.yaml", want: true,
		},
		{name: "authored declaration", namespace: "gitops-system", file: "entry/release.yaml", authored: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testProjectedSyncSourceAuthority(t, &tc)
		})
	}
}

func testProjectedSyncSourceAuthority(t *testing.T, tc *projectedSyncSourceCase) {
	t.Helper()
	d := projectedSourceFixture(t)
	input := d.cfg.Input
	root := input.LocalPath
	syncPath := tc.syncPath
	if syncPath == "" {
		syncPath = "./entry"
	}
	instance := func(ref, path string) *manifest.RawObject {
		return &manifest.RawObject{
			APIVersion: fluxopv1.GroupVersion.String(),
			Kind:       fluxopv1.FluxInstanceKind,
			Namespace:  "gitops-system",
			Spec: map[string]any{"sync": map[string]any{
				"kind": manifest.KindGitRepository, "name": "custom-sync",
				"url": "https://fixture.invalid/repo", "ref": ref, "path": path,
			}},
		}
	}
	projected := instance("refs/heads/main", syncPath)
	application, ok := manifest.ApplicationFor(projected)
	assert.Equal(t, ok, true)
	id := application.Source
	id.Namespace = tc.namespace
	occurrence := selection.OccurrenceFacts{
		Identity:      testutil.HelmReleaseID("gitops-system", "instance"),
		Declaration:   selection.OccurrenceID{Source: root, File: tc.file},
		Targets:       []manifest.ProducerTarget{{NamedResource: id}},
		RequiresBuild: tc.pending,
	}
	if !tc.targetOnly {
		occurrence.TemplateObjects = []manifest.BaseManifest{projected}
	}
	if tc.consumerTemplate {
		consumer := manifest.NewEntryKustomization(id, "./payload", manifest.NamedResource{})
		consumer.Name, consumer.Namespace = "consumer", id.Namespace
		occurrence.TemplateObjects = append(occurrence.TemplateObjects, consumer)
	}
	if tc.duplicateTemplate {
		occurrence.TemplateObjects = append(occurrence.TemplateObjects, instance("refs/heads/other", syncPath))
	}
	if tc.blocked {
		occurrence.Refs = []manifest.Reference{{
			Use:           "dependsOn",
			NamedResource: testutil.HelmReleaseID("gitops-system", "missing"),
		}}
	}
	if tc.foreignMount {
		occurrence.Mounted = &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir()}
	}
	other := occurrence
	other.Identity.Name = "another"
	other.Declaration.File = tc.otherFile
	other.TemplateObjects = nil
	if tc.releaseObjects {
		occurrence.Object = &manifest.HelmRelease{
			Name: occurrence.Identity.Name, Namespace: occurrence.Identity.Namespace,
		}
		release := &manifest.HelmRelease{Name: other.Identity.Name, Namespace: other.Identity.Namespace}
		release.Suspend = tc.otherSuspended
		other.Catalog = manifest.CatalogObject(release, other.Identity)
	}
	planner := entryPlanner{session: d, inputs: map[string]*store.SourceArtifact{root: input}}
	scope := rootScope{occurrences: []selection.OccurrenceFacts{occurrence}}
	wantProducers := []occurrenceKey{occurrenceIdentity(&occurrence)}
	if tc.parentProducer {
		parent := occurrence
		parent.TemplateObjects = []manifest.BaseManifest{instance("refs/heads/other", syncPath)}
		scope.parent = &rootScope{occurrences: []selection.OccurrenceFacts{parent}}
	}
	if tc.route {
		origin := root
		if tc.foreignRoute {
			origin = t.TempDir()
		}
		scope.seed = &selection.OccurrenceFacts{
			Source: id, Path: "./bootstrap",
			Declaration: selection.OccurrenceID{Source: origin, File: "entry/seed.yaml"},
		}
	}
	if tc.otherFile != "" {
		if !tc.otherTargetOnly {
			template := instance("refs/heads/other", cmp.Or(tc.otherSyncPath, syncPath))
			if tc.removeOtherPair {
				remove := func(obj runtime.Object) *unstructured.Unstructured {
					doc := manifesttest.Document(obj)
					doc["$patch"] = "delete"
					return &unstructured.Unstructured{Object: doc}
				}
				patch := manifesttest.Manifests(
					remove(&sourcev1.GitRepository{Name: "custom-sync", Namespace: template.Namespace}),
					remove(&kustomizev1.Kustomization{Name: "custom-sync", Namespace: template.Namespace}),
				)
				settings, err := runtime.DefaultUnstructuredConverter.ToUnstructured(
					&fluxopv1.Kustomize{Patches: []fluxpatch.Patch{{Patch: patch}}},
				)
				assert.NoError(t, err)
				template.Spec["kustomize"] = settings
			}
			other.TemplateObjects = []manifest.BaseManifest{template}
		}
		scope.occurrences = append(scope.occurrences, other)
		wantProducers = append(wantProducers, occurrenceIdentity(&other))
	}
	var authored manifest.BaseManifest
	if tc.authored {
		authored = &manifest.GitRepository{
			Name: id.Name, Namespace: id.Namespace, URL: "https://other.invalid/repo",
		}
		d.cfg.Declarations = []store.Declaration{{Obj: authored}}
	}
	group := entrySourceGroup{
		scoped: true, rootPath: tc.rootPath,
		reference: manifest.Reference{NamedResource: id, RequiresDeclaration: tc.requiresDeclaration},
	}
	_, _, err := planner.loadSourceDeclaration(t.Context(), &scope, &group)
	assert.NoError(t, err)
	assert.Equal(t, group.sync != nil, tc.want)
	if group.sync != nil {
		assert.Equal(t, group.sync.source.Named(), application.Source)
		assert.Equal(t, group.sync.occurrence, occurrence.Declaration)
		sync, ok := manifest.ApplicationFor(group.sync.application)
		assert.Equal(t, ok, true)
		assert.Equal(t, sync, application)
		source := group.sync.source.(*manifest.GitRepository)
		assert.Equal(t, source.Reference.Name, "refs/heads/main")
		cluster := clusterRoot{Path: tc.rootPath}
		visit := rootApplication{visit: &rootVisit{scope: &scope}}
		reference := manifest.Reference{NamedResource: id}
		_, err = planner.source(t.Context(), &cluster, &visit, &reference)
		assert.Equal(t, errors.Is(err, errPendingSources), true)
		binding := d.resolvedSources.snapshot()[id]
		assert.ErrorIf(t, !slices.Equal(binding.producers, wantProducers),
			"admitted producer keys = %+v, want %+v", binding.producers, wantProducers)
		assert.Equal(t, binding.synthetic, false)
		assert.Equal(t, binding.provider, store.ProviderAlias)
		assert.FatalIf(t, !binding.artifact.WorkingTree(), "projected source did not bind the checkout")
		assert.Equal(t, binding.artifact.OriginPath(binding.artifact.LocalPath), root)
		d.cfg.Store.SetArtifact(id, binding.artifact)
		d.cfg.Store.UpdateStatus(id, store.StatusInfo{Status: store.StatusReady})
		resolved, err := planner.source(t.Context(), &cluster, &visit, &reference)
		assert.NoError(t, err)
		retained := cluster.sources[id]
		assert.ErrorIf(t, !slices.Equal(retained.producers, wantProducers),
			"recorded producer keys = %+v, want %+v", retained.producers, wantProducers)
		assert.Equal(t, resolved.input, binding.artifact)
	} else {
		assert.Equal(t, group.object, authored)
	}
}

func projectedSourceFixture(t *testing.T) *Session {
	t.Helper()
	root := t.TempDir()
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
		"entry/payload.yaml": {Data: []byte("checkout payload")},
	}}
	st := store.New()
	catalog := loader.New(st)
	t.Cleanup(catalog.Close)
	return &Session{
		cfg:             Config{Input: input, Store: st, Path: filepath.Join(root, "entry")},
		loader:          catalog,
		resolvedSources: &entrySourcePublisher{store: st, mutable: make(map[manifest.NamedResource]entryResolution)},
	}
}

func TestSession_PrepareEntryPreservesLocatedSyncPair(t *testing.T) {
	t.Parallel()
	d := projectedSourceFixture(t)
	input := d.cfg.Input
	instance := &manifest.RawObject{
		APIVersion: manifest.FluxOperatorDomain + "/v1", Kind: fluxopv1.FluxInstanceKind,
		Name: "instance", Namespace: "apps",
		Spec: map[string]any{"sync": map[string]any{
			"kind": manifest.KindOCIRepository, "name": "sync",
			"url": "oci://fixture.invalid/checkout", "ref": "latest", "path": "./entry",
		}},
	}
	application, ok := manifest.ApplicationFor(instance)
	assert.Equal(t, ok, true)
	id := application.Source
	located := selection.OccurrenceFacts{
		Declaration: selection.OccurrenceID{Source: input.LocalPath, File: "entry/instance.yaml"},
		Identity:    instance.Named(), Source: id, Path: application.Path, HasPath: true,
	}
	planner := entryPlanner{session: d, inputs: map[string]*store.SourceArtifact{input.LocalPath: input}}
	generated, err := planner.scopeGeneration(&located, instance)
	assert.NoError(t, err)
	scope := rootScope{occurrences: generated}
	cluster := clusterRoot{Path: "entry"}
	visit := rootApplication{visit: &rootVisit{scope: &scope}}
	reference := manifest.Reference{NamedResource: id}
	_, err = planner.source(t.Context(), &cluster, &visit, &reference)
	assert.Equal(t, errors.Is(err, errPendingSources), true)
	first := d.resolvedSources.snapshot()[id]
	assert.FatalIf(t, first.synthetic || first.sync == nil, "first resolution did not locate the sync pair")
	assert.Equal(t, first.sync.occurrence, located.Declaration)
	assert.Equal(t, first.sync.source, first.object)

	producer := selection.OccurrenceFacts{
		Declaration: selection.OccurrenceID{Source: input.LocalPath, File: "entry/other.yaml"},
		Identity:    testutil.HelmReleaseID("apps", "other"),
		Targets:     []manifest.ProducerTarget{{NamedResource: id}},
	}
	generated = append(generated, producer)
	cluster.Occurrences = generated
	cluster.sources = map[manifest.NamedResource]entryResolution{id: first}
	entry := Entry{Input: input, Path: d.cfg.Path, roots: []int{0}}
	assert.NoError(t, d.prepareEntry(t.Context(), &entry, []clusterRoot{cluster}))
	second := entry.prepared.sources[id]
	assert.ErrorIf(t, second.sync != first.sync, "second resolution lost the located sync pair")
	assert.Equal(t, second.synthetic, false)
	assert.Equal(t, second.object, first.object)
	assert.Equal(t, second.provider, store.ProviderAlias)
	assert.FatalIf(t, !second.artifact.WorkingTree(), "second resolution lost its checkout binding")
	assert.Equal(t, second.artifact.OriginPath(second.artifact.LocalPath), input.LocalPath)
	payload, err := fs.ReadFile(second.artifact.FS, "entry/payload.yaml")
	assert.NoError(t, err)
	assert.Equal(t, string(payload), "checkout payload")
}

func TestSession_PrepareEntryPreservesSyntheticCheckout(t *testing.T) {
	t.Parallel()
	d := projectedSourceFixture(t)
	input := d.cfg.Input
	id := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "sync",
	}
	producer := manifest.NewEntryKustomization(id, "./entry", manifest.NamedResource{})
	producer.Name, producer.Namespace = "producer", "apps"
	reference := sourceReference(producer, id)
	assert.Equal(t, reference.ReadsSourceTree(), true)
	_, err := d.resolveEntrySource(
		t.Context(),
		d.admission(),
		id,
		&entrySourceGroup{scoped: true, reference: reference},
	)
	assert.Equal(t, errors.Is(err, errPendingSources), true)
	first := d.resolvedSources.snapshot()[id]
	assert.Equal(t, first.synthetic, true)
	assert.FatalIf(t, !first.artifact.WorkingTree(), "producer could not bind its checkout")
	occurrence := selection.OccurrenceFacts{
		Declaration: selection.OccurrenceID{Source: input.LocalPath, File: "entry/producer.yaml"},
		Identity:    producer.Named(), Object: producer,
		Targets: []manifest.ProducerTarget{{NamedResource: id}},
	}
	cluster := clusterRoot{
		Path: "entry", Occurrences: []selection.OccurrenceFacts{occurrence},
		sources: map[manifest.NamedResource]entryResolution{id: first},
	}
	entry := Entry{Input: input, Path: d.cfg.Path, roots: []int{0}}
	assert.NoError(t, d.prepareEntry(t.Context(), &entry, []clusterRoot{cluster}))
	second := entry.prepared.sources[id]
	assert.Equal(t, second.synthetic, true)
	assert.Equal(t, second.artifact, first.artifact)
}
