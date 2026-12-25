package loader

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"k8s.io/apimachinery/pkg/runtime"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestLoad_ReadIntentReuse(t *testing.T) {
	t.Parallel()
	for _, stage := range []selection.CommitStage{selection.Construction, selection.Execution} {
		for _, physicalFirst := range []bool{false, true} {
			name := "application first"
			if physicalFirst {
				name = "physical first"
			}
			t.Run(fmt.Sprintf("%d/%s", stage, name), func(t *testing.T) {
				t.Parallel()
				testLoadReadIntentReuse(t, stage, physicalFirst)
			})
		}
	}
}

func testLoadReadIntentReuse(t *testing.T, stage selection.CommitStage, physicalFirst bool) {
	t.Helper()
	root := t.TempDir()
	supplierOwner := manifesttest.Kustomization("apps", "supplier", "")
	supplierOwner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"PREFIX": "prod-"}}
	files := fstest.MapFS{
		"kustomization.yaml": {Data: []byte(manifesttest.Resources("objects.yaml", "negative.yaml", "empty.yaml"))},
		"objects.yaml": {
			Data: []byte(
				manifesttest.Manifests(
					manifesttest.Kustomization("apps", "entry", "./entry"),
					supplierOwner,
					manifesttest.List(manifesttest.List(manifesttest.ConfigMap("", "data", nil))),
					&fluxopv1.ResourceSet{
						Name:      "producer",
						Namespace: "apps",
						Spec: fluxopv1.ResourceSetSpec{
							ResourcesTemplate: manifesttest.YAML(
								manifesttest.Kustomization("apps", "projected", "./entry"),
							),
						},
					},
				),
			),
		},
		"negative.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "negative", nil)),
		"empty.yaml":    {Data: []byte("# empty\n")},
	}
	reads := map[string]*atomic.Int64{}
	for file := range files {
		reads[file] = &atomic.Int64{}
	}
	var directories atomic.Int64
	input := &store.SourceArtifact{
		Provider:  store.ProviderInput,
		LocalPath: root,
		FS:        parsedReadFS{FS: files, reads: reads, directories: &directories},
	}
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, input)
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})

	owner := testutil.KustomizationID("apps", "owner")
	st.AddObject(&manifest.Kustomization{Name: owner.Name, Namespace: owner.Namespace})
	commit := func(stage selection.CommitStage) {
		before := l.Options.Session.Snapshot()
		var reads store.ReadSet
		reads.Init(st, manifest.NamedResource{}, nil)
		defer reads.Retire()
		reads.RequireData(owner)
		proposal, err := prepareSelection(
			t.Context(),
			t,
			l,
			selection.PrepareRequest{Changes: l.Options.Changes, Reads: &reads},
		)
		assert.NoError(t, err)
		_, committed, err := l.commitSelection(t.Context(), t, proposal, stage)
		assert.NoError(t, err)
		assert.Equal(t, committed, true)
		if stage == selection.Construction {
			assert.Equal(t, len(proposalSelected(l.Options.Session.Snapshot(), l.Index)), 0)
			assert.Equal(t, l.Options.Session.Snapshot().Output(owner), false)
			assert.Equal(t, l.Options.Session.Snapshot().Changed(owner), false)
			assert.Equal(t, before.OrdinaryDemand(owner), false)
			assert.Equal(t, l.Options.Session.Snapshot().Reconcile(owner), true)
			assert.Equal(t, l.Options.Session.Snapshot().OrdinaryDemand(owner), true)
		} else {
			assert.Equal(t, l.Options.Session.Snapshot().Reconcile(owner), true)
		}
	}
	load := func() { _, err := l.Load(t.Context(), root, owner, nil); assert.NoError(t, err) }
	if physicalFirst {
		commit(stage)
		load()
	}
	if !physicalFirst {
		load()
	}
	count := reads["objects.yaml"].Load()
	listings := directories.Load()
	possible := slices.ContainsFunc(l.documents.cache[filepath.Join(root, "objects.yaml")].objects,
		func(child parsedObject) bool { return parsedApplication(&child) })
	assert.Equal(t, possible, true)
	load()
	assert.Equal(t, reads["objects.yaml"].Load(), count)
	assert.Equal(t, directories.Load(), listings)
	var narrow *fileObservation
	if !physicalFirst {
		cached := l.documents.cache[filepath.Join(root, "objects.yaml")]
		assert.Equal(t, cached.coverage, manifest.ApplicationDocuments)
		assert.Equal(t, len(cached.objects), 1)
		assert.Equal(t, cached.declarations.Complete, false)
		narrow = cached.declarations
		assert.Equal(t, len(cached.objects[0].fact.facts.targets), 0)
		assert.Equal(t, len(l.inputVisibility()), 0)
		assert.Equal(t, l.documents.cache[filepath.Join(root, "negative.yaml")].objects != nil, true)
		assert.Equal(t, l.documents.cache[filepath.Join(root, "empty.yaml")].objects != nil, true)
		commit(stage)
		load()
		assert.Equal(t, reads["objects.yaml"].Load(), count+1)
	}
	assert.Equal(t, directories.Load(), listings)
	cached := l.documents.cache[filepath.Join(root, "objects.yaml")]
	assert.Equal(t, cached.coverage, manifest.IncidentalDocuments)
	assert.Equal(t, cached.declarations.Complete, true)
	if narrow != nil {
		assert.Equal(t, narrow.Complete, false)
		assert.Equal(t, len(narrow.Objects), 0)
		assert.Equal(t, narrow == cached.declarations, false)
	}
	assert.Equal(t, len(cached.objects), 4)
	supplier := l.CatalogObject(testutil.KustomizationID("apps", "supplier")).(*manifest.Kustomization)
	assert.Equal(t, supplier.PostBuild.Substitute["PREFIX"], "prod-")
	count = reads["objects.yaml"].Load()
	load()
	assert.Equal(t, reads["objects.yaml"].Load(), count)
	assert.Equal(t, directories.Load(), listings)
	commit(selection.Execution)
	load()
	assert.Equal(t, reads["objects.yaml"].Load(), count)
	assert.Equal(t, directories.Load(), listings)
}

func TestDecodeFileObjects_ApplicationPrecondition(t *testing.T) {
	t.Parallel()
	for _, api := range []string{
		kustomizev1.GroupVersion.String(),
		kustomizev1.GroupVersion.Group + "/v1beta1",
		kustomizev1.GroupVersion.Group + "/v1beta2",
		kustomizev1.GroupVersion.Group + `/v\x31`,
		fluxopv1.GroupVersion.String(),
		fluxopv1.GroupVersion.Group + `/v\x31`,
	} {
		t.Run(api, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			var object runtime.Object = &kustomizev1.Kustomization{Name: "app", Namespace: "apps", Spec: kustomizev1.KustomizationSpec{Path: "./entry"}}
			if strings.HasPrefix(api, fluxopv1.GroupVersion.Group) {
				object = &fluxopv1.FluxInstance{
					Name:      "app",
					Namespace: "apps",
					Spec: fluxopv1.FluxInstanceSpec{
						Sync: &fluxopv1.Sync{
							Kind: sourcev1.GitRepositoryKind,
							URL:  "https://fixture.invalid/repo",
							Ref:  "refs/heads/main",
							Path: "./entry",
						},
					},
				}
			}
			// Authored escapes must reach the YAML decoder unchanged.
			doc := manifesttest.Document(object)
			doc["apiVersion"] = api
			document := manifesttest.YAML(doc)
			if strings.Contains(api, "\\") {
				document = strings.Replace(document, api, "\""+api+"\"", 1)
			}
			st := store.New()
			st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{
				Provider:  store.ProviderInput,
				LocalPath: root, FS: fstest.MapFS{"application.yaml": {Data: []byte(document)}},
			})
			l := New(st)
			l.SourceRoot = root
			l.mountSources()
			reader := l.documents
			reader.intent = manifest.ApplicationDocuments
			var objects []parsedObject
			err := reader.decodeFileObjects(t.Context(),
				filepath.Join(root, "application.yaml"),
				manifest.ParseDocOptions{},
				func(object parsedObject) {
					objects = append(objects, object)
				},
			)
			assert.NoError(t, err)
			assert.FatalIf(t, len(objects) != 1, "application objects = %d, want 1", len(objects))
			assert.NoError(t, objects[0].outcome.Err)
			application, present := manifest.ApplicationFor(objects[0].Obj)
			assert.Equal(t, present, true)
			assert.Equal(t, application.Path, "./entry")
		})
	}
}

type applicationReads struct{ reads int }

func (p *applicationReads) MarshalJSON() ([]byte, error) {
	p.reads++
	return []byte(`{
 "kind": "GitRepository",
 "url": "https://example.invalid/repo",
 "ref": "refs/heads/main",
 "path": "./apps"
}`), nil
}

func TestCensusFile_ApplicationCoverage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		coverage manifest.DocumentRole
		reads    int
	}{
		{"application", manifest.ApplicationDocuments, 0},
		{"incidental", manifest.IncidentalDocuments, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			probe := &applicationReads{}
			application := &manifest.RawObject{
				Kind: fluxopv1.FluxInstanceKind, APIVersion: manifest.FluxOperatorDomain + "/v1",
				Name: "cluster", Namespace: "apps", Spec: map[string]any{"sync": probe},
			}
			objects := []parsedObject{{Obj: application}}
			if tc.coverage != manifest.ApplicationDocuments {
				objects = append(objects, parsedObject{Obj: &manifest.ConfigMap{Name: "vars", Namespace: "apps"}})
			}
			reader := documentReader{
				compact: true, intent: manifest.ApplicationDocuments,
				cache: map[string]document{"objects.yaml": {objects: objects, coverage: tc.coverage}},
			}
			got, err := reader.censusFile(t.Context(), "objects.yaml", manifest.ParseDocOptions{})
			assert.NoError(t, err)
			assert.Equal(t, len(got), 1)
			assert.Equal(t, got[0].Obj == application, true)
			assert.Equal(t, probe.reads, tc.reads)
		})
	}
}

func TestSubstitutionResolution_FileCoverage(t *testing.T) {
	t.Parallel()
	l := New(store.New())
	l.SourceRoot = t.TempDir()
	l.ensureScopes()
	l.documents.compact = true
	l.documents.intent = manifest.ApplicationDocuments
	probe := &applicationReads{}
	application := &manifest.RawObject{
		Kind: fluxopv1.FluxInstanceKind, APIVersion: manifest.FluxOperatorDomain + "/v1",
		Name: "cluster", Namespace: "apps", Spec: map[string]any{"sync": probe},
	}
	fact := new(occurrenceFacts).compactOccurrence(application, manifest.TemplateProjection{})
	file := filepath.Join(l.SourceRoot, "application.yaml")
	l.documents.cache[file] = document{
		coverage: manifest.IncidentalDocuments, objects: []parsedObject{{fact: &fact}},
	}
	probe.reads = 0
	resolution := substitutionResolution{loader: l, full: true}
	visit := graphVisit{file: file}
	assert.NoError(t, resolution.resolveVisit(t.Context(), &visit))
	assert.NoError(t, resolution.resolveVisit(t.Context(), &visit))
	assert.Equal(t, probe.reads, 1)
	visit.owner = testutil.KustomizationID("apps", "another")
	assert.NoError(t, resolution.resolveVisit(t.Context(), &visit))
	assert.Equal(t, probe.reads, 2)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.Equal(t, resolution.resolveVisit(ctx, &visit), ctx.Err())
}

func TestLoad_PreparedOwnerRetainsInputDeclarations(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"entry/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "apps", Resources: []string{"owner.yaml"}}),
	)
	testutil.WriteManifests(t, root, "entry/owner.yaml", manifesttest.Kustomization("", "owner", "./workload"))
	testutil.WriteFile(t, root, "workload/kustomization.yaml", manifesttest.Resources("source.yaml", "release.yaml"))
	testutil.WriteFile(
		t,
		root,
		"workload/source.yaml",
		manifesttest.YAML(
			&sourcev1.OCIRepository{
				Name:      "chart",
				Namespace: "apps",
				Spec: sourcev1.OCIRepositorySpec{
					URL:       "oci://fixture.invalid/chart",
					Reference: &sourcev1.OCIRepositoryRef{Tag: "1.0.0"},
					Interval:  &metav1.Duration{Duration: time.Minute},
				},
			},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"workload/release.yaml",
		&helmv2.HelmRelease{
			Name:      "peer",
			Namespace: "apps",
			Spec: helmv2.HelmReleaseSpec{
				Interval: metav1.Duration{Duration: time.Minute},
				ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "chart"},
			},
		},
	)
	st := store.New()
	admitForTest(st, root)
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	entry := filepath.Join(root, "entry")
	_, err := l.Load(t.Context(), entry, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	owner := testutil.KustomizationID("apps", "owner")
	_, _, registrationErr := l.RegisterBuilt(t.Context(), supportedBuiltInputForTest(l, &BuiltInput{
		Root: entry, Source: manifest.BootstrapSourceID,
		Owner: manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{}).Named(),
	}), builtObjectsForTest(t, manifesttest.YAML(manifesttest.Kustomization("apps", "owner", "./workload"))))
	assert.NoError(t, registrationErr)
	evidence := rootEvidenceForTest(l, owner, nil)
	assert.Equal(t, selection.Root(evidence).Independent, false)
	assert.Equal(t, evidence.Scope.Prepared, true)
	assert.Equal(t, l.Options.Session.Snapshot().OrdinaryDemand(owner), false)
	_, err = l.Load(t.Context(), filepath.Join(root, "workload"), owner, nil)
	assert.NoError(t, err)
	for _, id := range []manifest.NamedResource{
		{Group: manifest.SourceDomain, Kind: manifest.KindOCIRepository, Namespace: "apps", Name: "chart"},
		{Group: manifest.HelmReleaseDomain, Kind: manifest.KindHelmRelease, Namespace: "apps", Name: "peer"},
	} {
		assert.Equal(t, l.CatalogObject(id) != nil, true)
		assert.Equal(t, st.GetDeclaration(id) == nil, true)
		assert.Equal(t, l.Options.Session.Snapshot().Reconcile(id), false)
	}
}
