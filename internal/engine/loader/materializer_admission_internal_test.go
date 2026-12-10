package loader

import (
	"cmp"
	"fmt"
	"iter"
	"maps"
	"path"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_ProjectedReaderNamespace(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}},
	)
	input := &manifest.ConfigMap{Name: "settings", Namespace: "apps"}
	consumer := &manifest.Kustomization{
		Name:      "consumer",
		Namespace: "apps",
		PostBuild: &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: input.Name}},
		},
	}
	st.AddObject(consumer)
	owner := (&manifest.Kustomization{Name: "owner", Namespace: "apps"}).Named()
	l := New(st)
	l.SourceRoot = root
	l.Options.Changes = detectChanges(t, []string{"consumer.yaml"}, []string{"consumer.yaml"})
	configureSelection(t, l, selection.Request{Changed: true})

	l.Index.Records[consumer.Named()] = manifest.DiscoveryRecord{File: "consumer.yaml"}
	l.Index.Records[input.Named()] = manifest.DiscoveryRecord{
		Productions: []manifest.Production{
			{Owner: owner, Source: manifest.BootstrapSourceID, Path: filepath.Join(root, "shared.yaml")},
		},
	}
	l.Index.Readers = map[string][]manifest.FileReader{}
	l.candidates = map[manifest.NamedResource]store.Child{}
	for _, namespace := range []string{"apps", "other"} {
		reader := &manifest.Kustomization{Name: namespace, Namespace: "flux-system", TargetNamespace: namespace}
		l.candidates[reader.Named()] = store.Child{Obj: reader}
		l.Index.Records[reader.Named()] = manifest.DiscoveryRecord{
			Parent: (&manifest.ResourceSet{Name: "templates", Namespace: "flux-system"}).Named(),
		}
		l.Index.Readers["shared.yaml"] = append(
			l.Index.Readers["shared.yaml"],
			manifest.FileReader{Reader: reader.Named(), Source: manifest.BootstrapSourceID},
		)
	}
	proposal, err := prepareSelection(
		t.Context(),
		t,
		l,
		selection.PrepareRequest{Changes: l.Options.Changes, Invocation: true},
	)
	assert.NoError(t, err)
	assert.Equal(t, slices.Contains(proposal.Needed, input.Named()), true)
	for _, namespace := range []string{"apps", "other"} {
		reader := (&manifest.Kustomization{Name: namespace, Namespace: "flux-system"}).Named()
		assert.Equal(t, slices.Contains(proposal.Needed, reader), namespace == "apps")
	}
}

type countedProducer struct {
	*manifest.ResourceSet

	classifications atomic.Int64
}

func (p *countedProducer) SourcePath() (manifest.NamedResource, string, bool) {
	p.classifications.Add(1)
	return p.ResourceSet.SourcePath()
}

func TestAdmission_MaterializerClassificationReused(t *testing.T) {
	t.Parallel()
	st := store.New()
	producer := &countedProducer{ResourceSet: &manifest.ResourceSet{Name: "producer", Namespace: "apps"}}
	st.AddObject(producer)
	l := New(st)
	l.Index.Records[producer.Named()] = manifest.DiscoveryRecord{Builder: "generated"}
	l.candidates = map[manifest.NamedResource]store.Child{producer.Named(): {Obj: producer}}
	l.ensureScopes()
	l.freezeConstruction()
	initial := l.ProducerFacts(producer)
	assert.Equal(t, initial.Occurrence.Identity, producer.Named())
	assert.Equal(t, len(l.candidates), 1)
	updated := *producer.ResourceSet
	updated.Suspend = true
	st.AddObject(&updated)
	start := make(chan struct{})
	var workers sync.WaitGroup
	read := func(ordering bool) {
		<-start
		candidate := l.ProducerFacts(producer)
		assert.Equal(t, len(l.candidates), 1)
		assert.Equal(t, candidate.Occurrence.Witness, initial.Occurrence.Witness)
		if ordering {
			current := st.Objects()
			assert.Equal(t, len(current), 1)
			facts := l.ProducerFacts(current[0])
			assert.Equal(t, facts.Occurrence.Catalog.(*manifest.ResourceSet).Suspend, true)
		}
	}
	workers.Go(func() { read(false) })
	workers.Go(func() { read(true) })
	close(start)
	workers.Wait()
	assert.Equal(t, producer.classifications.Load(), int64(1))

	t.Run("unresolved identity", func(t *testing.T) {
		t.Parallel()
		l := New(store.New())
		producer := &manifest.ResourceSet{Name: "${NAME}", Namespace: "${NAMESPACE}"}
		initial := l.ProducerFacts(producer)
		cached := l.ProducerFacts(producer)
		want := producer.Named()
		want.Name, want.Namespace = "", ""
		assert.Equal(t, initial.Derived, true)
		assert.Equal(t, cached.Derived, false)
		assert.Equal(t, initial.Occurrence.Identity, want)
		assert.Equal(t, cached.Occurrence.Identity, want)
		assert.Equal(t, cached.Occurrence.Authored, producer.Named())
	})
}

func TestAdmission_MaterializerInventoryAuthority(t *testing.T) {
	t.Parallel()
	for _, scope := range []string{"named", "namespace"} {
		t.Run(scope, func(t *testing.T) { t.Parallel(); testAdmissionMaterializerInventoryAuthorityCase(t, &scope) })
	}
	t.Run(
		"namespace generated root",
		func(t *testing.T) { t.Parallel(); testAdmissionMaterializerInventoryAuthorityNamespaceGeneratedRoot(t) },
	)
}

func testAdmissionMaterializerInventoryAuthorityCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	for _, mode := range []string{"unknown", "complete", "incomplete", "stale", "history", "positive_history", "unknown_history", "prepared", "prepared_foreign"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			runMaterializerMode(t, testCaseInput, mode)
		})
	}
}

func testAdmissionMaterializerInventoryAuthorityNamespaceGeneratedRoot(t *testing.T) {
	t.Helper()

	root := t.TempDir()
	st := store.New()
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
		"indexed.yaml": {
			Data: []byte(
				"apiVersion: kustomize.toolkit.fluxcd.io/v1\nkind: Kustomization\nmetadata: {name: indexed, namespace: apps}\nspec: {path: ./payload}\n",
			),
		},
		"producer.yaml": {
			Data: []byte(
				"apiVersion: helm.toolkit.fluxcd.io/v2\nkind: HelmRelease\nmetadata: {name: producer, namespace: apps}\nspec:\n  interval: 1m\n  chart: {spec: {chart: demo, sourceRef: {kind: GitRepository, name: charts}}}\n",
			),
		},
		"demo/Chart.yaml": {Data: []byte("apiVersion: v2\nname: demo\nversion: 0.1.0\n")},
		"demo/templates/generated.yaml": {
			Data: []byte(
				"apiVersion: kustomize.toolkit.fluxcd.io/v1\nkind: Kustomization\nmetadata: {name: generated, namespace: apps}\nspec: {path: ./generated}\n",
			),
		},
	}}
	st.SetArtifact(manifest.BootstrapSourceID, input)
	charts := &manifest.GitRepository{Name: "charts", Namespace: "apps"}
	st.AddObject(charts)
	st.SetArtifact(charts.Named(), input)
	l := New(st)
	l.SourceRoot = root

	configureSelection(t, l, selection.Request{
		Roots: []manifest.NamedResource{
			{Group: manifest.FluxKustomizeDomain, Kind: manifest.KindKustomization, Namespace: "apps"},
		},
	})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	proposal, err := prepareSelection(
		t.Context(),
		t,
		l,
		selection.PrepareRequest{Changes: l.Options.Changes, Invocation: true},
	)
	assert.NoError(t, err)
	producer := (&manifest.HelmRelease{Name: "producer", Namespace: "apps"}).Named()
	assert.Equal(t, slices.Contains(proposal.Needed, producer), true)
	assert.Equal(t, slices.Contains(proposal.Selected, producer), false)
}

func runMaterializerMode(t *testing.T, testCaseInput *string, mode string) {
	t.Helper()
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"consumer.yaml": {
				Data: []byte(
					"apiVersion: kustomize.toolkit.fluxcd.io/v1\nkind: Kustomization\nmetadata: {name: consumer, namespace: apps}\nspec:\n  path: ./payload\n  postBuild: {substituteFrom: [{kind: ConfigMap, name: missing}]}\n",
				),
			},
			"producer.yaml": {
				Data: []byte(
					"apiVersion: helm.toolkit.fluxcd.io/v2\nkind: HelmRelease\nmetadata: {name: producer, namespace: apps}\nspec:\n  interval: 1m\n  chart: {spec: {chart: demo, sourceRef: {kind: GitRepository, name: charts}}}\n",
				),
			},
		}},
	)
	input := st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
	files := input.FS.(fstest.MapFS)
	files["demo/Chart.yaml"] = &fstest.MapFile{
		Data: []byte("apiVersion: v2\nname: demo\nversion: 0.1.0\n"),
	}
	files["demo/templates/cm.yaml"] = &fstest.MapFile{
		Data: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: missing, namespace: apps}\n"),
	}
	charts := &manifest.GitRepository{Name: "charts", Namespace: "apps"}
	st.AddObject(charts)
	st.SetArtifact(charts.Named(), input)
	producer := &manifest.HelmRelease{Name: "producer", Namespace: "apps"}
	st.AddObject(producer)
	l := New(st)
	l.SourceRoot = root

	consumer := manifest.NamedResource{
		Group:     manifest.FluxKustomizeDomain,
		Kind:      manifest.KindKustomization,
		Namespace: "apps",
		Name:      "consumer",
	}
	target := consumer
	if (*testCaseInput) == "namespace" {
		target.Name = ""
	}
	configureSelection(t, l, selection.Request{Roots: []manifest.NamedResource{target}})
	loadPath := root
	if mode == "prepared" || mode == "prepared_foreign" {
		input := st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
		input.FS.(fstest.MapFS)["entry/consumer.yaml"] = input.FS.(fstest.MapFS)["consumer.yaml"]
		loadPath = filepath.Join(root, "entry")
	}
	_, err := l.Load(t.Context(), loadPath, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	if mode == "prepared" || mode == "prepared_foreign" {
		registerMaterializerPrepared(t, preparedMaterializerInput{root: root, mode: mode, store: st, loader: l})
	}
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	if mode == "complete" || mode == "stale" {
		_, _, next := st.GetEmission(producer.Named())
		next.Complete = true
		st.RecordEmitted(producer.Named(), &next, nil)
		next.Finish()
		st.UpdateStatus(producer.Named(), store.StatusInfo{Status: store.StatusReady})
	}
	if mode == "incomplete" || mode == "stale" {
		if mode == "stale" {
			fresh := producer.Clone()
			fresh.Values = map[string]any{"changed": true}
			st.AddObject(fresh)
		}
		_, _, next := st.GetEmission(producer.Named())
		st.RecordEmitted(producer.Named(), &next, nil)
		next.Finish()
		if mode == "stale" {
			st.UpdateStatus(
				producer.Named(),
				store.StatusInfo{Status: store.StatusFailed, Message: "failed successor"},
			)
		}
	}
	history := map[manifest.NamedResource]struct {
		Records  iter.Seq2[manifest.NamedResource, manifest.DiscoveryRecord]
		Complete bool
	}{}
	if mode == "history" || mode == "positive_history" || mode == "unknown_history" {
		var records iter.Seq2[manifest.NamedResource, manifest.DiscoveryRecord]
		if mode != "unknown_history" {
			records = func(func(manifest.NamedResource, manifest.DiscoveryRecord) bool) {}
		}
		history[producer.Named()] = struct {
			Records  iter.Seq2[manifest.NamedResource, manifest.DiscoveryRecord]
			Complete bool
		}{Records: records, Complete: mode != "positive_history"}
	}
	proposal, err := prepareSelection(
		t.Context(),
		t,
		l,
		selection.PrepareRequest{Changes: l.Options.Changes, History: history, Invocation: true},
	)
	assert.NoError(t, err)
	assert.Equal(
		t,
		slices.Contains(proposal.Needed, producer.Named()),
		mode != "complete" && mode != "history" && mode != "prepared_foreign",
	)
	assert.Equal(t, slices.Contains(proposal.Selected, producer.Named()), false)
	assert.Equal(t, slices.Contains(proposal.Dirty, producer.Named()), false)
}

type preparedMaterializerInput struct {
	root, mode string
	store      *store.Store
	loader     *Loader
}

func registerMaterializerPrepared(t *testing.T, fixture preparedMaterializerInput) {
	t.Helper()
	input := fixture.store.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
	reader := documentReader{}
	reader.setSources(map[string]*store.SourceArtifact{fixture.root: input})
	docs, parseFileErr := reader.parseFile(
		t.Context(),
		filepath.Join(fixture.root, "consumer.yaml"),
		manifest.ParseDocOptions{},
	)
	assert.NoError(t, parseFileErr)
	producers, parseFileErr := reader.parseFile(
		t.Context(),
		filepath.Join(fixture.root, "producer.yaml"),
		manifest.ParseDocOptions{},
	)
	assert.NoError(t, parseFileErr)
	docs = append(docs, producers...)
	source, builtRoot := manifest.BootstrapSourceID, fixture.root
	if fixture.mode == "prepared_foreign" {
		source = manifest.NamedResource{
			Group: manifest.SourceDomain,
			Kind:  manifest.KindGitRepository,
			Name:  "foreign",
		}
		builtRoot = t.TempDir()
		input := fixture.store.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
		fixture.store.SetArtifact(source, &store.SourceArtifact{LocalPath: builtRoot, FS: input.FS})
	}
	_, _, registrationErr := fixture.loader.RegisterBuilt(t.Context(),
		supportedBuiltInputForTest(fixture.loader, &BuiltInput{
			Root:   builtRoot,
			Source: source,
			Owner: manifest.NamedResource{
				Group: manifest.FluxKustomizeDomain,
				Kind:  manifest.KindKustomization,
				Name:  "entry",
			},
		}),
		docs,
	)
	assert.NoError(t, registrationErr)
}

func TestAdmission_ApplicationProducerEvidence(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		compact bool
		owner   string
		entry   fstest.MapFS
	}{
		{name: "compact=false"},
		{name: "compact=true", compact: true},
		// An owner listed by the authored entry package MUST NOT produce that entry.
		{name: "authored entry", compact: true, entry: fstest.MapFS{
			"flux/kustomization.yaml": {Data: []byte("resources: [owner.yaml]\n")},
		}},
		// Nor MAY an owner applied by an installer that the package lists, declared outside the entry.
		{name: "authored entry descendant", compact: true, owner: "install/owner.yaml", entry: fstest.MapFS{
			"flux/kustomization.yaml": {Data: []byte("resources: [installer.yaml]\n")},
			"flux/installer.yaml": {Data: []byte(`apiVersion: kustomize.toolkit.fluxcd.io/v1
kind: Kustomization
metadata: {name: installer, namespace: apps}
spec: {path: ./install}
`)},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			ownerFile := cmp.Or(tc.owner, "flux/owner.yaml")
			files := fstest.MapFS{ownerFile: {Data: []byte(`apiVersion: kustomize.toolkit.fluxcd.io/v1
kind: Kustomization
metadata: {name: factory, namespace: apps}
spec: {path: ./application}
`)}, "application/kustomization.yaml": {Data: []byte("resources: [flux.yaml]\n")}, "application/flux.yaml": {Data: []byte(`apiVersion: fluxcd.controlplane.io/v1
kind: FluxInstance
metadata: {name: flux, namespace: apps}
spec:
  sync: {name: self, kind: GitRepository, url: https://fixture.invalid/repo, ref: refs/heads/main, path: ./flux}
`)}}
			maps.Copy(files, tc.entry)
			input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files}
			st.SetArtifact(manifest.BootstrapSourceID, input)
			source := &manifest.GitRepository{Name: "self", Namespace: "apps"}
			st.AddObject(source)
			st.SetArtifact(source.Named(), input)
			l := New(st)
			l.SourceRoot = root

			configureSelection(t, l, selection.Request{Changed: tc.compact})
			for _, dir := range slices.Compact([]string{"flux", path.Dir(ownerFile), "application"}) {
				_, err := l.Load(t.Context(), filepath.Join(root, dir), manifest.NamedResource{}, nil)
				assert.NoError(t, err)
			}
			assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
			entry := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "flux", manifest.NamedResource{}).
				Named()
			owner := manifest.NamedResource{
				Group:     manifest.FluxKustomizeDomain,
				Kind:      manifest.KindKustomization,
				Name:      "factory",
				Namespace: "apps",
			}
			application := manifest.NamedResource{
				Group:     manifest.FluxOperatorDomain,
				Kind:      "FluxInstance",
				Name:      "flux",
				Namespace: "apps",
			}
			assert.Equal(
				t,
				slices.ContainsFunc(
					l.Index.Records[entry].Productions,
					func(p manifest.Production) bool { return p.Owner == owner && p.Declaration == application },
				),
				tc.entry == nil,
			)
			assert.Equal(
				t,
				slices.ContainsFunc(
					l.Index.Records[source.Named()].Productions,
					func(p manifest.Production) bool { return p.Declaration == application },
				),
				false,
			)
		})
	}
	for _, namespace := range []string{"apps", ""} {
		t.Run("resourceset/namespace="+namespace, func(t *testing.T) {
			t.Parallel()
			for range 2 {
				root := t.TempDir()
				st := store.New()
				input := &store.SourceArtifact{
					Provider:  store.ProviderInput,
					LocalPath: root,
					FS: fstest.MapFS{
						"application/kustomization.yaml": {Data: []byte("namespace: apps\nresources: [set.yaml]\n")},
						"application/set.yaml": {Data: fmt.Appendf(nil, `apiVersion: fluxcd.controlplane.io/v1
kind: ResourceSet
metadata: {name: factory, namespace: %q}
spec:
  inputs: [{}]
  resourcesTemplate: |
    apiVersion: fluxcd.controlplane.io/v1
    kind: FluxInstance
    metadata: {name: flux}
    spec:
      sync: {name: self, kind: GitRepository, url: https://fixture.invalid/repo, ref: refs/heads/main, path: ./flux}
`, namespace)},
					},
				}
				st.SetArtifact(manifest.BootstrapSourceID, input)
				source := &manifest.GitRepository{Name: "self", Namespace: "apps"}
				st.AddObject(source)
				st.SetArtifact(source.Named(), input)
				l := New(st)
				l.SourceRoot = root

				configureSelection(t, l, selection.Request{Changed: true})
				_, err := l.Load(t.Context(), filepath.Join(root, "application"), manifest.NamedResource{}, nil)
				assert.NoError(t, err)
				assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
				owner := manifest.NamedResource{
					Group:     manifest.FluxOperatorDomain,
					Kind:      manifest.KindResourceSet,
					Name:      "factory",
					Namespace: "apps",
				}
				record, indexed := l.Index.Lookup(owner)
				assert.Equal(t, indexed, true)
				assert.Equal(t, record.Authored.Namespace, namespace)
			}
		})
	}
}
