package loader

import (
	"cmp"
	"iter"
	"maps"
	"path"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/home-operations/flate/internal/testutil"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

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
	assert.NoError(t, l.freezeConstruction(t.Context()))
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
		"indexed.yaml": manifesttest.ManifestFile(manifesttest.Kustomization("apps", "indexed", "./payload")),
		"producer.yaml": manifesttest.ManifestFile(
			testutil.HelmRelease(
				"producer",
				"apps",
				"demo",
				manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "charts"},
			),
		),
		"demo/Chart.yaml": {Data: []byte(manifesttest.ChartMetadata("demo", "0.1.0"))},
		"demo/templates/generated.yaml": manifesttest.ManifestFile(
			manifesttest.Kustomization("apps", "generated", "./generated"),
		),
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
			"consumer.yaml": manifesttest.ManifestFile(
				&kustomizev1.Kustomization{
					Name:      "consumer",
					Namespace: "apps",
					Spec: kustomizev1.KustomizationSpec{
						Path: "./payload",
						PostBuild: &kustomizev1.PostBuild{
							SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "ConfigMap", Name: "missing"}},
						},
					},
				},
			),
			"producer.yaml": manifesttest.ManifestFile(
				&helmv2.HelmRelease{
					Name:      "producer",
					Namespace: "apps",
					Spec: helmv2.HelmReleaseSpec{
						Interval: metav1.Duration{Duration: time.Minute},
						Chart: &helmv2.HelmChartTemplate{
							Spec: helmv2.HelmChartTemplateSpec{
								Chart: "demo",
								SourceRef: &helmv2.CrossNamespaceObjectReference{
									Kind: sourcev1.GitRepositoryKind,
									Name: "charts",
								},
							},
						},
					},
				},
			),
		}},
	)
	input := st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
	files := input.FS.(fstest.MapFS)
	files["demo/Chart.yaml"] = &fstest.MapFile{
		Data: []byte(manifesttest.ChartMetadata("demo", "0.1.0")),
	}
	files["demo/templates/cm.yaml"] = manifesttest.ManifestFile(manifesttest.ConfigMap("apps", "missing", nil))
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
			"flux/kustomization.yaml": {Data: []byte(manifesttest.Resources("owner.yaml"))},
		}},
		// Nor MAY an owner applied by an installer that the package lists, declared outside the entry.
		{name: "authored entry descendant", compact: true, owner: "install/owner.yaml", entry: fstest.MapFS{
			"flux/kustomization.yaml": {Data: []byte(manifesttest.Resources("installer.yaml"))},
			"flux/installer.yaml":     manifesttest.ManifestFile(manifesttest.Kustomization("apps", "installer", "./install")),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			ownerFile := cmp.Or(tc.owner, "flux/owner.yaml")
			files := fstest.MapFS{
				ownerFile: manifesttest.ManifestFile(
					manifesttest.Kustomization("apps", "factory", "./application"),
				),
				"application/kustomization.yaml": {Data: []byte(manifesttest.Resources("flux.yaml"))},
				"application/flux.yaml": manifesttest.ManifestFile(
					&fluxopv1.FluxInstance{
						Name:      "flux",
						Namespace: "apps",
						Spec: fluxopv1.FluxInstanceSpec{
							Sync: &fluxopv1.Sync{
								Name: "self",
								Kind: sourcev1.GitRepositoryKind,
								URL:  "https://fixture.invalid/repo",
								Ref:  "refs/heads/main",
								Path: "./flux",
							},
						},
					},
				),
			}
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
				Kind:      fluxopv1.FluxInstanceKind,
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
						"application/kustomization.yaml": {
							Data: []byte(
								manifesttest.YAML(
									types.Kustomization{Namespace: "apps", Resources: []string{"set.yaml"}},
								),
							),
						},
						"application/set.yaml": {
							Data: []byte(
								manifesttest.YAML(
									&fluxopv1.ResourceSet{
										Name:      "factory",
										Namespace: namespace,
										Spec: fluxopv1.ResourceSetSpec{
											Inputs: []fluxopv1.ResourceSetInput{{}},
											ResourcesTemplate: manifesttest.Manifests(
												&fluxopv1.FluxInstance{
													Name: "flux",
													Spec: fluxopv1.FluxInstanceSpec{
														Sync: &fluxopv1.Sync{
															Name: "self",
															Kind: sourcev1.GitRepositoryKind,
															URL:  "https://fixture.invalid/repo",
															Ref:  "refs/heads/main",
															Path: "./flux",
														},
													},
												},
											),
										},
									},
								),
							),
						},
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
