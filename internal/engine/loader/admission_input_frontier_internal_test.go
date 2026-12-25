package loader

import (
	"slices"
	"testing"
	"testing/fstest"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_GeneratedInputRetainsUnchangedConsumers(t *testing.T) {
	t.Parallel()
	for _, file := range []string{"apps/changed.yaml", "apps/kustomization.yaml", "apps/vars.yaml"} {
		t.Run(file, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			producer2 := manifesttest.ExternalSecret("apps", "declaration", "vars")
			assert.NoError(
				t,
				unstructured.SetNestedSlice(
					producer2.Object,
					[]any{map[string]any{"secretKey": "VALUE", "remoteRef": map[string]any{"key": "fixture"}}},
					"spec",
					"data",
				),
			)
			st.SetArtifact(
				manifest.BootstrapSourceID,
				&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
					"parent.yaml": manifesttest.ManifestFile(
						&kustomizev1.Kustomization{
							Name:      "parent",
							Namespace: "apps",
							Spec: kustomizev1.KustomizationSpec{
								Path: "./apps",
								PostBuild: &kustomizev1.PostBuild{
									SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "Secret", Name: "vars"}},
								},
							},
						},
					),
					"apps/kustomization.yaml": {
						Data: []byte(manifesttest.Resources("changed.yaml", "stable.yaml", "vars.yaml")),
					},
					"apps/changed.yaml": manifesttest.ManifestFile(
						manifesttest.Kustomization("apps", "changed", "./payload"),
					),
					"apps/stable.yaml": manifesttest.ManifestFile(
						&kustomizev1.Kustomization{
							Name:      "stable",
							Namespace: "apps",
							Spec: kustomizev1.KustomizationSpec{
								Path: "./payload",
								PostBuild: &kustomizev1.PostBuild{
									SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "Secret", Name: "vars"}},
								},
							},
						},
					),
					"apps/vars.yaml":             manifesttest.ManifestFile(producer2),
					"payload/kustomization.yaml": {Data: []byte(manifesttest.Resources())},
				}},
			)
			l := New(st)
			l.SourceRoot = root
			configureSelection(t, l, selection.Request{Changed: true})
			l.Options.Changes = detectChanges(t, []string{file}, []string{file})
			_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
			readers := slices.Clone(l.inputReaders[manifest.NamedResource{
				Kind: manifest.KindSecret, Namespace: "apps", Name: "vars",
			}])
			slices.SortFunc(readers, manifest.NamedResource.Compare)
			assert.Diff(t, readers, []manifest.NamedResource{
				testutil.KustomizationID("apps", "parent"),
				testutil.KustomizationID("apps", "stable"),
			})
			proposal, err := prepareSelection(
				t.Context(),
				t,
				l,
				selection.PrepareRequest{Changes: l.Options.Changes, Invocation: true},
			)
			assert.NoError(t, err)
			_, committed, err := l.commitSelection(t.Context(), t, proposal, selection.Execution)
			assert.NoError(t, err)
			assert.Equal(t, committed, true)
			parent := manifest.NamedResource{
				Group:     manifest.FluxKustomizeDomain,
				Kind:      manifest.KindKustomization,
				Name:      "parent",
				Namespace: "apps",
			}
			input := manifest.NamedResource{Kind: manifest.KindSecret, Name: "vars", Namespace: "apps"}
			declaration := manifest.NamedResource{
				Group:     "external-secrets.io",
				Kind:      "ExternalSecret",
				Name:      "declaration",
				Namespace: "apps",
			}
			proposal, err = prepareSelection(
				t.Context(),
				t,
				l,
				selection.PrepareRequest{Changes: l.Options.Changes, Generation: []store.Child{
					{
						Obj: &manifest.Secret{
							Name:       input.Name,
							Namespace:  input.Namespace,
							Data:       nil,
							StringData: map[string]any{"VALUE": "current"},
						},
						Productions: []manifest.Production{
							{
								Owner:       parent,
								Declaration: declaration,
								Authored:    declaration,
								Source:      manifest.BootstrapSourceID,
								File:        "apps/vars.yaml",
							},
						},
					},
				}},
			)
			assert.NoError(t, err)
			want := file != "apps/changed.yaml"
			assert.Equal(t, slices.Contains(proposal.Dirty, input), want)
			stable := parent
			stable.Name = "stable"
			assert.Equal(t, slices.Contains(proposal.Selected, stable), want)
			assert.Equal(t, slices.Contains(proposal.Dirty, stable), want)
		})
	}
}

func TestAdmission_ClosedRootFrontier(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"published", "unpublished", "incoming"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			testAdmissionClosedRootFrontierCase(t, &mode)
		},
		)
	}
}

func TestAdmission_KnownInputDoesNotOpenUnrelatedRenderer(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"input.yaml": manifesttest.ManifestFile(
				manifesttest.ConfigMap("apps", "settings", map[string]string{"VALUE": "changed"}),
			),
			"unrelated.yaml": manifesttest.ManifestFile(
				&helmv2.HelmRelease{
					Name:      "unrelated",
					Namespace: "apps",
					Spec: helmv2.HelmReleaseSpec{
						ChartRef: &helmv2.CrossNamespaceSourceReference{
							Kind: sourcev1.OCIRepositoryKind,
							Name: "chart",
						},
						Interval: metav1.Duration{Duration: time.Minute},
					},
				},
			),
		}},
	)
	l := New(st)
	l.SourceRoot = root

	l.Options.Changes = detectChanges(t, []string{"input.yaml"}, []string{"input.yaml"})
	configureSelection(t, l, selection.Request{Changed: true})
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
	input := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "settings", Namespace: "apps"}
	renderer := manifest.NamedResource{
		Group:     manifest.HelmReleaseDomain,
		Kind:      manifest.KindHelmRelease,
		Name:      "unrelated",
		Namespace: "apps",
	}
	assert.Equal(t, slices.Contains(proposal.Selected, input), true)
	assert.Equal(t, slices.Contains(proposal.Needed, renderer), false)
}

func TestAdmission_UnclaimedInputDoesNotOpenUnrelatedRenderer(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"unowned only", "supplied dependency", "repository collision"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			testAdmissionUnclaimedInput(t, scenario)
		})
	}
}

func testAdmissionUnclaimedInput(t *testing.T, scenario string) {
	t.Helper()
	root := t.TempDir()
	st := store.New()
	files := fstest.MapFS{
		"input.yaml": manifesttest.ManifestFile(
			manifesttest.ConfigMap("apps", "settings", map[string]string{"VALUE": "changed"}),
		),
		"unrelated.yaml": manifesttest.ManifestFile(
			&helmv2.HelmRelease{
				Name:      "unrelated",
				Namespace: "apps",
				Spec: helmv2.HelmReleaseSpec{
					ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "chart"},
					Interval: metav1.Duration{Duration: time.Minute},
				},
			},
		),
		"templated.yaml": manifesttest.ManifestFile(
			manifesttest.Kustomization("apps", "templated", "./payload/${APP}"),
		),
		"producer.yaml": manifesttest.ManifestFile(
			&fluxopv1.ResourceSet{
				Name:      "producer",
				Namespace: "apps",
				Spec:      fluxopv1.ResourceSetSpec{ResourcesTemplate: "unexecuted"},
			},
		),
	}
	dependency := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "external"}
	if scenario == "repository collision" {
		dependency.Name = "settings"
	}
	if scenario != "unowned only" {
		files["consumer.yaml"] = &fstest.MapFile{
			Data: []byte(
				manifesttest.YAML(
					&kustomizev1.Kustomization{
						Name:      "consumer",
						Namespace: "apps",
						Spec: kustomizev1.KustomizationSpec{
							Path: "./payload",
							PostBuild: &kustomizev1.PostBuild{
								SubstituteFrom: []kustomizev1.SubstituteReference{
									{Kind: "ConfigMap", Name: dependency.Name},
								},
							},
						},
					},
				),
			),
		}
	}
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
	)
	l := New(st)
	if scenario != "unowned only" {
		l.AdmitDeclarations(
			[]store.Declaration{
				{
					Obj: &manifest.ConfigMap{
						Name:      dependency.Name,
						Namespace: dependency.Namespace,
						Data:      map[string]any{"VALUE": "supplied"},
					},
					Role: store.SuppliedDeclaration,
				},
			},
		)
	}
	l.SourceRoot = root

	changed := []string{"unclaimed/notes.txt"}
	if scenario != "unowned only" {
		changed = append(changed, "consumer.yaml")
	}
	l.Options.Changes = detectChanges(t, changed, changed)
	configureSelection(t, l, selection.Request{Changed: true})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	templated := manifest.NamedResource{
		Group:     manifest.FluxKustomizeDomain,
		Kind:      manifest.KindKustomization,
		Name:      "templated",
		Namespace: "apps",
	}
	producer := manifest.NamedResource{
		Group:     manifest.FluxOperatorDomain,
		Kind:      manifest.KindResourceSet,
		Name:      "producer",
		Namespace: "apps",
	}
	record := l.Index.Records[templated]
	record.Productions = []manifest.Production{{Owner: producer}}
	l.Index.Records[templated] = record
	proposal, err := prepareSelection(
		t.Context(),
		t,
		l,
		selection.PrepareRequest{Changes: l.Options.Changes, Invocation: true},
	)
	assert.NoError(t, err)
	if scenario != "unowned only" {
		assertAdmissionSuppliedDependency(t, l, proposal, dependency)
	}
	assert.Equal(t, slices.Contains(proposal.Needed, templated), false)
	assert.Equal(t, slices.Contains(proposal.Selected, templated), false)
	assert.Equal(t, slices.Contains(proposal.Dirty, templated), false)
	assertAdmissionUnrelatedMembership(t, l, proposal, producer)
}

func assertAdmissionUnrelatedMembership(
	t *testing.T,
	l *Loader,
	proposal *selection.Admission,
	producer manifest.NamedResource,
) {
	t.Helper()
	input := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "settings", Namespace: "apps"}
	renderer := manifest.NamedResource{
		Group:     manifest.HelmReleaseDomain,
		Kind:      manifest.KindHelmRelease,
		Name:      "unrelated",
		Namespace: "apps",
	}
	assert.Equal(t, slices.Contains(proposal.Selected, input), false)
	assert.Equal(t, slices.Contains(proposal.Needed, renderer), false)
	assert.Equal(t, slices.Contains(proposal.Selected, renderer), false)
	assert.Equal(t, slices.Contains(proposal.Dirty, renderer), false)
	assert.Equal(t, slices.Contains(proposal.Needed, producer), false)
	assert.Equal(t, slices.Contains(proposal.Selected, producer), false)
	assert.Equal(t, slices.Contains(proposal.Dirty, producer), false)
	historyOwners := map[manifest.NamedResource][]manifest.SourceEvidence{
		producer: {
			{
				Source: l.Store.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact).HistoryIdentity(),
				Path:   "input.yaml",
			},
		},
	}
	proposal, err := prepareSelection(
		t.Context(),
		t,
		l,
		selection.PrepareRequest{HistoryOwners: historyOwners, Changes: l.Options.Changes, Invocation: true},
	)
	assert.NoError(t, err)
	assert.Equal(t, slices.Contains(proposal.Needed, producer), true)
	assert.Equal(t, slices.Contains(proposal.Selected, producer), false)
	assert.Equal(t, slices.Contains(proposal.Dirty, producer), false)
}

func testAdmissionClosedRootFrontierCase(t *testing.T, testCaseInput *string,
) {
	t.Helper()

	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"provider.yaml": manifesttest.ManifestFile(
				&kustomizev1.Kustomization{
					Name:      "provider",
					Namespace: "apps",
					Spec: kustomizev1.KustomizationSpec{
						Path: "./provider",
						PostBuild: &kustomizev1.PostBuild{
							SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "ConfigMap", Name: "settings"}},
						},
					},
				},
			),
			"consumer.yaml": manifesttest.ManifestFile(
				&kustomizev1.Kustomization{
					Name:      "consumer",
					Namespace: "apps",
					Spec: kustomizev1.KustomizationSpec{
						Path:      "./consumer",
						DependsOn: []kustomizev1.DependencyReference{{Name: "provider"}},
					},
				},
			),
			"settings.yaml": manifesttest.ManifestFile(
				manifesttest.ConfigMap("apps", "settings", map[string]string{"VALUE": "old"}),
			),
			"new-settings.yaml": manifesttest.ManifestFile(
				manifesttest.ConfigMap("apps", "new-settings", map[string]string{"VALUE": "current"}),
			),
			"provider/kustomization.yaml": {Data: []byte(manifesttest.Resources())},
			"consumer/kustomization.yaml": {Data: []byte(manifesttest.Resources())},
		}},
	)
	l := New(st)
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	provider := manifest.NamedResource{
		Group:     manifest.FluxKustomizeDomain,
		Kind:      manifest.KindKustomization,
		Name:      "provider",
		Namespace: "apps",
	}
	consumer := provider
	consumer.Name = "consumer"
	settings := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "settings", Namespace: "apps"}
	providerChild := l.IndexedObject(provider, l.Index.Records[provider])
	consumerChild := l.IndexedObject(consumer, l.Index.Records[consumer])
	assert.FatalIf(
		t,
		providerChild.Obj == nil || consumerChild.Obj == nil,
		"%s",
		"fixture declarations are unavailable",
	)
	configureSelection(t, l, selection.Request{Roots: []manifest.NamedResource{consumer}})

	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	l.roots.set(
		provider,
		&rootEvidence{
			identity: provider,
			scope:    selection.RootScopeFacts{NamespaceEligible: true, Candidate: true},
		},
	)
	if l.candidates == nil {
		l.candidates = map[manifest.NamedResource]store.Child{}
	}
	l.candidates[provider] = providerChild
	for _, object := range []manifest.BaseManifest{
		providerChild.Obj,
		consumerChild.Obj,
		&manifest.ConfigMap{Name: settings.Name, Namespace: settings.Namespace, Data: map[string]any{"VALUE": "old"}},
	} {
		st.AddObject(object)
	}
	fresh := settings
	fresh.Name = "new-settings"
	st.AddObject(
		&manifest.ConfigMap{Name: fresh.Name, Namespace: fresh.Namespace, Data: map[string]any{"VALUE": "current"}},
	)
	_, committed, err := requireSelection(
		t,
		l,
		[]manifest.NamedResource{provider, settings, manifest.BootstrapSourceID},
		false,
	)
	assert.NoError(t, err)
	assert.Equal(t, committed, true)
	incoming := store.Child{Obj: st.GetObject(consumer)}
	switch *testCaseInput {
	case "unpublished":
		st.DeleteObject(provider)
	case "incoming":
		updated := st.GetObject(provider).(*manifest.Kustomization).Clone()
		updated.PostBuild.SubstituteFrom[0].Name = "new-settings"
		incoming.Obj = updated
	}
	var reads store.ReadSet
	reads.Init(st, consumer, nil)
	defer reads.Close()
	proposal, err := prepareSelection(
		t.Context(),
		t,
		l,
		selection.PrepareRequest{Changes: l.Options.Changes, Generation: []store.Child{incoming}, Reads: &reads},
	)
	assert.NoError(t, err)
	assert.Equal(t, slices.Contains(proposal.Needed, provider), true)
	if (*testCaseInput) == "incoming" {
		settings.Name = "new-settings"
		assert.Equal(t, slices.Contains(proposal.Needed, settings), true)
	}
	_, committed, err = l.commitSelection(t.Context(), t, proposal, selection.Execution)
	assert.NoError(t, err)
	assert.Equal(t, committed, true)
	assert.Equal(t, l.Options.Session.Snapshot().ReadinessDemand(provider), *testCaseInput != "incoming")
}

func assertAdmissionSuppliedDependency(
	t *testing.T,
	l *Loader,
	proposal *selection.Admission,
	dependency manifest.NamedResource,
) {
	t.Helper()
	consumer := testutil.KustomizationID("apps", "consumer")
	assert.Equal(t, slices.Contains(proposal.Selected, consumer), true)
	assert.Equal(t, slices.Contains(proposal.Needed, dependency), true)
	assert.Equal(t, slices.Contains(proposal.Selected, dependency), false)
	data := l.Store.ReferenceFacts(dependency, l.Index, manifest.NamedResource{}).Data
	if dependency.Name == "settings" {
		var hydrated bool
		for i := range proposal.Objects {
			child := &proposal.Objects[i]
			if child.Obj.Named() == dependency {
				hydrated = true
				l.Store.AddObject(child.Obj, child.Doc)
			}
		}
		assert.Equal(t, hydrated, true)
		data = l.Store.ReferenceFacts(dependency, l.Index, manifest.NamedResource{}).Data
	}
	valueResult, err := data.Value("VALUE")
	value, found := valueResult.Value, valueResult.Found
	assert.NoError(t, err)
	assert.Equal(t, found, true)
	want := "supplied"
	if dependency.Name == "settings" {
		want = "changed"
	}
	assert.Equal(t, value, want)
}
