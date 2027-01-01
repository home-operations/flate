package loader

import (
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/kustomize/api/types"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_InputGate(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"consumer.yaml": manifesttest.ManifestFile(
				&fluxopv1.ResourceSet{
					Name:      "consumer",
					Namespace: "apps",
					Spec: fluxopv1.ResourceSetSpec{
						DependsOn: []fluxopv1.Dependency{
							{APIVersion: "kustomize.toolkit.fluxcd.io/v1", Kind: "Kustomization", Name: "gate"},
						},
					},
				},
			),
			"gate.yaml": manifesttest.ManifestFile(manifesttest.Kustomization("apps", "gate", "./gate")),
		}},
	)
	l := New(st)
	l.SourceRoot = root

	configureSelection(t, l, selection.Request{
		Roots: []manifest.NamedResource{(&manifest.ResourceSet{Name: "consumer", Namespace: "apps"}).Named()},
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
	gate := (&manifest.Kustomization{Name: "gate", Namespace: "apps"}).Named()
	assert.Equal(t, slices.Contains(proposal.Needed, gate), true)
	assert.Equal(t, slices.Contains(proposal.Selected, gate), false)
}

func TestAdmission_ChangedInputRequiresReaderHistory(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"input.yaml": manifesttest.ManifestFile(
				manifesttest.ConfigMap("apps", "values", map[string]string{"replicas": "2"}),
			),
			"producer.yaml": manifesttest.ManifestFile(
				&fluxopv1.ResourceSet{
					Name:      "templates",
					Namespace: "apps",
					Spec: fluxopv1.ResourceSetSpec{
						ResourcesTemplate: manifesttest.Manifests(
							&helmv2.HelmRelease{
								Name: "child",
								Spec: helmv2.HelmReleaseSpec{
									Interval:   metav1.Duration{Duration: time.Minute},
									ValuesFrom: []helmv2.ValuesReference{{Kind: "ConfigMap", Name: "values"}},
								},
							},
						),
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
	producer := (&manifest.ResourceSet{Name: "templates", Namespace: "apps"}).Named()
	assert.Equal(t, slices.Contains(proposal.Needed, producer), false)
	assert.Equal(t, slices.Contains(proposal.Selected, producer), false)
	assert.Equal(t, slices.Contains(proposal.Dirty, producer), false)
	historyOwners := map[manifest.NamedResource][]manifest.SourceEvidence{
		producer: {
			{
				Source: st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact).HistoryIdentity(),
				Path:   "input.yaml",
			},
		},
	}
	proposal, err = prepareSelection(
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

func TestAdmission_SourceBindingsCaptureOncePerEvaluation(t *testing.T) {
	t.Parallel()
	_, stores, roots, source := optionalSupplierPair(t, "apps")
	sources := []manifest.NamedResource{source.Named()}
	for i := 1; i < 3; i++ {
		supplier := *source
		supplier.Name = fmt.Sprintf("supplier-%d", i)
		sources = append(sources, supplier.Named())
		for _, st := range stores {
			st.AddObject(&supplier)
			st.SetArtifact(
				supplier.Named(),
				st.GetArtifact(source.Named(), store.ArtifactContent).(*store.SourceArtifact),
			)
		}
	}
	changes, err := change.Qualify(
		t.Context(),
		nil,
		change.SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	var observations [2]manifest.DiscoveryIndex
	for _, source := range sources {
		visible := manifest.InputVisibility{
			Source:   source,
			Root:     "inputs",
			Complete: true,
			Inputs: map[manifest.NamedResource][]string{
				{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "optional"}: {"inputs/optional.yaml"},
			},
		}
		empty := visible
		empty.Inputs = nil
		observations[0].Visibility = append(observations[0].Visibility, visible)
		observations[1].Visibility = append(observations[1].Visibility, empty)
	}
	changes, err = changes.WithReaders(
		t.Context(), [2]*manifest.DiscoveryIndex{
			&observations[0],
			&observations[1],
		},
		[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{},
	)
	assert.NoError(t, err)
	consumer := &manifest.Kustomization{
		Name:      "consumer",
		Namespace: "apps",
		Path:      "apps",
		PostBuild: &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{
			{Kind: manifest.KindConfigMap, Name: "unrelated", Optional: true},
			{Kind: manifest.KindConfigMap, Name: "optional", Optional: true},
		}},
	}
	l := New(stores[1])
	l.SourceRoot = roots[1]
	l.Options.Changes = changes
	configureSelection(t, l, selection.Request{Changed: true})

	for _, replaced := range []bool{false, true} {
		if replaced {
			for _, id := range sources {
				input := *stores[1].GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
				input.Key, input.Content = "replacement", "replacement"
				stores[1].SetArtifact(id, &input)
			}
		}
		var captured store.ReadSet
		captured.Init(stores[1], consumer.Named(), nil)
		session, err := selection.New(l.Store, l, selection.Request{Changed: true})
		assert.NoError(t, err)
		proposal, err := session.Prepare(t.Context(), selection.PrepareRequest{
			Missing:    l.Options.Missing,
			Generation: []store.Child{{Obj: consumer}}, Reads: &captured, Invocation: true,
		})
		assert.NoError(t, err)
		t.Cleanup(proposal.Retire)
		assert.Equal(t, slices.Contains(proposal.Selected, consumer.Named()), !replaced)
		for _, id := range sources {
			l.SourceFacts(id, &captured)
		}
		capturedSources := sourceCaptures(&captured)
		if len(capturedSources) < len(sources) {
			t.Fatalf("captured %d source identities for %d suppliers", len(capturedSources), len(sources))
		}
		for id, count := range capturedSources {
			assert.Equal(t, count, 1)
			assert.Equal(t, slices.Contains(slices.Collect(captured.Inputs()), id), true)
		}
		assert.Equal(t, captured.Valid(), true)
		input := *stores[1].GetArtifact(source.Named(), store.ArtifactContent).(*store.SourceArtifact)
		input.Key, input.Content = "invalidated", "invalidated"
		stores[1].SetArtifact(source.Named(), &input)
		assert.Equal(t, captured.Valid(), false)
		captured.Close()
	}
}

func TestAdmission_FrozenBindingsCaptureEachConsumer(t *testing.T) {
	t.Parallel()
	changes, stores, roots, source := optionalSupplierPair(t, "apps")
	changes, err := change.Qualify(
		t.Context(),
		changes,
		change.SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	support := &manifest.ConfigMap{Name: "support", Namespace: "infra"}
	stores[1].AddObject(support)
	var acquisition store.ReadSet
	acquisition.Init(stores[1], source.Named(), nil)
	defer acquisition.Retire()
	acquisition.GetObject(support.Named())
	original := stores[1].GetArtifact(source.Named(), store.ArtifactContent).(*store.SourceArtifact)
	stores[1].SetArtifact(source.Named(), original.WithReads(&acquisition))
	l := New(stores[1])
	l.SourceRoot = roots[1]
	l.Options.Changes = changes
	configureSelection(t, l, selection.Request{Changed: true})

	l.sideKnown, l.side = true, manifest.TreeHead
	l.ensureScopes()
	assert.NoError(t, l.freezeConstruction(t.Context()))
	input := stores[1].GetArtifact(source.Named(), store.ArtifactContent).(*store.SourceArtifact)
	var captured [2]store.ReadSet
	closers := make([]func(), 0, len(captured))
	defer func() {
		for _, closeResource := range slices.Backward(closers) {
			closeResource()
		}
	}()
	for i := range captured {
		consumer := &manifest.Kustomization{
			Name:      fmt.Sprintf("consumer-%d", i),
			Namespace: "apps",
			Path:      "apps",
			PostBuild: &kustomizev1.PostBuild{
				SubstituteFrom: []kustomizev1.SubstituteReference{
					{Kind: manifest.KindConfigMap, Name: "optional", Optional: true},
				},
			},
		}
		captured[i].Init(stores[1], consumer.Named(), nil)
		closers = append(closers, captured[i].Close)
		session, err := selection.New(l.Store, l, selection.Request{Changed: true})
		assert.NoError(t, err)
		proposal, err := session.Prepare(t.Context(), selection.PrepareRequest{
			Missing:    l.Options.Missing,
			Generation: []store.Child{{Obj: consumer}}, Reads: &captured[i], Invocation: true,
		})
		assert.NoError(t, err)
		t.Cleanup(proposal.Retire)
		assert.Equal(t, slices.Contains(proposal.Selected, consumer.Named()), true)
		l.SourceFacts(source.Named(), &captured[i])
		assert.Equal(t, sourceCaptures(&captured[i])[source.Named()], 1)
		assert.Equal(t, slices.Contains(slices.Collect(captured[i].Inputs()), source.Named()), true)
		assert.Equal(t, captured[i].Valid(), true)
	}
	published := l.sourceBinding(source.Named())
	assert.Equal(t, published.paired, true)
	initial := *published
	initial.files = slices.Clone(initial.files)
	stores[1].AddObject(&manifest.ConfigMap{
		Name: support.Name, Namespace: support.Namespace, Data: map[string]any{"value": "changed"},
	})
	assert.Equal(t, input.Reads.Valid(), false)
	assert.Equal(t, stores[1].GetArtifact(source.Named(), store.ArtifactContent), store.Artifact(input))
	invalidated := l.SourceFacts(source.Named(), nil)
	assert.Equal(t, invalidated.Input, input)
	assert.Equal(t, invalidated.Initial, input)
	assert.Equal(t, invalidated.Paired, false)
	assert.Equal(t, invalidated.Derived, true)
	assert.Equal(t, l.sourceBinding(source.Named()) == published, false)
	var refreshed [2]store.ReadSet
	var workers sync.WaitGroup
	start := make(chan struct{})
	for i := range refreshed {
		id := manifest.NamedResource{Kind: manifest.KindKustomization, Name: fmt.Sprintf("refresh-%d", i)}
		refreshed[i].Init(stores[1], id, nil)
		t.Cleanup(refreshed[i].Retire)
		workers.Go(func() {
			<-start
			facts := l.SourceFacts(source.Named(), &refreshed[i])
			assert.Equal(t, facts.Paired, false)
			assert.Equal(t, facts.Input, (*store.SourceArtifact)(nil))
			assert.Equal(t, facts.Initial, input)
			assert.Equal(t, sourceCaptures(&refreshed[i])[source.Named()], 1)
			assert.Equal(t, slices.Contains(slices.Collect(refreshed[i].Inputs()), source.Named()), true)
		})
	}
	close(start)
	workers.Wait()
	assert.Equal(t, published.input, initial.input)
	assert.Equal(t, published.initial, initial.initial)
	assert.Equal(t, published.initialKnown, initial.initialKnown)
	assert.Equal(t, published.declaration, initial.declaration)
	assert.Equal(t, published.delta, initial.delta)
	assert.Equal(t, published.snapshots, initial.snapshots)
	assert.Equal(t, published.declarations, initial.declarations)
	assert.Equal(t, published.paired, initial.paired)
	assert.Equal(t, published.filesKnown, initial.filesKnown)
	assert.Diff(t, published.files, initial.files)
	replacement := *input
	replacement.Key, replacement.Content, replacement.Reads = "replacement", "replacement", nil
	stores[1].SetArtifact(source.Named(), &replacement)
	for i := range captured {
		assert.Equal(t, captured[i].Valid(), false)
	}
	evidence := l.SourceFacts(source.Named(), nil)
	assert.Equal(t, evidence.Input, &replacement)
	assert.Equal(t, evidence.Paired, false)
}

func TestAdmission_SourceBindingsTrackComparison(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	source := (&manifest.GitRepository{Name: "local", Namespace: "apps"}).Named()
	st.SetArtifact(source, &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}})
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})

	l.Options.Changes = detectChanges(t, []string{"before.yaml"}, []string{"before.yaml"})
	before := l.SourceFacts(source, nil).Delta
	assert.Equal(t, before.Contains("before.yaml"), true)
	_, err := prepareSelection(
		t.Context(),
		t,
		l,
		selection.PrepareRequest{Changes: l.Options.Changes, Invocation: true},
	)
	assert.NoError(t, err)
	l.Options.Changes = detectChanges(t, []string{"after.yaml"}, []string{"after.yaml"})
	after := l.SourceFacts(source, nil).Delta
	assert.Equal(t, after.Contains("before.yaml"), false)
	assert.Equal(t, after.Contains("after.yaml"), true)
}

func TestAdmission_UnreferencedInputCollision(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"component_collision", "unreferenced_file"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testAdmissionUnreferencedInputCollisionCase(
				t,
				&name,
			)
		},
		)
	}
}

func testAdmissionUnreferencedInputCollisionCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	var stores [2]*store.Store
	var loaders [2]*Loader
	for side := range stores {
		root := t.TempDir()
		files := fstest.MapFS{
			"flux/parent.yaml": manifesttest.ManifestFile(
				manifesttest.Kustomization("flux-system", "parent", "./decls"),
			),
			"decls/kustomization.yaml": {Data: []byte(manifesttest.Resources("child.yaml"))},
			"decls/child.yaml": manifesttest.ManifestFile(
				manifesttest.Kustomization("flux-system", "child", "./app"),
			),
			"app/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
			"app/cm.yaml": manifesttest.ManifestFile(
				manifesttest.ConfigMap("apps", "output", map[string]string{"value": "original"}),
			),
		}
		if side == 1 {
			if (*testCaseInput) == "component_collision" {
				files["unused/kustomization.yaml"] = &fstest.MapFile{
					Data: []byte(
						manifesttest.YAML(
							types.Kustomization{
								APIVersion: types.ComponentVersion,
								Kind:       types.ComponentKind,
								Resources:  []string{"cm.yaml"},
							},
						),
					),
				}
				files["unused/cm.yaml"] = files["app/cm.yaml"]
			} else {
				files["app/unreferenced.yaml"] = manifesttest.ManifestFile(
					manifesttest.ConfigMap("apps", "unreferenced", nil),
				)
			}
		}
		st := store.New()
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, LocalRoot: root, FS: files},
		)
		l := New(st)
		l.SourceRoot = root
		configureSelection(t, l, selection.Request{Changed: true})

		for _, dir := range []string{"flux", "decls", "app"} {
			_, err := l.Load(t.Context(), filepath.Join(root, dir), manifest.NamedResource{}, nil)
			assert.NoError(t, err)
		}
		assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
		stores[side], loaders[side] = st, l
	}
	changes, err := change.Qualify(
		t.Context(),
		nil,
		change.SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	for side, l := range loaders {
		l.Options.Changes = changes
		proposal, err := prepareSelection(
			t.Context(),
			t,
			l,
			selection.PrepareRequest{Changes: l.Options.Changes, Invocation: true},
		)
		assert.NoError(t, err)
		if len(proposal.Needed) != 0 {
			t.Errorf("side %d admitted unrelated objects: %v", side, proposal.Needed)
		}
	}
}

func sourceCaptures(reads *store.ReadSet) map[manifest.NamedResource]int {
	counts := map[manifest.NamedResource]int{}
	for id := range reads.Inputs() {
		if id.KindInfo().SourceArtifact {
			counts[id]++
		}
	}
	return counts
}
