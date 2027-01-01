package discovery

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"testing/fstest"

	"sigs.k8s.io/kustomize/api/types"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestBindEntry_LiteralSourceViews(t *testing.T) {
	t.Parallel()
	t.Run("alias recorded after freeze", func(t *testing.T) {
		t.Parallel()
		root := testutil.TempDir(t)
		testutil.WriteFile(t, root, "entry/file", "mapped input")
		st := store.New()
		d := Session{cfg: testConfig(t, Config{Path: root, Store: st}), loader: loader.New(st)}
		t.Cleanup(d.loader.Close)
		t.Cleanup(d.Close)
		_, err := d.resolveTestSources(t.Context(), false)
		assert.NoError(t, err)
		a := d.finishAdmission(t.Context())
		before := a.resolvedSources.snapshot()
		id := manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindGitRepository,
			Namespace: "apps",
			Name:      "late",
		}
		published, err := a.Publish(
			t.Context(),
			id,
			aliasRequestReads(t, st, id),
			func(store.Child) (bool, error) { return true, nil },
		)
		assert.NoError(t, err)
		assert.Equal(t, published, true)
		assert.NoError(t, constructAdmissionTest(t.Context(), a, id))
		_, existed := before[id]
		assert.Equal(t, existed, false)
		resolution := a.resolvedSources.snapshot()[id]
		var reads store.ReadSet
		reads.Init(st, manifest.BootstrapSourceID, nil)
		defer reads.Retire()
		file, err := filepath.Rel(root, filepath.Join(resolution.artifact.LocalPath, "entry", "file"))
		assert.NoError(t, err)
		capture := entryCapture{admission: a, reads: &reads, files: []string{filepath.ToSlash(file)}}
		assert.Equal(t, capture.mapFiles(), true)
		assert.Diff(t, capture.files, []string{"entry/file"})
		assert.Equal(t, reads.Valid(), true)
		st.DeleteObject(id)
		qualified := a.applicationSource(st, nil, &manifest.EntryApplication{Source: id})
		assert.Equal(t, qualified.object == resolution.object, true)
		assert.Equal(t, qualified.artifact == nil, true)
		assert.Equal(t, a.session == nil, true)
		assert.Equal(t, a.qualification.session == nil, true)
	})
	t.Run("overlapping aliases", func(t *testing.T) {
		t.Parallel()
		workspace := t.TempDir()
		root := filepath.Join(workspace, "input")
		origin := filepath.Join(workspace, "physical")
		parent := filepath.Join(workspace, "mount")
		child := filepath.Join(parent, "nested")
		st := store.New()
		sources := &entrySourcePublisher{mutable: map[manifest.NamedResource]entryResolution{}}
		loser := manifest.NamedResource{
			Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "apps", Name: "loser",
		}
		winner, outer := loser, loser
		winner.Name, outer.Name = "winner", "parent"
		projected := filepath.Join(origin, "projected")
		for _, mount := range []struct {
			id            manifest.NamedResource
			local, origin string
		}{
			{id: outer, local: parent, origin: origin},
			{id: winner, local: child, origin: projected},
			{id: loser, local: child, origin: filepath.Join(origin, "other")},
		} {
			id := mount.id
			object, _ := id.BindLocal(mount.local)
			artifact := &store.SourceArtifact{
				Provider: store.ProviderAlias, LocalPath: mount.local, LocalRoot: mount.origin, FS: fstest.MapFS{},
			}
			st.AddObject(object)
			st.SetArtifact(id, artifact)
			sources.record(id, &entryResolution{object: object, artifact: artifact})
		}
		sources.freeze()
		a := &Admission{
			input:           &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, LocalRoot: origin},
			resolvedSources: sources,
		}
		var reads store.ReadSet
		reads.Init(st, manifest.BootstrapSourceID, nil)
		defer reads.Retire()
		capture := entryCapture{
			admission: a, reads: &reads, files: []string{"../mount/nested/first.yaml", "../mount/nested/second.yaml"},
		}
		assert.Equal(t, capture.mapFiles(), true)
		assert.Diff(t, capture.files, []string{"projected/first.yaml", "projected/second.yaml"})
		assert.Equal(t, reads.Valid(), true)

		pinned := &manifest.GitRepository{Name: "pinned", Namespace: "apps"}
		st.AddObject(pinned)
		st.SetArtifact(pinned.Named(), &store.SourceArtifact{
			Provider: store.ProviderCommit, LocalPath: origin, LocalRoot: origin, FS: fstest.MapFS{},
		})
		claim := &manifest.Kustomization{
			Name: "pinned-claim", Namespace: "apps", Path: "./projected",
			SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: manifest.KindGitRepository, Name: pinned.Name},
		}
		st.AddObject(claim)
		l := loader.New(st)
		t.Cleanup(l.Close)
		d := Session{cfg: Config{Store: st}, loader: l, resolvedSources: sources}
		assert.NoError(t, l.Admit(t.Context(), origin))
		claims := d.pinnedWorkingTreeClaims(origin, l.PathObjects(nil))
		assert.Diff(t, claims.index.Claims, map[string][]manifest.NamedResource{"projected/": {claim.Named()}})

		for _, file := range []struct{ name, path string }{
			{name: "first", path: filepath.Join(child, "first.yaml")},
			{name: "control", path: filepath.Join(parent, "control.yaml")},
		} {
			object := &manifest.ConfigMap{Name: file.name}
			st.AddObject(object)
			relative, err := filepath.Rel(origin, file.path)
			assert.NoError(t, err)
			l.Index.Records[object.Named()] = manifest.DiscoveryRecord{
				File: filepath.ToSlash(relative),
				Path: file.path,
			}
		}
		assert.NoError(t, d.discardPinnedWorkingTreeFiles(t.Context(), origin))
		dirty := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "first"}
		control := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "control"}
		assert.Equal(t, l.WorkingTreePath(filepath.Join(child, "first.yaml")), filepath.Join(projected, "first.yaml"))
		_, indexed := l.Index.Lookup(dirty)
		assert.Equal(t, indexed, false)
		assert.Equal(t, st.GetObject(dirty) == nil, true)
		_, indexed = l.Index.Lookup(control)
		assert.Equal(t, indexed, true)
		assert.Equal(t, st.GetObject(control) != nil, true)

		assert.Equal(t, reads.Valid(), true)
		replacement := *sources.snapshot()[loser].artifact
		replacement.Content = manifest.Fingerprint("losing alias replacement")
		st.SetArtifact(loser, &replacement)
		assert.Equal(t, reads.Valid(), false)

		var outsideReads store.ReadSet
		outsideReads.Init(st, manifest.BootstrapSourceID, nil)
		defer outsideReads.Retire()
		capture.reads, capture.files = &outsideReads, []string{"../physical/unmounted.yaml"}
		assert.Equal(t, capture.mapFiles(), false)
	})
	for _, changed := range []bool{false, true} {
		t.Run(fmt.Sprintf("changed=%t", changed), func(t *testing.T) {
			t.Parallel()
			var previous []manifest.Warning
			for _, order := range [][2]int{{0, 1}, {1, 0}} {
				warnings := literalSourceViewsOrder(t, changed, order)
				if !changed && previous != nil {
					assert.Diff(t, warnings, previous)
				}
				previous = warnings
			}
		})
	}
	t.Run("source replaced before commit", func(t *testing.T) {
		t.Parallel()
		f := newLiteralSourceViewsFixture(t, true)
		f.literal(t, 0)
		f.literal(t, 1)
		f.publish(t, 0)
		root, binding, err := f.admission.BindEntry(t.Context(), f.store)
		assert.NoError(t, err)
		assert.FatalIf(t, root == nil, "source replacement control did not propose an entry")
		application, ok := manifest.ApplicationFor(root)
		assert.Equal(t, ok, true)
		proposal, err := prepareSelection(t.Context(), t, f.loader,
			selection.PrepareRequest{Generation: []store.Child{{Obj: root, Entry: &application}}, Reads: binding.Reads},
		)
		assert.NoError(t, err)
		replacement := *f.views[0]
		replacement.Content = manifest.Fingerprint("replacement")
		f.views[0] = &replacement
		f.store.SetArtifact(f.sources[0], &replacement)
		assert.Equal(t, binding.Reads.Valid(), false)
		committed, err := commitSelection(t.Context(), f.loader, proposal, selection.Execution)
		assert.NoError(t, err)
		assert.Equal(t, committed, false)
		assert.Equal(t, acceptEntryForTest(t, f.admission, &binding), Binding{})
		assert.Equal(t, f.admission.entryBound.Load(), false)
		assert.Equal(t, len(f.store.Warnings()), 0)
		fresh, freshBinding, err := f.admission.BindEntry(t.Context(), f.store)
		assert.NoError(t, err)
		assert.Equal(t, fresh, (*manifest.Kustomization)(nil))
		assert.Equal(t, freshBinding, Binding{})
		f.publish(t, 0)
		fresh, freshBinding, err = f.admission.BindEntry(t.Context(), f.store)
		assert.NoError(t, err)
		assert.FatalIf(t, fresh == nil, "fresh source output did not restore qualification")
		assert.Equal(t, fresh.Named(), testutil.KustomizationID("apps", "z"))
		assert.Equal(t, acceptEntryForTest(t, f.admission, &freshBinding).Producer, fresh.Named())
		f.assertRawAuthority(t)
	})
}

type literalSourceViewsFixture struct {
	store     *store.Store
	loader    *loader.Loader
	admission *Admission
	views     [2]*store.SourceArtifact
	sources   [2]manifest.NamedResource
	raw       [2]manifest.BaseManifest
	literals  [2]*manifest.Kustomization
	trees     *kustomize.TreeCache
	fetches   atomic.Int32
}

func newLiteralSourceViewsFixture(t *testing.T, changed bool) *literalSourceViewsFixture {
	t.Helper()
	root := t.TempDir()
	st := store.New()
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}}
	bootstrap, _ := manifest.BootstrapSourceID.BindLocal(root)
	st.AddObject(bootstrap)
	st.SetArtifact(manifest.BootstrapSourceID, input)
	f := &literalSourceViewsFixture{store: st, loader: loader.New(st), trees: testTrees(t)}
	f.loader.SourceRoot = root
	configureSelection(t, f.loader, selection.Request{Changed: changed})
	t.Cleanup(f.loader.Retire)
	f.admission = &Admission{
		store:       st,
		input:       input,
		path:        filepath.Join(root, "entry"),
		loader:      f.loader,
		trees:       f.trees,
		entryDemand: true,
	}
	for i, name := range []string{"first", "later"} {
		f.sources[i] = manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindGitRepository,
			Namespace: "apps",
			Name:      name,
		}
		source, _ := f.sources[i].BindLocal(filepath.Join(root, name))
		st.AddObject(source)
		applier := []string{"z", "a"}[i]
		f.views[i] = &store.SourceArtifact{
			LocalPath: filepath.Join(root, name),
			LocalRoot: root,
			Provider:  store.ProviderAlias,
			FS: fstest.MapFS{
				"outer/kustomization.yaml": {Data: []byte(manifesttest.Resources("applier.yaml"))},
				"outer/applier.yaml": manifesttest.ManifestFile(
					manifesttest.KustomizationFrom(
						"apps",
						applier,
						"./unpatched",
						manifesttest.GitSource("flux-system", "flux-system"),
					),
				),
			},
		}
		f.views[i].FS.(fstest.MapFS)["outer/kustomization.yaml"].Data = []byte(
			manifesttest.YAML(
				types.Kustomization{
					Resources: []string{"applier.yaml"},
					Patches: []types.Patch{
						{
							Target: &types.Selector{Kind: kustomizev1.KustomizationKind, Name: applier},
							Patch:  manifesttest.JSONPatch("replace", "/spec/path", "./entry"),
						},
					},
				},
			),
		)
		st.SetArtifact(f.sources[i], f.views[i])
		document := manifesttest.Document(
			&fluxopv1.FluxInstance{
				Name:      name,
				Namespace: "apps",
				Spec: fluxopv1.FluxInstanceSpec{
					Sync: &fluxopv1.Sync{
						Kind: manifest.KindGitRepository,
						Name: name,
						Path: "./outer",
						Ref:  "main",
						URL:  "https://fixture.invalid/" + name,
					},
				},
			},
		)
		parsed, err := manifest.ParseDoc(document, manifest.ParseDocOptions{})
		assert.NoError(t, err)
		f.raw[i] = parsed.Object
		st.AddObject(parsed.Object, parsed.Document)
	}
	qualifyForTest(t, f.loader, f.raw[0].Named(), f.raw[1].Named())
	f.trees.SetGitBaseFetcher(
		func(_ context.Context, _ kustomize.GitBaseRequest, _ cache.RetryConfig) (*store.SourceArtifact, error) {
			f.fetches.Add(1)
			return nil, manifest.NewError(manifest.ErrInput, nil, "unexpected source-view acquisition")
		},
	)
	return f
}

func (f *literalSourceViewsFixture) literal(t *testing.T, index int) *manifest.Kustomization {
	t.Helper()
	if f.literals[index] != nil {
		return f.literals[index]
	}
	application, ok := manifest.ApplicationFor(f.raw[index])
	assert.Equal(t, ok, true)
	generation := testGeneratedSync(t, f.raw[index])
	literal, ok := generation.Objects[1].(*manifest.Kustomization)
	assert.FatalIf(t, !ok, "expected a generated Kustomization")
	var reads store.ReadSet
	reads.Init(f.store, literal.Named(), nil)
	reads.RequireQualification(f.raw[index].Named())
	reads.GetDeclaration(f.raw[index].Named())
	reads.GetArtifact(application.Source, store.ArtifactContent)
	child := store.Child{Obj: literal, Entry: &application}
	var committed bool
	if f.loader.Options.Session == nil {
		reads.Admit(child, manifest.BootstrapSourceID, manifest.NamedResource{})
		committed = reads.Valid()
	} else {
		proposal, err := prepareSelection(
			t.Context(),
			t,
			f.loader,
			selection.PrepareRequest{Generation: []store.Child{child}, Reads: &reads},
		)
		assert.NoError(t, err)
		committed, err = commitSelection(t.Context(), f.loader, proposal, selection.Execution)
		assert.NoError(t, err)
	}
	assert.Equal(t, committed, true)
	reads.Retire()
	f.literals[index] = literal
	return literal
}

func (f *literalSourceViewsFixture) publish(t *testing.T, index int) {
	t.Helper()
	literal := f.literal(t, index)
	spec, err := kustomize.Prepare(literal, nil)
	assert.NoError(t, err)
	docs, receipt, err := kustomize.Render(
		t.Context(),
		f.trees,
		kustomize.RenderRequest{Source: f.views[index], SubPath: spec.Path, Spec: spec},
		cache.RetryConfig{},
	)
	assert.NoError(t, err)
	base.PrepareDocuments(spec, docs)
	assert.NoError(
		t,
		kustomize.PrepareShape(&kustomize.RenderRequest{Spec: spec}, docs).Apply(t.Context(), kustomize.ShapeOptions{}),
	)
	parsed := loader.ParseChildren(spec, docs, manifest.ParseDocOptions{}, nil)
	assert.NoError(t, manifest.DocumentFailure(parsed.Failures))
	var reads store.ReadSet
	reads.Init(f.store, literal.Named(), nil)
	reads.GetDeclaration(f.raw[index].Named())
	reads.GetDeclaration(literal.Named())
	assert.Equal(t, reads.GetArtifact(f.sources[index], store.ArtifactContent), store.Artifact(f.views[index]))
	output := &store.Emission{Children: parsed.Children, Complete: true, Render: receipt}
	reads.Bind(output)
	f.store.RecordEmitted(literal.Named(), output, nil)
	reads.Accept(store.AssessmentReconciled)
	reads.Retire()
	accepted, ok := f.store.GetArtifact(literal.Named(), store.ArtifactContent).(*store.Emission)
	assert.FatalIf(
		t,
		!ok || !accepted.Complete || !accepted.OutputReads.Valid(),
		"literal source output was not accepted",
	)
	assert.Equal(t, f.store.EmissionOwner(parsed.Children[0].Obj.Named()), literal.Named())
}

func (f *literalSourceViewsFixture) assertRawAuthority(t *testing.T) {
	t.Helper()
	for i := range f.raw {
		assert.Equal(t, f.store.GetArtifact(f.raw[i].Named(), store.ArtifactContent), store.Artifact(nil))
		_, scheduled := f.store.GetStatus(f.raw[i].Named())
		assert.Equal(t, scheduled, false)
		assert.Equal(t, slices.Contains(f.admission.EntryProducers(), f.raw[i].Named()), false)
		assert.Equal(t, f.store.EmissionOwner(f.sources[i]), manifest.NamedResource{})
	}
	assert.Equal(t, f.fetches.Load(), int32(0))
}

func literalSourceViewsOrder(t *testing.T, changed bool, order [2]int) []manifest.Warning {
	t.Helper()
	f := newLiteralSourceViewsFixture(t, changed)
	root, binding, err := f.admission.BindEntry(t.Context(), f.store)
	assert.NoError(t, err)
	assert.Equal(t, root, (*manifest.Kustomization)(nil))
	assert.Equal(t, binding, Binding{})
	first := f.literal(t, 0)
	f.literal(t, 1)
	assert.ErrorIf(
		t,
		first.Named() == f.literal(t, 1).Named(),
		"source-qualified literals share an identity",
	)
	for _, index := range order {
		f.publish(t, index)
	}
	root, binding, err = f.admission.BindEntry(t.Context(), f.store)
	assert.NoError(t, err)
	assert.FatalIf(t, root == nil, "independently supported source views did not bind")
	want := "a"
	if changed {
		want = "z"
	}
	assert.Equal(t, root.Named(), testutil.KustomizationID("apps", want))
	assert.Equal(t, binding.Source, manifest.BootstrapSourceID)
	assert.Equal(t, len(f.store.Warnings()), 0)
	binding = acceptEntryForTest(t, f.admission, &binding)
	assert.Equal(t, binding.Producer, root.Named())
	assert.Equal(t, len(f.admission.EntryProducers()), 0)
	warnings := f.store.Warnings()
	wantWarnings := 1
	if changed {
		wantWarnings = 0
	}
	assert.Equal(t, len(warnings), wantWarnings)
	if !changed {
		assert.Equal(t, warnings[0].Category, manifest.WarnConflictingProducers)
		assert.Equal(t, warnings[0].Count, 1)
	}
	f.assertRawAuthority(t)
	return warnings
}
