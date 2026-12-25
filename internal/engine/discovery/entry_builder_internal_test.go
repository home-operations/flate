package discovery

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"testing/fstest"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestBindEntry_BuilderView(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	const relative = "entry/nested"
	const child = relative + "/child"
	directory := filepath.FromSlash(relative)
	requested := filepath.Join(root, directory)
	authored := (&store.SourceArtifact{
		LocalPath: root,
		LocalRoot: root,
		FS: fstest.MapFS{
			child + "/kustomization.yaml": {Data: []byte(manifesttest.Resources())},
		},
	}).WithReads(new(store.ReadSet))
	aggregate, err := aggregateInput(
		authored,
		aggregateEntry{requested: requested, directory: directory},
		func() ([]loader.PackageEvidence, error) {
			return []loader.PackageEvidence{{Path: child, Independent: true}}, nil
		},
	)
	assert.NoError(t, err)
	assert.Equal(t, aggregate.SameMaterial(authored, store.ArtifactContent), false)

	session := &Session{cfg: Config{Input: aggregate, Path: requested}}
	authoredBuilder, err := session.hasEntryBuilder(session.cfg.Input)
	assert.NoError(t, err)
	assert.Equal(t, authoredBuilder, true)
	for _, tc := range []struct {
		name                  string
		entryDemand, hasEntry bool
	}{
		{name: "authored"},
		{name: "demanded overlay", entryDemand: true, hasEntry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a := Admission{input: aggregate, path: requested, entryDemand: tc.entryDemand, session: session}
			entry, err := a.literalEntry(requested, relative)
			assert.NoError(t, err)
			assert.Equal(t, entry != nil, tc.hasEntry)
		})
	}
}

type entryBuilderReadFS struct {
	fstest.MapFS

	reads int
}

func (f *entryBuilderReadFS) ReadFile(name string) ([]byte, error) {
	f.reads++
	return f.MapFS.ReadFile(name)
}

func TestSession_EntryBuilderCache(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	input := &store.SourceArtifact{LocalPath: root, FS: fstest.MapFS{}}
	files := &entryBuilderReadFS{MapFS: fstest.MapFS{
		"entry/kustomization.yml": {Data: []byte(manifesttest.Resources())},
	}}
	replace := &store.SourceArtifact{LocalPath: root, FS: files}
	d := Session{}
	check := func(want bool) {
		t.Helper()
		present, err := d.hasEntryBuilder(d.cfg.Input)
		assert.NoError(t, err)
		assert.Equal(t, present, want)
	}
	check(false)
	d.cfg.Input, d.cfg.Path = input, filepath.Join(root, "entry")
	check(false)
	replace.Content = "same"
	d.cfg.Input = replace
	check(true)
	assert.Equal(t, files.reads, 1)
	same := *replace
	d.cfg.Input = &same
	check(true)
	assert.Equal(t, files.reads, 1)
	remounted := *replace
	remounted.LocalPath = d.cfg.Path
	d.cfg.Input = &remounted
	check(false)
	d.cfg.Input = replace
	check(true)
	d.cfg.Path = root
	check(false)
}

func TestBindEntry_AcceptedRootOrder(t *testing.T) {
	t.Parallel()
	for _, direct := range []bool{false, true} {
		t.Run(map[bool]string{true: "direct root", false: "emitted roots"}[direct], func(t *testing.T) {
			t.Parallel()
			var previous []manifest.Warning
			for range 2 {
				for _, order := range [][2]string{{"z", "a"}, {"a", "z"}} {
					warnings := retainedAcceptedRootOrder(t, direct, order)
					if previous != nil {
						assert.Diff(t, warnings, previous)
					}
					previous = warnings
				}
			}
		})
	}
	t.Run("package priority", testBindEntryPackageRootOrder)
}

func testBindEntryPackageRootOrder(t *testing.T) {
	t.Parallel()
	for _, first := range []string{"a", "z"} {
		t.Run(first+" publishes first", func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
				"entry/kustomization.yaml": {Data: []byte(manifesttest.Resources())},
			}}
			st := store.New()
			bootstrap, _ := manifest.BootstrapSourceID.BindLocal(root)
			st.AddObject(bootstrap)
			st.SetArtifact(manifest.BootstrapSourceID, input)
			l := loader.New(st)
			l.SourceRoot = root
			t.Cleanup(l.Close)
			hinted := &manifest.ResourceSet{Name: "hinted", Namespace: "apps"}
			hinted.ResourcesTemplate = manifesttest.YAML(manifesttest.Kustomization("apps", "z", "./entry"))
			opaque := &manifest.HelmRelease{Name: "opaque", Namespace: "apps"}
			hintFacts := []selection.OccurrenceFacts{{Identity: hinted.Named(), Object: hinted}}
			opaqueFacts := []selection.OccurrenceFacts{{Identity: opaque.Named(), Object: opaque}}
			roots := []clusterRoot{
				{Path: "opaque", Occurrences: opaqueFacts, seeds: opaqueFacts},
				{Path: "hinted", Occurrences: hintFacts, seeds: hintFacts},
			}
			var inputs entryInputs
			inputs.collectEntryOperands(&Entry{aggregate: true, roots: []int{0, 1}}, roots, "entry", false)
			assert.FatalIf(t, len(inputs.packagesToQualify) != 2, "expected two package priority groups")
			assert.Equal(t, inputs.packagesToQualify[0][0].Identity, hinted.Named())
			assert.Equal(t, inputs.packagesToQualify[1][0].Identity, opaque.Named())
			q := &entryQualification{loader: l, packages: inputs.packagesToQualify}
			a := &Admission{
				input:         input,
				path:          filepath.Join(root, "entry"),
				loader:        l,
				qualification: q,
				entryDemand:   true,
			}
			selected, binding, err := a.BindEntry(t.Context(), st)
			assert.NoError(t, err)
			assert.Equal(t, selected, (*manifest.Kustomization)(nil))
			assert.Equal(t, binding, Binding{})
			assert.Diff(t, a.PrivateEntryOperands(), []manifest.NamedResource{hinted.Named(), opaque.Named()})

			owners := map[string]manifest.NamedResource{"a": opaque.Named(), "z": hinted.Named()}
			second := "a"
			if first == second {
				second = "z"
			}
			partialRoot := &manifest.Kustomization{Name: second, Namespace: "apps", Path: "./entry"}
			st.RecordEmitted(owners[second], &store.Emission{
				Children: []store.Child{{Obj: partialRoot, VisibleGeneration: true}},
			}, nil)
			for index, name := range [2]string{first, second} {
				winner := &manifest.Kustomization{Name: name, Namespace: "apps", Path: "./entry"}
				st.RecordEmitted(owners[name], &store.Emission{
					Children: []store.Child{{Obj: winner, VisibleGeneration: true}}, Complete: true,
				}, nil)
				if index == 0 {
					incomplete, partial, bindErr := a.BindEntry(t.Context(), st)
					assert.NoError(t, bindErr)
					assert.Equal(t, incomplete, (*manifest.Kustomization)(nil))
					assert.Equal(t, partial, Binding{})
					assert.Equal(t, len(st.Warnings()), 0)
				}
			}
			selected, binding, err = a.BindEntry(t.Context(), st)
			assert.NoError(t, err)
			assert.FatalIf(t, selected == nil, "no root after both packages published")
			assert.Equal(t, selected.Named(), testutil.KustomizationID("apps", "a"))
			assert.Equal(t, binding.Producer, selected.Named())
			assert.Equal(t, st.EmissionOwner(selected.Named()), opaque.Named())
			acceptEntryForTest(t, a, &binding)
			warnings := st.Warnings()
			assert.FatalIf(t, len(warnings) != 1, "expected one producer warning: %+v", warnings)
			assert.Equal(t, warnings[0].Category, manifest.WarnConflictingProducers)
			assert.Equal(t, warnings[0].Count, 1)
		})
	}
}

func retainedAcceptedRootOrder(t *testing.T, direct bool, order [2]string) []manifest.Warning {
	t.Helper()
	root := t.TempDir()
	input := &store.SourceArtifact{
		Provider:  store.ProviderInput,
		LocalPath: root,
		FS: fstest.MapFS{
			"elsewhere/kustomization.yaml": {
				Data: []byte(manifesttest.YAML(types.Kustomization{Generators: []string{"opaque.yaml"}})),
			},
		},
	}
	st := store.New()
	bootstrap, _ := manifest.BootstrapSourceID.BindLocal(root)
	st.AddObject(bootstrap)
	st.SetArtifact(manifest.BootstrapSourceID, input)
	source := &manifest.GitRepository{Name: "self", Namespace: "apps", URL: "https://unreachable.invalid/self"}
	st.AddObject(source)
	st.SetArtifact(source.Named(), input)
	l := loader.New(st)
	l.SourceRoot = root
	a := &Admission{input: input, path: root, loader: l, entryDemand: true}
	for _, name := range order {
		st.AddObject(&manifest.Kustomization{Name: "owner-" + name, Namespace: "apps", Path: "./elsewhere"})
	}
	candidate := func(name string) *manifest.Kustomization {
		object := &manifest.Kustomization{Name: name, Namespace: "apps", Path: "."}
		object.SourceRef.Kind, object.SourceRef.Name = manifest.KindGitRepository, source.Name
		return object
	}
	if direct {
		st.AddObject(candidate("z"))
		selected, binding, err := a.BindEntry(t.Context(), st)
		st.Retire(binding.Reads)
		assert.NoError(t, err)
		assert.Equal(t, selected, (*manifest.Kustomization)(nil))
		assert.Equal(t, len(st.Warnings()), 0)
	}
	for i, name := range order {
		owner := testutil.KustomizationID("apps", "owner-"+name)
		st.RecordEmitted(owner, &store.Emission{Children: []store.Child{{Obj: candidate(name)}}, Complete: true}, nil)
		if i == 0 && name == "z" {
			selected, binding, err := a.BindEntry(t.Context(), st)
			st.Retire(binding.Reads)
			assert.NoError(t, err)
			assert.Equal(t, selected, (*manifest.Kustomization)(nil))
			assert.Equal(t, binding, Binding{})
			assert.Equal(t, len(st.Warnings()), 0)
		}
	}
	selected, binding, err := a.BindEntry(t.Context(), st)
	assert.NoError(t, err)
	assert.FatalIf(t, selected == nil, "accepted root order did not bind")
	assert.Equal(t, selected.Named(), testutil.KustomizationID("apps", "a"))
	assert.Equal(t, binding.Producer, selected.Named())
	assert.Equal(t, binding.Source, source.Named())
	assert.Equal(t, st.EmissionOwner(selected.Named()), testutil.KustomizationID("apps", "owner-a"))
	assert.Equal(t, len(st.Warnings()), 0)
	acceptEntryForTest(t, a, &binding)
	warnings := st.Warnings()
	assert.FatalIf(t, len(warnings) != 1, "accepted conflict warning missing: %+v", warnings)
	assert.Equal(t, warnings[0].Category, manifest.WarnConflictingProducers)
	assert.Equal(t, warnings[0].Count, 1)
	return warnings
}

func testCurrentDeclarationPrecedesEvidence(t *testing.T, kind string, historyFirst bool) {
	t.Helper()
	root := t.TempDir()
	document := retainedApplicationDocument(kind, ".")
	encoded, err := json.Marshal(document)
	assert.NoError(t, err)
	input := &store.SourceArtifact{
		Provider:  store.ProviderInput,
		LocalPath: root,
		FS:        fstest.MapFS{"owner.yaml": {Data: encoded}},
	}
	st := store.New()
	bootstrap, _ := manifest.BootstrapSourceID.BindLocal(root)
	st.AddObject(bootstrap)
	st.SetArtifact(manifest.BootstrapSourceID, input)
	source := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "self",
	}
	st.SetArtifact(source, &store.SourceArtifact{LocalPath: root, Provider: store.ProviderAlias, FS: input.FS})
	l := loader.New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	_, err = l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	defer l.Retire()
	parsed, err := manifest.ParseDoc(document, manifest.ParseDocOptions{})
	assert.NoError(t, err)
	oldDocument := retainedApplicationDocument(kind, "./retired")
	old, err := manifest.ParseDoc(oldDocument, manifest.ParseDocOptions{})
	assert.NoError(t, err)
	history, err := json.Marshal(oldDocument)
	assert.NoError(t, err)
	a := &Admission{input: input, path: root, loader: l, entryDemand: true}
	addHistory := func() { a.AddHistory(st, old.Object.Named(), manifest.DiscoveryRecord{Application: string(history)}) }
	if historyFirst {
		addHistory()
	}
	st.AddObject(old.Object, old.Document)
	a.AddApplication(st, old.Object)
	if !historyFirst {
		addHistory()
	}
	selected, binding, err := a.BindEntry(t.Context(), st)
	defer st.Retire(binding.Reads)
	assert.NoError(t, err)
	assert.Equal(t, st.GetObject(parsed.Object.Named()), old.Object)
	st.AddObject(parsed.Object, parsed.Document)
	assert.Equal(t, st.GetObject(parsed.Object.Named()), parsed.Object)
	_, actual, emission := st.GetEmission(parsed.Object.Named())
	emission.Finish()
	assert.Diff(t, actual, document)
	if kind == manifest.KindKustomization {
		assert.FatalIf(t, selected == nil, "current indexed declaration lost its entry")
		assert.Equal(t, selected.Named(), parsed.Object.Named())
		assert.Equal(t, manifest.Equal(selected, parsed.Object), true)
		assert.Equal(t, binding.Producer, parsed.Object.Named())
	} else {
		assert.FatalIf(
			t,
			selected == nil || selected.Named().ReportHidden(),
			"current instance did not propose its public sync root",
		)
		generation := testGeneratedSync(t, parsed.Object)
		assert.Equal(t, manifest.Equal(selected, generation.Objects[1]), true)
		assert.Equal(t, st.GetObject(selected.Named()), manifest.BaseManifest(nil))
		assert.Equal(t, st.GetArtifact(parsed.Object.Named(), store.ArtifactContent), store.Artifact(nil))
		_, scheduled := st.GetStatus(parsed.Object.Named())
		assert.Equal(t, scheduled, false)
	}
}

func TestBindEntry_PackageOperandTerminalFailure(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
		"kustomization.yaml": {Data: []byte(manifesttest.Resources())},
	}}
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, input)
	l := loader.New(st)
	t.Cleanup(l.Close)
	parent := &manifest.Kustomization{Name: "opaque-package", Namespace: "apps", Path: "elsewhere"}
	st.AddObject(parent)
	st.UpdateFailure(parent.Named(), manifest.NewError(manifest.ErrInput, nil, "package cannot render"))
	q := &entryQualification{loader: l, active: []manifest.NamedResource{parent.Named()}}
	a := &Admission{input: input, path: root, loader: l, qualification: q, entryDemand: true}

	selected, binding, err := a.BindEntry(t.Context(), st)
	assert.NoError(t, err)
	assert.Equal(t, selected, (*manifest.Kustomization)(nil))
	assert.Equal(t, binding, Binding{})
	assert.Diff(t, a.EntryProducers(), []manifest.NamedResource{parent.Named()})
	assert.Equal(t, q.pending, true)
	assert.Equal(t, len(a.PrivateEntryOperands()), 0)
}
