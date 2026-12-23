package selection

import (
	"path/filepath"
	"slices"
	"testing"
	"testing/fstest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/resourceset"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/filtertest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestSelection_SelectorCandidates(t *testing.T) {
	t.Parallel()
	provider := &manifest.ResourceSetInputProvider{
		Name:      "images",
		Namespace: "apps",
		Labels:    map[string]string{"role": "images"},
	}
	other := *provider
	other.Labels = map[string]string{"role": "other"}
	bare := *provider
	bare.Namespace = ""
	set := &manifest.ResourceSet{
		Name:       "matrix",
		Namespace:  "apps",
		InputsFrom: []fluxopv1.InputProviderReference{{Selector: &metav1.LabelSelector{MatchLabels: provider.Labels}}},
	}
	for _, tc := range []struct {
		name        string
		declaration manifest.BaseManifest
		current     manifest.BaseManifest
		incoming    manifest.BaseManifest
		want        bool
	}{
		{"unpublished", provider, nil, nil, true},
		{"effective_namespace", &bare, nil, nil, true},
		{"current_overrides_declaration", provider, &other, nil, false},
		{"incoming_overrides_current", &other, &other, provider, true},
		{"incoming_removes_match", provider, provider, &other, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testSelectionSelectorCandidatesCase(
				t,
				&testSelectionSelectorCandidatesCaseInputs{provider: &provider, set: &set, tc: &tc},
			)
		},
		)
	}
}

type testSelectionSelectorCandidatesCaseInputs struct {
	provider **manifest.ResourceSetInputProvider
	set      **manifest.ResourceSet
	tc       *struct {
		name        string
		declaration manifest.BaseManifest
		current     manifest.BaseManifest
		incoming    manifest.BaseManifest
		want        bool
	}
}

func testSelectionSelectorCandidatesCase(t *testing.T, testCaseInput *testSelectionSelectorCandidatesCaseInputs) {
	t.Helper()

	objects := filtertest.MapLister{(*testCaseInput.set).Named(): (*testCaseInput.set)}
	if testCaseInput.tc.current != nil {
		objects[(*testCaseInput.provider).Named()] = testCaseInput.tc.current
	}
	index := &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		(*testCaseInput.set).Named(): {
			File:        "set.yaml",
			Declaration: (*testCaseInput.set),
		},
		(*testCaseInput.provider).Named(): {File: "provider.yaml", Declaration: testCaseInput.tc.declaration},
	}}
	st := store.New()
	for _, object := range objects.Objects() {
		st.AddObject(object)
	}
	facts := &solverFacts{index: *index, occurrences: map[manifest.NamedResource]OccurrenceFacts{
		(*testCaseInput.provider).Named(): {
			Identity:     (*testCaseInput.provider).Named(),
			Authored:     testCaseInput.tc.declaration.Named(),
			Catalog:      testCaseInput.tc.declaration,
			CatalogKnown: true,
			Labels:       testCaseInput.tc.declaration.(*manifest.ResourceSetInputProvider).Labels,
		},
	}}
	record := facts.index.Records[(*testCaseInput.provider).Named()]
	record.Declaration = nil
	facts.index.Records[(*testCaseInput.provider).Named()] = record
	selected := solverClosure(t, st, facts)
	selected.generation = []store.Child{{Obj: testCaseInput.tc.incoming}}
	selected.captureIncoming()
	var got []manifest.NamedResource
	for ref := range manifest.References((*testCaseInput.set), manifest.ReferenceRelations) {
		if ref.Use == "inputsFrom" {
			matches, known, err := selected.matchingInputs(new(ref), true)
			assert.NoError(t, err)
			assert.Equal(t, known, true)
			got = append(got, matches...)
		}
	}
	var want []manifest.NamedResource
	if testCaseInput.tc.want {
		want = []manifest.NamedResource{(*testCaseInput.provider).Named()}
	}
	assert.Diff(t, got, want)
	assert.Equal(t, st.GetObject((*testCaseInput.provider).Named()), testCaseInput.tc.current)
	assert.Equal(t, objects.GetObject((*testCaseInput.provider).Named()), testCaseInput.tc.current)
}

func TestAdmission_CompactSelectorInputs(t *testing.T) {
	t.Parallel()
	t.Run("compact records", func(t *testing.T) {
		t.Parallel()
		st := store.New()
		facts := &solverFacts{
			occurrences: map[manifest.NamedResource]OccurrenceFacts{},
			index:       manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{}},
		}
		for _, name := range []string{"z", "a"} {
			provider := &manifest.ResourceSetInputProvider{Name: name, Labels: map[string]string{"app": "selected"}}
			id := provider.Named()
			id.Namespace = "apps"
			facts.occurrences[id] = OccurrenceFacts{
				Identity:     id,
				Authored:     provider.Named(),
				Catalog:      provider,
				CatalogKnown: true,
				Labels:       provider.Labels,
			}
			facts.index.Records[id] = manifest.DiscoveryRecord{}
		}
		query := manifest.Reference{
			Group:     manifest.FluxOperatorDomain,
			Kind:      manifest.KindResourceSetInputProvider,
			Namespace: "apps",
			Selector:  &metav1.LabelSelector{MatchLabels: map[string]string{"app": "selected"}},
		}
		closure := solverClosure(t, st, facts)
		got, known, err := closure.matchingInputs(&query, false)
		assert.NoError(t, err)
		assert.Equal(t, known, true)
		assert.Diff(t, got, []manifest.NamedResource{
			{
				Group:     manifest.FluxOperatorDomain,
				Kind:      manifest.KindResourceSetInputProvider,
				Namespace: "apps",
				Name:      "a",
			},
			{
				Group:     manifest.FluxOperatorDomain,
				Kind:      manifest.KindResourceSetInputProvider,
				Namespace: "apps",
				Name:      "z",
			},
		})
		assert.Equal(t, len(st.Objects()), 0)
	})
}

func TestAdmission_SelectorProjectedOwners(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		side manifest.TreeSide
	}{
		{name: "base", side: manifest.TreeBase},
		{name: "head", side: manifest.TreeHead},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testSelectorProjectedOwners(t, tc.side)
			testSelectorProductionReaders(t, tc.side)
		})
	}
}

func testSelectorProductionReaders(t *testing.T, side manifest.TreeSide) {
	t.Helper()
	for _, tc := range []struct {
		name                   string
		wantOwner, wantPending bool
		wantReaders            uint64
		wantQualifications     int
	}{
		{name: "rejected-then-qualified", wantOwner: true, wantPending: true, wantReaders: 1},
		{name: "two-qualified", wantOwner: true, wantPending: true, wantReaders: 1},
		{name: "index-only", wantOwner: true, wantPending: true},
		{name: "visible-and-indexed", wantOwner: true, wantPending: true, wantReaders: 1, wantQualifications: 1},
		{name: "accepted-history", wantOwner: true, wantReaders: 1},
		{name: "disallowed-namespace"},
		{name: "self-owned", wantReaders: 1},
		{name: "published-declaration", wantOwner: true, wantReaders: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fixture := selectorReaderFixture(t, side, tc.name)
			if tc.wantQualifications != 0 {
				fixture.closure.selectProductions(
					fixture.id, &fixture.record, fixture.closure.role(fixture.id),
					&declarationEvidence{selectorPending: true},
				)
				assert.Equal(t, fixture.reads.qualifications, tc.wantQualifications)
			} else {
				assert.NoError(t, fixture.closure.walkObject(
					t.Context(), fixture.id, func(materializerDemand, manifest.NamedResource) bool { return false },
				))
			}
			if fixture.owner != fixture.id {
				assert.Equal(t, fixture.closure.role(fixture.owner).needed, tc.wantOwner)
				assert.Equal(t, fixture.closure.states[fixture.owner].selectorInput, tc.wantPending)
			}
			assert.Equal(t, fixture.closure.role(fixture.reader).needed, tc.wantReaders != 0)
			assert.Equal(t, fixture.closure.role(fixture.declaration).needed, false)
			assert.Equal(t, fixture.reads.WorkScope().Admission().Counts.ReaderEdges, tc.wantReaders)
		})
	}
}

type selectorReaderCase struct {
	closure                        admissionClosure
	record                         manifest.DiscoveryRecord
	reads                          *selectorQualificationReads
	id, owner, reader, declaration manifest.NamedResource
}

type selectorQualificationReads struct {
	*store.ReadSet

	owner          manifest.NamedResource
	qualifications int
}

func (r *selectorQualificationReads) GetArtifact(id manifest.NamedResource, read store.ArtifactRead) store.Artifact {
	if id == r.owner && read == store.ArtifactContent {
		r.qualifications++
	}
	return r.ReadSet.GetArtifact(id, read)
}

func selectorReaderFixture(t *testing.T, side manifest.TreeSide, name string) *selectorReaderCase {
	t.Helper()
	st := store.New()
	source := manifest.BootstrapSourceID
	mount := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{}}
	st.SetArtifact(source, mount)
	provider := &manifest.ResourceSetInputProvider{Name: "provider", Namespace: "apps"}
	id := provider.Named()
	ownerObject := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
	owner := ownerObject.Named()
	reader := (&manifest.Kustomization{Name: "file-reader", Namespace: "apps"}).Named()
	declaration := (&manifest.Kustomization{Name: "declaration", Namespace: "apps"}).Named()
	authored := id
	authored.Name = "${NAME}"
	valid := manifest.Production{
		Owner: owner, Source: source, Authored: authored, Path: filepath.Join(mount.LocalPath, "provider.yaml"),
		File: "provider.yaml",
	}
	rejected := valid
	rejected.Authored.Name = "${AAA}"
	indexed := []manifest.Production{valid}
	switch name {
	case "rejected-then-qualified":
		indexed = []manifest.Production{rejected, valid}
	case "two-qualified":
		second := valid
		second.Declaration = id
		indexed = []manifest.Production{valid, second}
	case "index-only":
		valid.Declaration = declaration
		indexed = []manifest.Production{valid}
	case "accepted-history":
		indexed[0].Path = filepath.Join(mount.LocalPath, "other.yaml")
	case "disallowed-namespace":
		ownerObject.TargetNamespace = "other"
		st.AddObject(ownerObject)
	case "self-owned":
		owner, valid.Owner = id, id
		indexed = []manifest.Production{valid}
	case "published-declaration":
		st.AddObject(provider)
	}
	record := manifest.DiscoveryRecord{Authored: authored, Path: valid.Path, File: valid.File, Productions: indexed}
	facts := &solverFacts{
		store:   st,
		context: SourceContext{Root: mount.LocalPath, Side: side, SideKnown: true},
		index: manifest.DiscoveryIndex{
			Records: map[manifest.NamedResource]manifest.DiscoveryRecord{id: record},
			Readers: map[string][]manifest.FileReader{valid.File: {{Reader: reader, Source: source}}},
		},
		occurrences: map[manifest.NamedResource]OccurrenceFacts{
			id: {Identity: id, Authored: authored, Catalog: provider, CatalogKnown: true, Mounted: mount},
		},
		roots: map[manifest.NamedResource]RootEvidence{
			owner: {Identity: owner, Scope: RootScopeFacts{NativeEntry: true}},
		},
	}
	closure := solverClosure(t, st, facts)
	closure.context = facts.context
	reads := &selectorQualificationReads{ReadSet: new(store.ReadSet), owner: owner}
	reads.Init(st, id, nil)
	t.Cleanup(reads.Close)
	reads.SetWork(new(manifest.WorkRecorder))
	closure.objects = reads
	closure.requireSelectorInput(id, false)
	state := closure.states[id]
	switch name {
	case "index-only":
		state.productionsKnown = true
		closure.states[id] = state
	case "published-declaration":
		state.productions, state.productionsKnown = []manifest.Production{rejected}, true
		closure.states[id] = state
	case "accepted-history":
		closure.accepted = map[manifest.NamedResource]map[manifest.NamedResource]manifest.DiscoveryRecord{
			owner: {id: {Productions: []manifest.Production{rejected}}},
		}
	}
	return &selectorReaderCase{
		closure: closure, record: record, reads: reads,
		id: id, owner: owner, reader: reader, declaration: declaration,
	}
}

func testSelectorProjectedOwners(t *testing.T, side manifest.TreeSide) {
	t.Helper()
	st := store.New()
	source := manifest.BootstrapSourceID
	mount := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{}}
	st.SetArtifact(source, mount)
	labels := map[string]string{"role": "selected"}
	selector := &metav1.LabelSelector{MatchLabels: labels}
	reader := &manifest.ResourceSet{
		Name: "reader", Namespace: "apps",
		InputsFrom: []fluxopv1.InputProviderReference{{Selector: selector}},
	}
	consumer := reader.Named()
	current := &manifest.ResourceSetInputProvider{Name: "current", Namespace: "apps", Labels: labels}
	st.AddObject(current)
	facts := &solverFacts{
		index:       manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{}},
		occurrences: map[manifest.NamedResource]OccurrenceFacts{},
		roots:       map[manifest.NamedResource]RootEvidence{},
	}
	root := &manifest.Kustomization{Name: "root", Namespace: "apps"}
	rootPath := filepath.Join(mount.LocalPath, "root.yaml")
	facts.index.Records[root.Named()] = manifest.DiscoveryRecord{Path: rootPath, Authored: root.Named()}
	facts.roots[root.Named()] = RootEvidence{
		Identity: root.Named(), Record: RootRecord{Path: rootPath, Authored: root.Named()},
		Scope: RootScopeFacts{NativeEntry: true, NamespaceEligible: true},
	}
	want := []manifest.NamedResource{current.Named()}
	names := []string{
		"pending", "projected", "other-source", "wrong-path",
		"wrong-authored", "outside-scope", "unindexed", "withdrawn", "replaced",
	}
	providers := make([]*manifest.ResourceSetInputProvider, 0, len(names))
	for _, name := range names {
		provider := &manifest.ResourceSetInputProvider{Name: name, Namespace: "apps", Labels: labels}
		providers = append(providers, provider)
		id := provider.Named()
		authored := id
		authored.Name = "${NAME}"
		owner := (&manifest.Kustomization{Name: name, Namespace: "apps"}).Named()
		ownerPath := filepath.Join(mount.LocalPath, name+".yaml")
		ownerRecord := manifest.DiscoveryRecord{
			Path: ownerPath, Authored: owner, Productions: []manifest.Production{{
				Owner: root.Named(), Source: source, Authored: owner, Path: ownerPath,
			}},
		}
		facts.index.Records[owner] = ownerRecord
		ownerOccurrence := OccurrenceFacts{Identity: owner, Mounted: mount, CatalogKnown: true}
		facts.occurrences[owner] = ownerOccurrence
		ownerFacts := RootEvidence{
			Identity: owner, Record: RootRecordFrom(&ownerRecord), Occurrence: ownerOccurrence,
			Scope: RootScopeFacts{
				NamespaceEligible: true,
				Owners:            []RootOwnerFacts{{Identity: root.Named(), Indexed: true, Initial: true}},
			},
		}
		if name == "outside-scope" {
			ownerFacts.EntryScope = &EntryScope{}
		}
		facts.roots[owner] = ownerFacts

		path := filepath.Join(mount.LocalPath, "provider.yaml")
		coordinate := manifest.Production{
			Owner: owner, Source: source, Authored: authored, Path: path, File: "provider.yaml",
		}
		var parent manifest.NamedResource
		switch name {
		case "projected", "outside-scope", "unindexed":
			parent = owner
			coordinate.Declaration = owner
			path, coordinate.Path = "", ""
		case "wrong-authored":
			coordinate.Authored.Name = "${OTHER}"
		case "other-source":
			coordinate.Source.Name = "other"
			st.SetArtifact(coordinate.Source, &store.SourceArtifact{
				Provider: store.ProviderInput, LocalPath: mount.LocalPath, FS: fstest.MapFS{},
			})
		case "wrong-path":
			coordinate.Path = filepath.Join(mount.LocalPath, "other.yaml")
		}
		facts.index.Records[id] = manifest.DiscoveryRecord{
			Authored:    authored,
			Path:        path,
			File:        coordinate.File,
			Parent:      parent,
			Productions: []manifest.Production{coordinate},
		}
		facts.occurrences[id] = OccurrenceFacts{
			Identity: id, Authored: authored, Catalog: provider, CatalogKnown: true, Labels: labels, Mounted: mount,
		}
		want = append(want, id)
		if name == "pending" || name == "projected" {
			want = append(want, owner)
		}
	}
	st.SetDiscoveryIndex(&facts.index)
	st.AddObject(root)
	want = append(want, root.Named())
	pending, projected, outside := current.Named(), current.Named(), current.Named()
	pending.Name, projected.Name, outside.Name = "pending", "projected", "outside-scope"
	assert.Equal(t, len(st.Productions(pending, nil)), 0)
	assert.Diff(t, st.Productions(projected, nil), facts.index.Records[projected].Productions)
	assert.Diff(t, st.Productions(outside, nil), facts.index.Records[outside].Productions)
	withdrawn := &manifest.Kustomization{Name: "withdrawn", Namespace: "apps"}
	st.AddObject(withdrawn)
	var withdrawalReads store.ReadSet
	withdrawalReads.Init(st, withdrawn.Named(), nil)
	withdrawal := &store.Emission{Complete: true}
	withdrawalReads.Bind(withdrawal)
	st.RecordEmitted(withdrawn.Named(), withdrawal, nil)
	st.UpdateStatus(withdrawn.Named(), store.StatusInfo{Status: store.StatusReady})

	var reads store.ReadSet
	reads.Init(st, consumer, nil)
	defer reads.Close()
	assertSelectorProviders(t, reader, &reads, []manifest.NamedResource{current.Named()})

	ordinary := solverClosure(t, st, facts)
	ordinary.add(pending, admissionRole{needed: true, ordinary: true})
	assert.NoError(
		t,
		ordinary.walk(t.Context(), func(materializerDemand, manifest.NamedResource) bool { return false }),
	)
	pendingOwner := (&manifest.Kustomization{Name: pending.Name, Namespace: pending.Namespace}).Named()
	assert.Equal(t, ordinary.role(pendingOwner).needed, false)

	closure := solverClosure(t, st, facts)
	closure.context.Side, closure.context.SideKnown = side, true
	replaced := (&manifest.Kustomization{Name: "replaced", Namespace: "apps"}).Named()
	closure.replace = map[manifest.NamedResource]bool{replaced: true}
	unindexed := current.Named()
	unindexed.Name = "unindexed"
	production := facts.index.Records[unindexed].Productions[0]
	production.File = "unindexed.yaml"
	closure.generation = []store.Child{
		{
			Obj: &manifest.ResourceSetInputProvider{
				Name:      unindexed.Name,
				Namespace: unindexed.Namespace,
				Labels:    labels,
			},
			Productions: []manifest.Production{production},
		},
	}
	closure.captureIncoming()
	ref := manifest.Reference{
		Group: consumer.Group, Kind: manifest.KindResourceSetInputProvider, Namespace: consumer.Namespace,
		Selector: selector,
	}
	assert.NoError(t, closure.selectReferenceInputs(consumer, &ref, closure.materializers))
	//nolint:intrange // Owner demand extends the worklist during traversal.
	for cursor := 0; cursor < len(closure.queue); cursor++ {
		id := closure.queue[cursor]
		assert.NoError(t, closure.walkObject(t.Context(), id, func(materializerDemand, manifest.NamedResource) bool {
			return false
		}))
	}
	visits := make(map[manifest.NamedResource]int)
	for _, id := range closure.queue {
		visits[id]++
	}
	for _, provider := range []manifest.NamedResource{pending, projected} {
		owner := (&manifest.Kustomization{Name: provider.Name, Namespace: provider.Namespace}).Named()
		assert.Equal(t, visits[owner], 1)
	}
	var got []manifest.NamedResource
	for id := range closure.states {
		if closure.states[id].role.needed {
			got = append(got, id)
		}
	}
	slices.SortFunc(want, manifest.NamedResource.Compare)
	slices.SortFunc(got, manifest.NamedResource.Compare)
	assert.Diff(t, got, want)

	for _, provider := range providers {
		owner := &manifest.Kustomization{Name: provider.Name, Namespace: provider.Namespace}
		if !closure.role(owner.Named()).needed {
			continue
		}
		st.AddObject(owner)
		st.RecordEmitted(owner.Named(), &store.Emission{Complete: true, Children: []store.Child{{Obj: provider}}}, nil)
	}
	assert.Equal(t, reads.Valid(), false)

	var complete store.ReadSet
	complete.Init(st, consumer, nil)
	defer complete.Close()
	assertSelectorProviders(t, reader, &complete, []manifest.NamedResource{current.Named(), pending, projected})
}

func assertSelectorProviders(
	t *testing.T, reader *manifest.ResourceSet, reads *store.ReadSet, want []manifest.NamedResource,
) {
	t.Helper()
	inputs, err := resourceset.CollectProviders(reader, resourceset.StoreResolver(reads))
	assert.NoError(t, err)
	got := make([]manifest.NamedResource, 0, len(inputs))
	for i := range inputs {
		got = append(got, inputs[i].ID)
	}
	assert.Diff(t, got, want)
}

func TestAdmission_SelectorMembership(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, value         string
		known, match, named bool
	}{
		{name: "unknown default", value: "${ROLE:-selected}"},
		{name: "known empty", value: "absent", known: true},
		{name: "known match", value: "selected", known: true, match: true},
		{name: "named provider", known: true, match: true, named: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			provider := &manifest.ResourceSetInputProvider{
				Name:      "input",
				Namespace: "apps",
				Labels:    map[string]string{"role": "selected"},
			}
			reader := &manifest.ResourceSet{
				Name:      "reader",
				Namespace: "apps",
				InputsFrom: []fluxopv1.InputProviderReference{{
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"role": tc.value}},
				}},
			}
			if tc.named {
				reader.InputsFrom[0] = fluxopv1.InputProviderReference{Name: provider.Name}
			}
			owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
			st := store.New()
			for _, object := range []manifest.BaseManifest{reader, provider, owner} {
				st.AddObject(object)
			}
			facts := &solverFacts{
				index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					reader.Named(): {Parent: owner.Named(), Productions: []manifest.Production{{Owner: owner.Named()}}},
				}},
			}
			closure := solverClosure(t, st, facts)
			closure.generation = []store.Child{
				{Obj: reader, Productions: []manifest.Production{{Owner: owner.Named()}}},
			}
			closure.captureIncoming()
			closure.states[owner.Named()] = admissionState{
				role: admissionRole{needed: true, ordinary: true, selected: true, dirty: true},
			}
			closure.states[provider.Named()] = admissionState{role: admissionRole{needed: true, dirty: true}}
			var ref manifest.Reference
			for candidate := range manifest.References(reader, manifest.ReferenceRelations) {
				if candidate.Use == "inputsFrom" {
					ref = candidate
				}
			}
			inputs, known, err := closure.matchingInputs(&ref, false)
			assert.NoError(t, err)
			assert.Equal(t, known, tc.known)
			assert.Equal(t, len(inputs) != 0, tc.match)

			searches := 0
			assert.NoError(
				t,
				closure.walkReference(
					reader.Named(),
					&ref,
					func(materializerDemand, manifest.NamedResource) bool {
						searches++
						return false
					},
				),
			)
			wantSearches := 0
			if tc.known && !tc.named {
				wantSearches = 1
			}
			assert.Equal(t, searches, wantSearches)
			assert.Equal(t, closure.role(owner.Named()).needed, true)

			var seeds admissionSeeds
			links := 0
			seeds.scanReferences(&closure, reader.Named(), reader, func(from, to manifest.NamedResource, _ bool) {
				assert.Equal(t, from, provider.Named())
				assert.Equal(t, to, reader.Named())
				links++
			})
			assert.Equal(t, links != 0, tc.match)
			assert.Equal(t, len(seeds), 0)
			assert.Equal(t, closure.reverseInputRole(reader.Named(), admissionRole{}, true).dirty, tc.match)
			assert.NoError(t, closure.selectInputReader(provider.Named(), reader.Named(), false))
			assert.Equal(t, closure.role(reader.Named()).dirty, tc.match)
			assert.Equal(t, closure.productionRole(reader.Named(), admissionRole{}, true).dirty, true)
		})
	}
}

func TestAdmission_SelectorLabelEligibility(t *testing.T) {
	t.Parallel()
	typed := &manifest.ResourceSetInputProvider{Namespace: "apps", Name: "typed"}
	documentOnly := &manifest.RawObject{
		APIVersion: manifest.FluxOperatorDomain + "/v1",
		Kind:       manifest.KindResourceSetInputProvider,
		Namespace:  "apps",
		Name:       "document-only",
	}
	st := store.New()
	st.AddObject(typed)
	st.AddObject(documentOnly, map[string]any{
		"metadata": map[string]any{"labels": map[string]any{"role": "selected"}},
	})
	closure := solverClosure(t, st, &solverFacts{})
	scope := typed.Named()
	scope.Name = ""
	assert.Equal(t, len(st.ListObjects(scope.Group, scope.Kind)), 2)
	ref := manifest.Reference{NamedResource: scope, Selector: &metav1.LabelSelector{}}
	inputs, known, err := closure.matchingInputs(&ref, false)
	assert.NoError(t, err)
	assert.Equal(t, known, true)
	assert.Diff(t, inputs, []manifest.NamedResource{typed.Named()})
}

func TestAdmission_SelectorCompleteness(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		ref            manifest.Reference
		known, invalid bool
	}{
		{name: "unknown reference name", ref: manifest.Reference{Name: "${INPUT}", Namespace: "apps"}},
		{name: "unknown reference namespace", ref: manifest.Reference{Name: "provider", Namespace: "${NS}"}},
		{name: "unknown label key", ref: manifest.Reference{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"${KEY}": "x"}}}},
		{name: "unknown operator", ref: manifest.Reference{Selector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "role", Operator: "${OP}", Values: []string{"x"}}}}}},
		{name: "unknown expression key", ref: manifest.Reference{Selector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "${KEY}", Operator: "In", Values: []string{"x"}}}}}},
		{name: "unknown expression value", ref: manifest.Reference{Selector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "role", Operator: "NotIn", Values: []string{"${VALUE}"}}}}}},
		{name: "complete invalid", ref: manifest.Reference{Selector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "role", Operator: "invalid"}}}}, known: true, invalid: true},
		{name: "named precedence", ref: manifest.Reference{Name: "provider", Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"role": "${VALUE}"}}}, known: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			closure := solverClosure(t, st, &solverFacts{})
			inputs, known, err := closure.matchingInputs(&tc.ref, false)
			assert.Equal(t, known, tc.known)
			assert.Equal(t, err != nil, tc.invalid)
			if !tc.known {
				assert.Equal(t, len(inputs), 0)
			}
		})
	}
}

func TestSelection_PreparedProjection(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, builder string
		support       manifest.NamedResource
		authored      bool
	}{
		{name: "authored", support: manifest.BootstrapSourceID, authored: true},
		{name: "rendered", builder: "built", support: manifest.BootstrapSourceID},
		{name: "no source support"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			provider := &manifest.ResourceSetInputProvider{
				Name:      "provider",
				Namespace: "apps",
				Labels:    map[string]string{"role": "${ROLE}"},
			}
			reader := &manifest.ResourceSet{
				Name:      "reader",
				Namespace: "apps",
				InputsFrom: []fluxopv1.InputProviderReference{{
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"role": "${ROLE}"}},
				}},
			}
			authoredReferences := slices.Collect(manifest.References(reader, manifest.ReferenceRelations))
			inputIndex := slices.IndexFunc(authoredReferences, func(ref manifest.Reference) bool {
				return ref.Use == "inputsFrom"
			})
			assert.FatalIf(t, inputIndex < 0, "reader input reference is absent")
			resolved := authoredReferences[inputIndex].Clone()
			resolved.Selector.MatchLabels["role"] = "selected"
			providerCatalog, readerCatalog := *provider, *reader
			facts := &solverFacts{
				index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					reader.Named(): {Builder: tc.builder}, provider.Named(): {Builder: tc.builder},
				}},
				occurrences: map[manifest.NamedResource]OccurrenceFacts{
					reader.Named(): {
						Identity:     reader.Named(),
						Catalog:      &readerCatalog,
						CatalogKnown: true,
						Refs:         []manifest.Reference{resolved},
					},
					provider.Named(): {
						Identity:     provider.Named(),
						Catalog:      &providerCatalog,
						CatalogKnown: true,
						Labels:       map[string]string{"role": "selected"},
					},
				},
			}
			if tc.builder != "" {
				facts.candidates = map[manifest.NamedResource]store.Child{reader.Named(): {Obj: reader}}
			}
			closure := solverClosure(t, store.New(), facts)
			closure.children = map[manifest.NamedResource]store.Child{
				reader.Named(): {
					Obj:           reader,
					SourceSupport: tc.support,
				},
				provider.Named(): {Obj: provider, SourceSupport: tc.support},
			}
			refs := slices.DeleteFunc(
				slices.Collect(closure.references(reader.Named(), reader)),
				func(ref manifest.Reference) bool {
					return ref.Use != "inputsFrom"
				},
			)
			for _, ref := range refs {
				inputs, known, err := closure.matchingInputs(&ref, false)
				assert.NoError(t, err)
				assert.Equal(t, known, tc.authored)
				assert.Equal(t, slices.Contains(inputs, provider.Named()), tc.authored)
			}
			assert.Equal(t, len(refs), 1)
			if tc.builder != "" {
				closure.references(reader.Named(), nil)(func(ref manifest.Reference) bool {
					if ref.Use == "inputsFrom" {
						assert.Equal(t, ref.Selector.MatchLabels["role"], "${ROLE}")
					}
					return true
				})
			}
			assert.Equal(t, reader.InputsFrom[0].Selector.MatchLabels["role"], "${ROLE}")
			assert.Equal(t, provider.Labels["role"], "${ROLE}")
		})
	}
}
