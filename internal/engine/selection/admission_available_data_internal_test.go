package selection

import (
	"slices"
	"testing"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_AvailableInputDoesNotDemandMaterializers(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		available    bool
		missingKey   bool
		allowMissing bool
	}{{name: "missing"}, {name: "allowed missing", allowMissing: true}, {name: "available", available: true}, {name: "missing requested key", available: true, missingKey: true}, {name: "missing requested key with permission", available: true, missingKey: true, allowMissing: true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			input := &manifest.ConfigMap{Name: "settings", Data: map[string]any{"values.yaml": "{}"}}
			if tc.missingKey {
				input.Data = map[string]any{"sibling": "readable"}
			}
			consumer := &manifest.HelmRelease{
				Name:      "consumer",
				Namespace: "apps",
				ValuesFrom: []manifest.ValuesReference{{
					Kind: manifest.KindConfigMap,
					Name: input.Name,
				}},
			}
			st.AddObject(consumer)
			facts := &solverFacts{
				index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{}},
			}

			production := manifest.Production{Authored: input.Named(), Path: "settings.yaml", File: "settings.yaml"}
			record := manifest.DiscoveryRecord{Productions: []manifest.Production{production}}
			if tc.available {
				record.ReferenceData = []manifest.ReferenceData{{Production: production, OfflineData: input}}
			}
			facts.index.Records[input.Named()] = record
			c := solverClosure(t, st, facts)
			c.missing = &solverMissingPolicy{allowed: tc.allowMissing}
			c.add(consumer.Named(), admissionRole{needed: true})
			demands := 0
			assert.NoError(t, c.walk(t.Context(), func(demand materializerDemand, owner manifest.NamedResource) bool {
				demands++
				assert.Equal(t, demand.target, input.WithNamespace(consumer.Namespace).Named())
				assert.Equal(t, owner, consumer.Named())
				assert.Equal(t, demand.required, !tc.allowMissing || tc.missingKey)
				return false
			}))
			want := 1
			if tc.available {
				want = 0
			}
			assert.Equal(t, demands, want)
		})
	}
}

func TestAdmission_MaterializersSkipAvailableData(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		available    bool
		pendingOwner bool
	}{
		{name: "missing"},
		{name: "available", available: true},
		{name: "pending consumer owner", pendingOwner: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			input := &manifest.ConfigMap{Name: "settings", Namespace: "apps"}
			if tc.available {
				st.AddDeclaration(store.Declaration{Obj: input, Role: store.SuppliedDeclaration})
			}
			consumer := (&manifest.HelmRelease{Name: "consumer", Namespace: "apps"}).Named()
			producer := &manifest.HelmRelease{Name: "producer", Namespace: "apps"}
			facts := &solverFacts{
				index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{}},
			}

			policy := producer.EmissionPolicy()
			occurrence := OccurrenceFacts{
				Policy: &policy, Identity: producer.Named(), Authored: producer.Named(), Object: producer,
				Catalog: producer, Located: true, CatalogKnown: true, Uncertain: true, NeedsCandidates: true,
			}
			facts.index.Records[producer.Named()] = manifest.DiscoveryRecord{}
			facts.occurrences = map[manifest.NamedResource]OccurrenceFacts{producer.Named(): occurrence}
			facts.producers = map[manifest.BaseManifest]ProducerFacts{
				producer: {Declaration: producer, Occurrence: occurrence},
			}
			facts.roots = map[manifest.NamedResource]RootEvidence{producer.Named(): {
				Identity: producer.Named(), Scope: RootScopeFacts{Candidate: true, NamespaceEligible: true},
			}}
			c := solverClosure(t, st, facts)
			counted := &countedProductions{Store: st, id: producer.Named()}
			c.objects = counted
			if tc.pendingOwner {
				owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
				st.AddObject(owner)
				facts.index.Records[consumer] = manifest.DiscoveryRecord{Parent: owner.Named()}
				c.add(owner.Named(), admissionRole{needed: true})
			}
			pending := c.materializers(
				materializerDemand{target: input.Named(), required: true},
				consumer,
			)
			assert.Equal(t, pending, !tc.available)
			assert.Equal(t, c.role(producer.Named()).needed, !tc.available && !tc.pendingOwner)
			if tc.pendingOwner {
				assert.Equal(t, counted.stored, 0)
			}
		})
	}
}

func TestAdmission_ResolvedInputDoesNotCaptureProducerSettlement(t *testing.T) {
	t.Parallel()
	for _, indexed := range []bool{false, true} {
		name := "present"
		if indexed {
			name = "indexed"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			producer := &manifest.Kustomization{Name: "producer", Namespace: "apps"}
			st.AddObject(producer)
			input := &manifest.ConfigMap{Name: "settings", Namespace: "apps"}
			children := []store.Child{{Obj: input}}
			st.RecordEmitted(producer.Named(), &store.Emission{Children: children}, nil)
			facts := &solverFacts{
				index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{}},
			}
			if indexed {
				facts.index.Records[input.Named()] = manifest.DiscoveryRecord{
					Productions: []manifest.Production{{Owner: producer.Named()}},
				}
			}
			consumer := (&manifest.HelmRelease{Name: "consumer", Namespace: "apps"}).Named()
			var reads store.ReadSet
			reads.Init(st, consumer, nil)
			defer reads.Close()
			c := solverClosure(t, st, facts)
			c.objects = &reads
			c.materializeReferenceInput(consumer, new(manifest.Reference{
				NamedResource: input.Named(), Key: "values.yaml", Use: "valuesFrom",
			}), false, func(materializerDemand, manifest.NamedResource) bool {
				t.Fatal("resolved input demanded a materializer")
				return false
			})
			st.RecordEmitted(producer.Named(), &store.Emission{Children: children, Complete: true}, nil)
			assert.Equal(t, reads.Valid(), true)
		})
	}
}

func TestAdmission_IndexedNativeMaterializerSource(t *testing.T) {
	t.Parallel()
	generator := "package/nested/kustomization.yaml"
	for _, tc := range []struct {
		name   string
		source string
		file   string
		want   bool
	}{
		{name: "matching source", source: "/checkout", file: generator, want: true},
		{name: "different source", source: "/other", file: generator},
		{name: "unrecorded generator", source: "/checkout", file: "package/settings.yaml"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{LocalPath: tc.source})
			consumer := (&manifest.HelmRelease{Name: "consumer", Namespace: "apps"}).Named()
			target := (&manifest.ConfigMap{Name: "settings", Namespace: "apps"}).Named()
			candidate := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "package", manifest.NamedResource{})
			facts := &solverFacts{
				store: st,
				context: SourceContext{
					Root:  "/checkout",
					Roots: []NativeRootFacts{{Path: "package", GeneratorFiles: []string{generator}}},
				},
				occurrences: map[manifest.NamedResource]OccurrenceFacts{
					consumer: {CatalogKnown: true, Declaration: OccurrenceID{Source: "/checkout"}},
				},
				index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					target: {
						File: tc.file,
						Productions: []manifest.Production{{
							Source: manifest.BootstrapSourceID,
							File:   tc.file,
						}},
					},
				}},
			}
			c := solverClosure(t, st, facts)
			c.context = facts.context
			ref := &manifest.Reference{NamedResource: target, Content: true}
			var pending bool
			materialize := func(demand materializerDemand, owner manifest.NamedResource) bool {
				pending = c.materializers(demand, owner)
				return pending
			}
			c.materializeReferenceInput(consumer, ref, false, materialize)
			assert.Equal(t, pending, tc.want)
			assert.Equal(t, c.role(candidate.Named()).needed, tc.want)
		})
	}
}

func TestAdmission_MaterializerTargetLifetime(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                 string
		output, complete     bool
		nonmatching, unknown bool
		foreignNamespace     bool
		foreignSource        bool
		want, pending        bool
	}{
		{name: "indexed", want: true, pending: true},
		{name: "partial", output: true, want: true, pending: true},
		{name: "complete", output: true, complete: true, want: true},
		{name: "complete nonmatching", output: true, complete: true, nonmatching: true},
		{name: "unknown name", unknown: true},
		{name: "other namespace", foreignNamespace: true},
		{name: "other source", foreignSource: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			producer := &manifest.HelmRelease{Name: "producer", Namespace: "apps"}
			st.AddObject(producer)
			input := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "apps", Name: "shared"}
			root := t.TempDir()
			occurrence := applicationOccurrence(producer, root)
			target := input
			if tc.unknown {
				target.Name = "${BUCKET}"
			}
			if tc.foreignNamespace {
				target.Namespace = "other"
			}
			if tc.foreignSource {
				occurrence.Declaration.Source = t.TempDir()
			}
			occurrence.Targets = []manifest.ProducerTarget{{NamedResource: target}}
			occurrence.AuthoredTargets = occurrence.Targets
			facts := &solverFacts{
				store: st,
				index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					producer.Named(): {File: "producer.yaml"},
				}},
				occurrences: map[manifest.NamedResource]OccurrenceFacts{producer.Named(): occurrence},
			}
			if tc.output {
				child := &manifest.RawObject{
					APIVersion: corev1.SchemeGroupVersion.String(),
					Kind:       manifest.KindSecret,
					Name:       input.Name,
					Namespace:  input.Namespace,
				}
				if tc.nonmatching {
					child.Name = "other"
				}
				st.RecordEmitted(
					producer.Named(),
					&store.Emission{Children: []store.Child{{Obj: child}}, Complete: tc.complete},
					nil,
				)
				st.UpdateStatus(producer.Named(), store.StatusInfo{Status: store.StatusReady})
			}
			closure := solverClosure(t, st, facts)
			pending := closure.materializers(materializerDemand{target: input, source: root, required: true},
				manifest.NamedResource{Kind: manifest.KindKustomization, Name: "consumer", Namespace: "apps"})
			assert.Equal(t, pending, tc.pending)
			assert.Equal(t, closure.role(producer.Named()).needed, tc.want)
			assert.Equal(t, closure.role(producer.Named()).selected, false)
		})
	}
}

func TestAdmission_PreparedOrdinaryDeclaration(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		object manifest.BaseManifest
		admit  bool
	}{
		{name: "runnable producer", object: &manifest.RawObject{APIVersion: watcherv1.GroupVersion.String(), Kind: watcherv1.ArtifactGeneratorKind, Name: "prepared", Namespace: "apps"}, admit: true},
		{name: "unavailable secret", object: &manifest.Secret{Name: "prepared", Namespace: "apps"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			parent := &manifest.Kustomization{Name: "parent", Namespace: "apps", Path: "factory"}
			st.AddObject(parent)
			id := tc.object.Named()
			child := store.Child{Obj: tc.object}
			facts := &solverFacts{
				store: st,
				index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					id: {Builder: "factory/kustomization.yaml", BuilderOwner: parent.Named(), Parent: parent.Named()},
				}},
				candidates: map[manifest.NamedResource]store.Child{id: child},
				roots: map[manifest.NamedResource]RootEvidence{
					id: {BuiltCurrent: true, BuiltChild: child},
				},
			}
			session, err := New(st, facts, Request{Changed: true})
			assert.NoError(t, err)
			var required store.ReadSet
			required.Init(st, (&manifest.Kustomization{Name: "consumer", Namespace: "apps"}).Named(), nil)
			defer required.Retire()
			required.RequireData(id)
			proposal, err := prepareSolver(t.Context(), t, session, PrepareRequest{Reads: &required})
			assert.NoError(t, err)
			defer proposal.Retire()
			assert.Equal(t, slices.Contains(proposal.Needed, id), true)
			assert.Equal(t, slices.Contains(proposal.Ordinary, id), true)
			assert.Equal(
				t,
				slices.ContainsFunc(
					proposal.Objects,
					func(object store.Child) bool { return object.Obj.Named() == id },
				),
				tc.admit,
			)
			assert.Equal(t, st.GetDeclaration(id), manifest.BaseManifest(nil))
		})
	}
}

//nolint:paralleltest,tparallel // Subtests MUST share one sequence of producer publications.
func TestAdmission_IndexedMaterializerTargetWithdrawal(t *testing.T) {
	t.Parallel()
	st := store.New()
	owner := &manifest.Kustomization{Name: "builder", Namespace: "apps", Path: "./apps"}
	child := &manifest.Kustomization{Name: "child", Namespace: "apps"}
	st.AddObject(owner)
	id := child.Named()
	index := manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		id: {Productions: []manifest.Production{{Owner: owner.Named()}}},
	}}
	st.SetDiscoveryIndex(&index)
	source := manifest.BootstrapSourceID
	st.SetArtifact(source, &store.SourceArtifact{Content: "before"})
	facts := &solverFacts{store: st, index: index}
	demand := materializerDemand{target: id, ordering: true}
	occurrence := OccurrenceFacts{Catalog: owner}
	for _, tc := range []struct {
		name   string
		output *store.Emission
		want   bool
		stale  bool
	}{
		{name: "indexed claim", want: true},
		{name: "incomplete inventory", output: &store.Emission{}, want: true},
		{name: "complete inventory", output: &store.Emission{Complete: true, Children: []store.Child{{Obj: child}}}, want: true},
		{name: "authoritative omission", output: &store.Emission{Complete: true}},
		{name: "retired omission", output: &store.Emission{Complete: true}, stale: true, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.output != nil {
				var reads store.ReadSet
				reads.Init(st, owner.Named(), nil)
				t.Cleanup(reads.Retire)
				reads.GetArtifact(source, store.ArtifactContent)
				reads.Bind(tc.output)
				st.RecordEmitted(owner.Named(), tc.output, nil)
				st.UpdateStatus(owner.Named(), store.StatusInfo{Status: store.StatusReady})
				if tc.stale {
					st.SetArtifact(source, &store.SourceArtifact{Content: "after"})
					assert.Equal(t, reads.Valid(), false)
				}
			}
			closure := solverClosure(t, st, facts)
			closure.session.request.Changed = true
			assert.Equal(t, closure.materializerTargetsMatch(owner.Named(), &occurrence, &demand), tc.want)
			assert.Equal(t, closure.materializerOutputMatches(owner.Named(), id).include, tc.want)
		})
	}
}
