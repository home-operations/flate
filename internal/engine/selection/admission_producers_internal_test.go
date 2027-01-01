package selection

import (
	"cmp"
	"context"
	"slices"
	"testing"
	"testing/fstest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_ProducerFrontierRequiresCurrentRelation(t *testing.T) {
	t.Parallel()
	for _, route := range []string{"pending", "declaration", "dependent", "built", "renamed producer", "withdrawn", "renamed consumer", "available"} {
		t.Run(route, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			raw := &manifest.Kustomization{Name: "factory", Namespace: "apps", Path: "raw"}
			current := raw.Clone()
			current.Path = "transformed"
			consumer := (&manifest.HelmRelease{Name: "application", Namespace: "apps"}).Named()
			production := manifest.Production{Owner: raw.Named(), Source: manifest.BootstrapSourceID}
			parent := &manifest.Kustomization{Name: "parent", Namespace: "apps"}
			facts := &solverFacts{store: st, index: manifest.DiscoveryIndex{
				Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					consumer: {Productions: []manifest.Production{production}},
				},
			}, occurrences: map[manifest.NamedResource]OccurrenceFacts{raw.Named(): {Object: raw, Catalog: raw}}}
			session, err := New(st, facts, Request{Changed: true})
			assert.NoError(t, err)
			preparation := &Preparation{closure: admissionClosure{session: session, facts: facts}}
			defer preparation.Retire()
			previous := &Admission{preparation: preparation}
			closure := admissionClosure{session: session, facts: facts, proposal: previous, objects: st}
			closure.requestProducer(consumer, &production)
			assert.Equal(t, len(slices.Collect(previous.Demands())), 0)
			accepted := previous.result()
			previous.Retire()

			want := false
			switch route {
			case "declaration":
				st.AddObject(current)
				want = true
			case "dependent":
				st.AddObject(current)
				facts.index.Records[raw.Named()] = manifest.DiscoveryRecord{
					Path: "/checkout/factory.yaml", File: "factory.yaml", Authored: raw.Named(), Parent: parent.Named(),
				}
			case "built":
				facts.index.Records[raw.Named()] = manifest.DiscoveryRecord{Builder: "native"}
				facts.roots = map[manifest.NamedResource]RootEvidence{raw.Named(): {
					BuiltCurrent: true, BuiltChild: store.Child{Obj: current},
				}}
				want = true
			case "renamed producer":
				current.Name = "transformed-factory"
				st.AddObject(current)
			case "withdrawn":
				st.AddObject(current)
				facts.index.Records[consumer] = manifest.DiscoveryRecord{}
			case "renamed consumer":
				st.AddObject(current)
				replacement := consumer
				replacement.Name = "transformed-application"
				facts.index.Records[replacement] = facts.index.Records[consumer]
				delete(facts.index.Records, consumer)
			case "available":
				st.AddObject(current)
				st.AddObject(&manifest.HelmRelease{Name: consumer.Name, Namespace: consumer.Namespace})
			}
			request := PrepareRequest{Preparation: &preparation}
			proposal, err := session.RefreshProducers(t.Context(), &accepted, request)
			assert.NoError(t, err)
			demands := slices.Collect(proposal.Demands())
			assert.Equal(t, len(demands) != 0, want)
			if want {
				assert.Equal(t, len(demands), 1)
				assert.Equal(t, demands[0].Identity, current.Named())
				assert.Equal(t, demands[0].Witness == current, true)
				assert.Equal(t, demands[0].Reads.Valid(), true)
			}
			frontierResult := proposal.result()
			snapshot := session.Snapshot()
			_, committed, err := session.publishProposal(t.Context(), proposal, Execution)
			assert.NoError(t, err)
			assert.Equal(t, committed, false)
			assert.Equal(t, session.Snapshot() == snapshot, true)
			if route == "dependent" {
				st.AddObject(parent)
				st.RecordEmitted(parent.Named(), &store.Emission{
					Complete: true, Children: []store.Child{{Obj: current}},
				}, nil)
				assert.Equal(t, st.GetDeclaration(current.Named()) == current, true)
			}
			next, err := session.RefreshProducers(t.Context(), &frontierResult, request)
			assert.NoError(t, err)
			if route == "dependent" {
				available := slices.Collect(next.Demands())
				assert.FatalIf(t, len(available) != 1, "got %d producer demands, want 1", len(available))
				assert.Equal(t, available[0].Identity, current.Named())
				assert.Equal(t, available[0].Witness == current, true)
			}
			next.Retire()
			if route == "declaration" {
				assert.Equal(t, demands[0].Reads.Valid(), true)
				replacement := current.Clone()
				replacement.Path = "replaced"
				st.AddObject(replacement)
				assert.Equal(t, demands[0].Reads.Valid(), false)
			}
		})
	}
}

func TestAdmission_ProducerFrontierLineage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, beforePath, beforeFile, afterPath, afterFile string
		sourceName, declarationName                        string
		authored                                           manifest.NamedResource
		declaration, runnable, sourceTarget                bool
		want                                               bool
	}{
		{name: "resolved path", beforeFile: "child.yaml", afterPath: "/source/child.yaml", afterFile: "child.yaml", want: true},
		{name: "diff coordinate", beforePath: "/source/child.yaml", beforeFile: "../fetched/child.yaml", afterPath: "/source/child.yaml", afterFile: "child.yaml", want: true},
		{name: "rebound path", beforePath: "/source/child.yaml", beforeFile: "child.yaml", afterPath: "/replacement/child.yaml", afterFile: "child.yaml"},
		{name: "foreign source", sourceName: "replacement"},
		{name: "foreign source with runnable declaration", sourceName: "replacement", runnable: true},
		{name: "foreign authored with runnable declaration", authored: testutil.KustomizationID("apps", "factory"), runnable: true},
		{name: "replaced declaration", runnable: true, declarationName: "replacement"},
		{name: "raw source file", sourceTarget: true, beforePath: "/source/artifact.yaml", afterPath: "/source/artifact.yaml", beforeFile: "artifact.yaml", afterFile: "artifact.yaml"},
		{name: "nonlocal runnable declaration", runnable: true, beforePath: "/source/generator.yaml", afterPath: "/source/generator.yaml", beforeFile: "generator.yaml", afterFile: "../outside/generator.yaml"},
		{name: "foreign authored", authored: testutil.KustomizationID("apps", "factory")},
		{name: "nonlocal", beforePath: "/source/child.yaml", beforeFile: "child.yaml", afterPath: "/source/child.yaml", afterFile: "../outside/child.yaml", declaration: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			owner := &manifest.Kustomization{Name: "factory", Namespace: "apps"}
			st.AddObject(owner)
			consumer := (&manifest.HelmRelease{Name: "application", Namespace: "apps"}).Named()
			if tc.sourceTarget {
				consumer = (&manifest.ExternalArtifact{Name: "application", Namespace: "apps"}).Named()
			}
			generator := &manifest.RawObject{
				APIVersion: watcherv1.GroupVersion.String(),
				Kind:       watcherv1.ArtifactGeneratorKind,
				Name:       "generator",
				Namespace:  "apps",
			}
			if tc.runnable {
				st.AddObject(generator)
			}
			production := manifest.Production{
				Owner: owner.Named(), Source: manifest.BootstrapSourceID, Path: tc.beforePath, File: tc.beforeFile,
			}
			if tc.declaration {
				production.Declaration = consumer
			}
			if tc.runnable {
				production.Declaration = generator.Named()
			}
			current := production
			current.Path, current.File = tc.afterPath, tc.afterFile
			current.Declaration.Name = cmp.Or(tc.declarationName, current.Declaration.Name)
			current.Source.Name = cmp.Or(tc.sourceName, current.Source.Name)
			current.Authored = tc.authored
			facts := &solverFacts{store: st, index: manifest.DiscoveryIndex{
				Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					consumer: {Productions: []manifest.Production{current}},
				},
			}}
			session, err := New(st, facts, Request{Changed: true})
			assert.NoError(t, err)
			preparation := &Preparation{closure: admissionClosure{session: session, facts: facts}}
			defer preparation.Retire()
			previous := &Admission{preparation: preparation}
			closure := admissionClosure{session: session, facts: facts, proposal: previous, objects: st}
			closure.requestProducer(consumer, &production)
			accepted := previous.result()
			previous.Retire()
			proposal, err := session.RefreshProducers(t.Context(), &accepted, PrepareRequest{Preparation: &preparation})
			assert.NoError(t, err)
			defer proposal.Retire()
			assert.Equal(t, len(slices.Collect(proposal.Demands())) != 0, tc.want)
			if tc.runnable {
				assert.Equal(t, slices.Contains(proposal.Needed, generator.Named()), false)
				assert.Equal(t, slices.Contains(slices.Collect(proposal.reads.Inputs()), generator.Named()), false)
			}
		})
	}
}

func TestAdmission_ProducerFrontierPreparation(t *testing.T) {
	t.Parallel()
	for _, route := range []string{"foreign session", "foreign logical owner", "nil previous"} {
		t.Run(route, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			facts := &solverFacts{store: st}
			session, err := New(st, facts, Request{Changed: true})
			assert.NoError(t, err)
			preparation := &Preparation{closure: admissionClosure{session: session, facts: facts}}
			defer preparation.Retire()
			previous := &Admission{preparation: preparation}
			closure := admissionClosure{session: session, facts: facts, proposal: previous, objects: st}
			owner := (&manifest.Kustomization{Name: "factory", Namespace: "apps"}).Named()
			consumer := (&manifest.HelmRelease{Name: "application", Namespace: "apps"}).Named()
			closure.requestProducer(consumer, &manifest.Production{Owner: owner})
			accepted := previous.result()
			previous.Retire()
			request := PrepareRequest{Preparation: &preparation}
			acceptedResult := &accepted
			caller := session
			switch route {
			case "foreign session":
				foreign, foreignErr := New(st, facts, Request{Changed: true})
				assert.NoError(t, foreignErr)
				caller = foreign
			case "foreign logical owner":
				foreign := &Preparation{closure: admissionClosure{session: session, facts: facts}}
				defer foreign.Retire()
				request.Preparation = &foreign
			case "nil previous":
				acceptedResult = nil
			}
			proposal, err := caller.RefreshProducers(t.Context(), acceptedResult, request)
			assert.Equal(t, err != nil, true)
			assert.Equal(t, proposal == nil, true)
		})
	}
}

func TestAdmission_ProducerFrontierEmptyStages(t *testing.T) {
	t.Parallel()
	session := newSolverSession(t, store.New(), nil, Request{Changed: true})
	var preparation *Preparation
	defer func() { preparation.Retire() }()
	request := PrepareRequest{Preparation: &preparation}
	initial, err := session.prepareTest(t.Context(), request)
	assert.NoError(t, err)
	initialResult := initial.result()
	initial.Retire()
	assert.Equal(t, len(initial.producers), 0)
	late := &Admission{preparation: preparation}
	closure := admissionClosure{session: session, facts: session.facts, proposal: late}
	owner := (&manifest.Kustomization{Name: "factory", Namespace: "apps"}).Named()
	consumer := (&manifest.HelmRelease{Name: "application", Namespace: "apps"}).Named()
	closure.requestProducer(consumer, &manifest.Production{Owner: owner})
	late.Retire()
	assert.Equal(t, preparation.producerOwner != nil, true)
	frontier, err := session.RefreshProducers(t.Context(), &initialResult, request)
	assert.NoError(t, err)
	assert.Equal(t, len(slices.Collect(frontier.Demands())), 0)
	frontier.Retire()

	current, err := session.prepareTest(t.Context(), request)
	assert.NoError(t, err)
	assert.Equal(t, len(current.producers), 0)
	assert.Equal(t, current.producerOwner == preparation.producerOwner, true)
	currentResult := current.result()
	current.Retire()
	frontier, err = session.RefreshProducers(t.Context(), &currentResult, request)
	assert.NoError(t, err)
	assert.Equal(t, len(slices.Collect(frontier.Demands())), 0)
	frontier.Retire()
}

type frontierDerivationFacts struct {
	*solverFacts

	afterDerivation func()
}

func (f *frontierDerivationFacts) SourceFacts(id manifest.NamedResource, reads *store.ReadSet) SourceFacts {
	facts := f.solverFacts.SourceFacts(id, reads)
	if facts.Derived && f.afterDerivation != nil {
		f.afterDerivation()
	}
	return facts
}

func TestAdmission_ProducerFrontierSourceDerivation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		warm, canceled bool
	}{
		{name: "cold"}, {name: "warm", warm: true}, {name: "canceled", canceled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			st := store.New()
			changes := detectChanges(t, nil, nil)
			facts := &frontierDerivationFacts{solverFacts: &solverFacts{store: st, changes: changes}}
			session, err := New(st, facts, Request{Changed: true})
			assert.NoError(t, err)
			if tc.warm {
				var reads store.ReadSet
				reads.Init(st, manifest.NamedResource{}, nil)
				facts.SourceFacts(manifest.BootstrapSourceID, &reads)
				reads.Close()
			}
			if tc.canceled {
				facts.afterDerivation = cancel
			}
			var work manifest.WorkRecorder
			st.SetWorkTree(manifest.TreeID{}, work.Scope())
			preparation := &Preparation{closure: admissionClosure{session: session, facts: facts}}
			defer preparation.Retire()
			previous := &Admission{preparation: preparation}
			closure := admissionClosure{session: session, facts: facts, proposal: previous}
			owner := (&manifest.Kustomization{Name: "factory", Namespace: "apps"}).Named()
			consumer := (&manifest.HelmRelease{Name: "application", Namespace: "apps"}).Named()
			closure.requestProducer(consumer, &manifest.Production{Owner: owner})
			if tc.canceled {
				owner.Name = "next-factory"
				closure.requestProducer(consumer, &manifest.Production{Owner: owner})
			}
			accepted := previous.result()
			previous.Retire()
			snapshot := session.Snapshot()
			proposal, err := session.RefreshProducers(ctx, &accepted, PrepareRequest{
				Preparation: &preparation, Changes: changes,
			})
			want := manifest.WorkCounts{}
			if tc.canceled {
				assert.Equal(t, err, context.Canceled)
				assert.Equal(t, proposal == nil, true)
				want.Attempts, want.Failures, want.OwnerPrepares = 1, 1, 1
			} else {
				assert.NoError(t, err)
				defer proposal.Retire()
				assert.Equal(t, len(slices.Collect(proposal.Demands())), 0)
				if !tc.warm {
					want.Attempts, want.Completed, want.OwnerPrepares = 1, 1, 1
				}
			}
			assert.Equal(t, session.Snapshot() == snapshot, true)
			assert.Diff(t, work.Scope().Admission().Counts, want)
		})
	}
}

func TestAdmission_ProjectedProductionLifetime(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, namespace  string
		output, complete bool
		nonmatching      bool
		foreignNamespace bool
		want             bool
	}{
		{name: "indexed", want: true},
		{name: "partial", output: true, want: true},
		{name: "partial exact namespace", namespace: "apps", output: true, want: true},
		{name: "complete", output: true, complete: true, want: true},
		{name: "complete nonmatching", output: true, complete: true, nonmatching: true},
		{name: "foreign namespace", foreignNamespace: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			producer := &manifest.Kustomization{Name: "producer", Namespace: "apps", TargetNamespace: "apps"}
			if tc.foreignNamespace {
				producer.TargetNamespace = "other"
			}
			st.AddObject(producer)
			authored := &manifest.OCIRepository{Name: "shared", Namespace: tc.namespace}
			target := authored.WithNamespace("apps").Named()
			production := manifest.Production{
				Owner: producer.Named(), Source: manifest.BootstrapSourceID,
				Authored: authored.Named(), File: "source.yaml",
			}
			occurrence := applicationOccurrence(authored, t.TempDir())
			occurrence.Identity = target
			facts := &solverFacts{
				store: st,
				index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					producer.Named(): {Path: "producer.yaml", File: "producer.yaml"},
					authored.Named(): {
						Path: "source.yaml", File: "source.yaml", Authored: authored.Named(),
						Productions: []manifest.Production{production},
					},
				}},
				occurrences: map[manifest.NamedResource]OccurrenceFacts{target: occurrence},
			}
			if tc.output {
				var children []store.Child
				if tc.complete && !tc.nonmatching {
					children = []store.Child{{Obj: authored.WithNamespace(target.Namespace)}}
				}
				st.RecordEmitted(producer.Named(), &store.Emission{Children: children, Complete: tc.complete}, nil)
				st.UpdateStatus(producer.Named(), store.StatusInfo{Status: store.StatusReady})
			}
			closure := solverClosure(t, st, facts)
			assert.Equal(t, slices.ContainsFunc(closure.productions(target), func(p manifest.Production) bool {
				return p.Owner == producer.Named()
			}), tc.want)
		})
	}
}

func TestAdmission_ChangedSourceProducerWithoutOutputEvidence(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		changed, render bool
	}{
		{name: "changed producer", changed: true},
		{name: "unchanged producer"},
		{name: "changed chart release", changed: true, render: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			id := manifest.NamedResource{
				Group: manifest.SourceExtensionsDomain, Kind: manifest.KindArtifactGenerator,
				Name: "generator", Namespace: "apps",
			}
			if tc.render {
				id = testutil.HelmReleaseID("apps", "generator")
			}
			source := manifest.NamedResource{
				Group: manifest.SourceDomain, Kind: manifest.KindOCIRepository,
				Name: "chart", Namespace: "apps",
			}
			facts := &solverFacts{store: st, occurrences: map[manifest.NamedResource]OccurrenceFacts{
				id: {
					Identity:        id,
					NeedsCandidates: !tc.render,
					Targets:         []manifest.ProducerTarget{{NamedResource: source}},
				},
			}}
			c := solverClosure(t, st, facts)
			preparation := &Preparation{}
			defer preparation.Retire()
			c.proposal.preparation = preparation
			c.proposal.Request.construction = true
			c.identities = []admissionIdentity{{id: id}}
			c.states[id] = admissionState{listed: true, changed: tc.changed, affectedKnown: true}

			c.demandPendingSources(nil)

			var want []Demand
			if tc.changed && !tc.render {
				want = []Demand{{Identity: id, Materialize: true}}
			}
			assert.Diff(t, c.proposal.demands, want)
		})
	}
}

func TestAdmission_ProducerFrontierGeneratedSource(t *testing.T) {
	t.Parallel()
	t.Run("comparison eligibility", testGeneratedSourceMaterializerEligibility)
	for _, tc := range []struct {
		name                string
		physical, producers bool
		demands             int
	}{
		{name: "index-only", physical: true, producers: true, demands: 1},
		{name: "unpublished declaration", physical: true, producers: true, demands: 1},
		{name: "completed parent", producers: true},
		{name: "partial parent", producers: true},
		{name: "declaration without content", producers: true},
		{name: "metadata without files", producers: true},
		{name: "available"},
		{name: "failed generator"},
		{name: "withdrawn"},
		{name: "replacement", producers: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			parent := &manifest.Kustomization{Name: "parent", Namespace: "apps", Path: "factory"}
			generator := &manifest.RawObject{
				APIVersion: watcherv1.GroupVersion.String(),
				Kind:       watcherv1.ArtifactGeneratorKind,
				Name:       "generator",
				Namespace:  "apps",
			}
			target := (&manifest.ExternalArtifact{Name: "bundle", Namespace: "apps"}).Named()
			st.AddObject(parent)
			production := manifest.Production{
				Owner:       parent.Named(),
				Declaration: generator.Named(),
				Authored:    generator.Named(),
				Source:      manifest.BootstrapSourceID,
				Path:        "/source/factory/generator.yaml",
				File:        "factory/generator.yaml",
			}
			facts := &solverFacts{
				store: st,
				index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					target: {Productions: []manifest.Production{production}},
					generator.Named(): {
						Path:        production.Path,
						File:        production.File,
						Declaration: generator,
						Parent:      parent.Named(),
					},
				}},
			}
			session, err := New(st, facts, Request{Changed: true})
			assert.NoError(t, err)
			preparation := &Preparation{closure: admissionClosure{session: session, facts: facts}}
			defer preparation.Retire()
			previous := &Admission{preparation: preparation}
			closure := admissionClosure{session: session, facts: facts, proposal: previous, objects: st}
			closure.requestProducer(target, &production)
			accepted := previous.result()
			previous.Retire()
			assert.Equal(t, st.GetDeclaration(generator.Named()), manifest.BaseManifest(nil))
			assert.Equal(t, production.Materializer(target), parent.Named())
			if tc.name == "unpublished declaration" {
				record := facts.index.Records[generator.Named()]
				record.BuilderOwner, record.Builder = parent.Named(), "factory/kustomization.yaml"
				record.Authored = generator.Named()
				record.Authored.Namespace = ""
				record.Productions = []manifest.Production{{Owner: parent.Named(), Source: manifest.BootstrapSourceID}}
				facts.index.Records[generator.Named()] = record
				st.SetDiscoveryIndex(&facts.index)
				st.AddObject(generator)
				assert.Equal(t, st.GetObject(generator.Named()), manifest.BaseManifest(generator))
				assert.Equal(t, st.GetDeclaration(generator.Named()), manifest.BaseManifest(nil))
			}
			if !tc.physical {
				st.RecordEmitted(
					parent.Named(),
					&store.Emission{
						Complete:    tc.name != "partial parent",
						Fingerprint: "initial",
						Children:    []store.Child{{Obj: generator, Generated: true}},
					},
					nil,
				)
			}
			switch tc.name {
			case "declaration without content":
				st.AddObject(&manifest.ExternalArtifact{Name: target.Name, Namespace: target.Namespace})
			case "metadata without files":
				st.SetArtifact(target, &store.SourceArtifact{Content: "metadata"})
			case "available":
				st.SetArtifact(target, &store.SourceArtifact{Content: "content", FS: fstest.MapFS{}})
			case "failed generator":
				st.UpdateStatus(generator.Named(), store.StatusInfo{Status: store.StatusFailed})
			case "withdrawn":
				facts.index.Records[target] = manifest.DiscoveryRecord{}
			}
			proposal, err := session.RefreshProducers(t.Context(), &accepted, PrepareRequest{Preparation: &preparation})
			assert.NoError(t, err)
			defer proposal.Retire()
			demands := slices.Collect(proposal.Demands())
			assert.Equal(t, len(demands), tc.demands)
			for _, demand := range demands {
				assert.Equal(t, demand.Identity, parent.Named())
				assert.Equal(t, manifest.KindOf(demand.Witness).Structural, true)
			}
			assert.Equal(t, len(proposal.Needed), 0)
			assert.Equal(t, len(proposal.Ordinary), 0)
			assert.Equal(t, len(proposal.producers) != 0, tc.producers)
			if tc.name == "declaration without content" {
				var required store.ReadSet
				required.Init(st, manifest.NamedResource{}, nil)
				defer required.Retire()
				required.Require(manifest.DependencyRef{NamedResource: target, Artifact: true})
				var publication *Preparation
				defer func() { publication.Retire() }()
				ordinary, ordinaryErr := session.prepareTest(
					t.Context(),
					PrepareRequest{Reads: &required, Preparation: &publication},
				)
				assert.NoError(t, ordinaryErr)
				defer ordinary.Retire()
				assert.Equal(t, slices.ContainsFunc(ordinary.producers, func(obligation producerObligation) bool {
					return obligation.consumer == target && obligation.production == production
				}), true)
			}
			captured := proposal.reads
			snapshot := session.Snapshot()
			_, committed, err := session.publishProposal(t.Context(), proposal, Execution)
			assert.NoError(t, err)
			assert.Equal(t, committed, false)
			assert.Equal(t, session.Snapshot() == snapshot, true)
			if tc.name == "replacement" {
				replacement := *generator
				replacement.Spec = map[string]any{
					"sources": []any{map[string]any{"kind": sourcev1.GitRepositoryKind, "name": "replacement"}},
				}
				st.RecordEmitted(
					parent.Named(),
					&store.Emission{
						Complete:    true,
						Fingerprint: "replacement",
						Children:    []store.Child{{Obj: &replacement, Generated: true}},
					},
					nil,
				)
				assert.Equal(t, st.GetObject(generator.Named()) == &replacement, true)
				assert.Equal(t, captured.Valid(), false)
			}
		})
	}
}

func testGeneratedSourceMaterializerEligibility(t *testing.T) {
	t.Helper()
	t.Parallel()
	for _, pending := range []manifest.BaseManifest{
		&manifest.RawObject{
			APIVersion: manifest.SourceExtensionsDomain + "/v1beta1",
			Kind:       manifest.KindArtifactGenerator, Name: "pending", Namespace: "apps",
		},
		&manifest.Kustomization{Name: "pending", Namespace: "apps"},
	} {
		t.Run(pending.Named().Kind, func(t *testing.T) {
			t.Parallel()
			target := &manifest.ExternalArtifact{Name: "bundle", Namespace: "apps"}
			id := target.Named()
			before, head := store.New(), store.New()
			bootstrap := &store.SourceArtifact{FS: fstest.MapFS{}}
			before.SetArtifact(manifest.BootstrapSourceID, bootstrap)
			head.SetArtifact(manifest.BootstrapSourceID, bootstrap)
			before.AddObject(pending)
			head.AddObject(pending)
			before.RecordEmitted(pending.Named(), &store.Emission{
				Complete: true, Children: []store.Child{{Obj: target}},
			}, map[manifest.NamedResource]*store.SourceArtifact{id: {FS: fstest.MapFS{}}})
			captured := manifest.NamedResource{
				Group: manifest.SourceExtensionsDomain, Kind: manifest.KindArtifactGenerator,
				Name: "captured", Namespace: "apps",
			}
			live, unnamed := captured, captured
			live.Name, unnamed.Name = "live", ""
			structural := (&manifest.Kustomization{Name: "builder", Namespace: "apps"}).Named()
			productions := []manifest.Production{{Owner: captured}, {Owner: structural}, {Owner: id}, {Owner: unnamed}}
			facts := &solverFacts{store: head, index: manifest.DiscoveryIndex{
				Records: map[manifest.NamedResource]manifest.DiscoveryRecord{id: {Productions: productions}},
			}}
			closure := solverClosure(t, head, facts)
			closure.context.Side = manifest.TreeHead
			changes, err := change.Qualify(t.Context(), nil, change.SourcePair{
				Stores: [2]*store.Store{before, head}, Indexes: [2]*manifest.DiscoveryIndex{nil, &facts.index},
			}, manifest.WorkScope{})
			assert.NoError(t, err)
			assert.Equal(t, changes.PendingSourceOwner(id, manifest.TreeHead), pending.Named())
			assert.Diff(t, changes.SourceMaterializers(id, manifest.TreeHead), []manifest.NamedResource{captured})

			closure.proposal.Request.Changes = changes
			closure.states[id] = admissionState{
				productionsKnown: true,
				productions:      append(slices.Clone(productions), manifest.Production{Owner: live}),
			}
			want := []manifest.NamedResource{captured, live}
			if !pending.Named().KindInfo().Structural {
				want = append([]manifest.NamedResource{pending.Named()}, want...)
			}
			var owners []manifest.NamedResource
			for owner, owed := range closure.generatedSourceOwners(id) {
				assert.Equal(t, owed, owner == pending.Named())
				owners = append(owners, owner)
			}
			assert.Diff(t, owners, want)
		})
	}
}

func TestAdmission_GeneratedReaderAwaitsArtifact(t *testing.T) {
	t.Parallel()
	source := (&manifest.ExternalArtifact{Name: "bundle", Namespace: "apps"}).Named()
	reader := testutil.KustomizationID("apps", "reader")
	facts := OccurrenceFacts{
		Identity: reader,
		Source:   source,
		HasPath:  true,
		Path:     "./app",
		Policy:   &manifest.EmissionPolicy{},
	}
	changed := func() []manifest.NamedResource {
		return []manifest.NamedResource{(&manifest.ConfigMap{Namespace: "apps", Name: "values"}).Named()}
	}
	st := store.New()
	solver := &solverFacts{
		store:   st,
		sources: map[manifest.NamedResource]SourceFacts{source: {PendingGeneration: true}},
	}
	parent := testutil.KustomizationID("apps", "parent")
	solver.index.Records = map[manifest.NamedResource]manifest.DiscoveryRecord{reader: {Parent: parent}}
	initial := solverClosure(t, st, solver)
	initial.proposal.Request.construction = true
	assert.NoError(t, initial.qualifyGeneratedReaders(t.Context(), &facts, changed))
	assert.Equal(t, initial.role(reader).ordinary, false)
	unpublished := solverClosure(t, st, solver)
	assert.NoError(t, unpublished.qualifyGeneratedReaders(t.Context(), &facts, changed))
	assert.Equal(t, unpublished.role(reader).ordinary, true)
	solver.index.Records[reader] = manifest.DiscoveryRecord{
		Parent: parent, Declaration: &manifest.Kustomization{
			Name: reader.Name, Namespace: reader.Namespace, Path: facts.Path,
			SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: source.Kind, Name: source.Name},
		},
	}
	before := solverClosure(t, st, solver)
	assert.NoError(t, before.qualifyGeneratedReaders(t.Context(), &facts, changed))
	assert.Equal(t, before.role(reader).ordinary, false)
	st.SetArtifact(
		source,
		&store.SourceArtifact{Provider: store.ProviderGenerator, LocalPath: "/bundle", FS: fstest.MapFS{}},
	)
	after := solverClosure(t, st, &solverFacts{store: st, index: solver.index})
	assert.NoError(t, after.qualifyGeneratedReaders(t.Context(), &facts, changed))
	assert.Equal(t, after.role(reader).ordinary, true)
}

func TestAdmission_RequiredInputFromGeneratedPackage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                                                string
		provider                                            store.SourceProvider
		optional, ordering, otherNamespace, ownSource, want bool
	}{
		{name: "required", provider: store.ProviderGenerator, want: true},
		{name: "other namespace", provider: store.ProviderGenerator, otherNamespace: true},
		{name: "own unresolved source", provider: store.ProviderGenerator, ownSource: true},
		{name: "optional", provider: store.ProviderGenerator, optional: true},
		{name: "ordering", provider: store.ProviderGenerator, ordering: true},
		{name: "unrelated checkout", provider: store.ProviderFetch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			owner := &manifest.Kustomization{
				Name:            "producer",
				Namespace:       "apps",
				TargetNamespace: "apps",
				Path:            "./data",
				SourceRef: kustomizev1.CrossNamespaceSourceReference{
					Kind: sourcev1.ExternalArtifactKind, Name: "bundle",
				},
			}
			if tc.provider == store.ProviderFetch {
				owner.SourceRef.Kind = sourcev1.GitRepositoryKind
			}
			input := (&manifest.ConfigMap{Name: "settings", Namespace: "apps"}).Named()
			if tc.otherNamespace {
				input.Namespace = "other"
			} else if tc.ownSource {
				input = owner.SourceID()
			}
			st := store.New()
			st.SetArtifact(owner.SourceID(), &store.SourceArtifact{
				Provider: tc.provider, LocalPath: "/bundle", FS: fstest.MapFS{},
			})
			facts := &solverFacts{
				store: st,
				index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					owner.Named(): {File: "producer.yaml"},
				}},
				occurrences: map[manifest.NamedResource]OccurrenceFacts{
					owner.Named(): applicationOccurrence(owner, "/root"),
				},
			}
			c := solverClosure(t, st, facts)
			pending := c.materializers(materializerDemand{
				target: input, source: "/root", required: !tc.optional, ordering: tc.ordering,
			}, testutil.KustomizationID("apps", "reader"))
			assert.Equal(t, pending, tc.want)
			assert.Equal(t, c.role(owner.Named()).needed, tc.want)
			assert.Equal(t, c.role(owner.Named()).selected, false)
		})
	}
}

func TestAdmission_LookupSearchesUnpublishedSourceProducer(t *testing.T) {
	t.Parallel()
	st := store.New()
	source := (&manifest.ExternalArtifact{Name: "bundle", Namespace: "apps"}).Named()
	reader := testutil.KustomizationID("apps", "reader")
	generator := &manifest.RawObject{
		APIVersion: manifest.SourceExtensionsDomain + "/v1beta1",
		Kind:       manifest.KindArtifactGenerator,
		Namespace:  "apps",
		Name:       "generator",
		Spec: map[string]any{
			"pathPattern": "@checkout/{name}",
			"artifacts":   []any{map[string]any{"name": "{name}"}},
		},
	}
	generatorID := generator.Named()
	const origin = "/checkout"
	readerFacts := OccurrenceFacts{
		Identity: reader, Source: source, HasPath: true, CatalogKnown: true,
		Declaration: OccurrenceID{Source: origin}, Policy: &manifest.EmissionPolicy{Namespace: reader.Namespace},
	}
	facts := &solverFacts{store: st, index: manifest.DiscoveryIndex{
		Records: map[manifest.NamedResource]manifest.DiscoveryRecord{generatorID: {File: "generator.yaml"}},
	}, occurrences: map[manifest.NamedResource]OccurrenceFacts{
		reader: readerFacts,
		generatorID: {
			Identity: generatorID, Catalog: generator, CatalogKnown: true, NeedsCandidates: true,
			Declaration: OccurrenceID{Source: origin, File: "generator.yaml"},
		},
	}}
	closure := solverClosure(t, st, facts)
	other := testutil.HelmReleaseID("other", "release")
	local := testutil.HelmReleaseID("apps", "release")
	assert.Equal(t, closure.lookupPackageSource(reader, other, &readerFacts), false)
	assert.Equal(t, closure.lookupPackageSource(reader, local, &readerFacts), true)
	assert.Equal(t, closure.role(generatorID).ordinary, true)
}
