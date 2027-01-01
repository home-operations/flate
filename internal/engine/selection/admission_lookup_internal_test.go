package selection

import (
	"testing"
	"testing/fstest"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_CarriesDataOnlyProofIntoExecution(t *testing.T) {
	t.Parallel()
	session := newSolverSession(t, store.New(), nil, Request{Changed: true})
	input := &store.SourceArtifact{Provider: store.ProviderGenerator, LocalPath: "/bundle", FS: fstest.MapFS{}}
	proof := dataPackage{input: input, dir: ".", path: "app"}
	proposal := publicationProposal(session, new(Admission), session.Snapshot().version())
	closure := &proposal.preparation.closure
	closure.dataOnly = map[dataPackage]bool{proof: true}
	decision, committed := session.publishAdmission(t.Context(), proposal, Execution)
	assert.Equal(t, committed, true)
	assert.Equal(t, closure.dataOnly == nil, true)
	proposal.Retire()

	next := admissionClosure{facts: session.facts, decision: decision}
	filter := EntryFilter{ProducerRoot: proof.dir}
	possible, err := next.packageFrontier(t.Context(), proof, filter)
	assert.NoError(t, err)
	assert.Equal(t, possible, false)
	possible, err = next.packageFrontier(t.Context(), proof, EntryFilter{})
	assert.NoError(t, err)
	assert.Equal(t, possible, true)
	owner := &manifest.Kustomization{Components: []string{"../shared"}}
	possible, err = next.packageFrontier(t.Context(), proof, EntryFilter{
		SourceOwner: owner,
		Inputs:      []manifest.NamedResource{(&manifest.ExternalArtifact{Name: "bundle", Namespace: "apps"}).Named()},
	})
	assert.NoError(t, err)
	assert.Equal(t, possible, true)
	replacement := *input
	proof.input = &replacement
	possible, err = next.packageFrontier(t.Context(), proof, filter)
	assert.NoError(t, err)
	assert.Equal(t, possible, true)
}

func TestAdmission_CopiedPackageRejectsProjectedSource(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, namespace        string
		copied, dynamic, built bool
	}{
		{name: "competing source", namespace: "apps"},
		{name: "unresolved namespace"},
		{name: "projected dynamic generator", dynamic: true},
		{name: "built dynamic generator", dynamic: true, built: true},
		{name: "unrelated source", namespace: "other", copied: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			source := (&manifest.GitRepository{Name: "repo", Namespace: "apps"}).Named()
			target := (&manifest.ExternalArtifact{Name: "bundle", Namespace: "apps"}).Named()
			generator := &manifest.RawObject{
				APIVersion: watcherv1.GroupVersion.String(), Kind: watcherv1.ArtifactGeneratorKind,
				Namespace: "apps", Name: "generator",
				Spec: map[string]any{
					"sources": []any{map[string]any{"alias": "repo", "kind": source.Kind, "name": source.Name}},
					"artifacts": []any{map[string]any{
						"name": target.Name,
						"copy": []any{map[string]any{"from": "@repo/input/**", "to": "@artifact/"}},
					}},
				},
			}
			st := store.New()
			input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: "/checkout", FS: fstest.MapFS{}}
			st.SetArtifact(source, input)
			id := generator.Named()
			facts := &solverFacts{
				store: st,
				index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					id: {File: "generator.yaml", Declaration: generator},
				}},
				occurrences: map[manifest.NamedResource]OccurrenceFacts{
					id: applicationOccurrence(generator, "flux"),
				},
			}
			projected := target
			projected.Namespace = tc.namespace
			projection := manifest.TemplateProjection{Targets: []manifest.ProducerTarget{{NamedResource: projected}}}
			set := &manifest.ResourceSet{Namespace: "apps", Name: "source-factory"}
			if tc.dynamic {
				set.ResourcesTemplate = manifesttest.YAML(&watcherv1.ArtifactGenerator{
					Name: "other", Namespace: "apps",
					Spec: watcherv1.ArtifactGeneratorSpec{
						Sources:     []watcherv1.SourceReference{{Alias: "repo", Kind: source.Kind, Name: source.Name}},
						PathPattern: "@repo/{component}",
						OutputArtifacts: []watcherv1.OutputArtifact{{
							Name: "{component}",
							Copy: []watcherv1.CopyOperation{{From: "@repo/{component}/**", To: "@artifact/"}},
						}},
					},
				})
				projection, _ = manifest.ProjectProducer(set, nil)
			}
			c := solverClosure(t, st, facts)
			if tc.built {
				occurrence := applicationOccurrence(set, "flux")
				occurrence.TemplateObjects, occurrence.Targets = projection.Objects, projection.Targets
				facts.occurrences[set.Named()] = occurrence
				facts.index.Records[set.Named()] = manifest.DiscoveryRecord{Builder: "flux", Declaration: set}
			} else {
				c.context.TemplateProjections = map[manifest.NamedResource]manifest.TemplateProjection{
					set.Named(): projection,
				}
			}
			var want dataPackage
			if tc.copied {
				want = dataPackage{input: input, dir: "input", path: "app"}
			}
			assert.Equal(t, c.copiedPackage(target, "app"), want)
			c.resetDemand()
			c.context.TemplateProjections = nil
			delete(facts.index.Records, set.Named())
			delete(facts.occurrences, set.Named())
			assert.Equal(t, c.copiedPackage(target, "app"), dataPackage{input: input, dir: "input", path: "app"})
			st.AddObject(&manifest.RawObject{
				APIVersion: generator.APIVersion,
				Kind:       generator.Kind,
				Name:       generator.Name,
				Namespace:  generator.Namespace,
			})
			assert.Equal(t, c.copiedPackage(target, "app"), dataPackage{})
		})
	}
}
