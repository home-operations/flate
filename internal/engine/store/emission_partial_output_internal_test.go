package store

import (
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRecordEmitted_PartialSubsetPreservesCompletedOutput(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"ordinary_subset", "generated_subset", "empty_generated_set"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			testRecordEmittedPartialSubsetPreservesCompletedOutputCase(
				t,
				&mode,
			)
		},
		)
	}
}

func TestRecordEmitted_GeneratedPrerequisiteSurvivesRenderSourceChange(t *testing.T) {
	t.Parallel()
	s := New()
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
	s.AddObject(owner)
	child := emissionChild("prerequisite", "stable")
	child.Generated = true
	_, _, partial := s.GetEmission(owner.Named())
	partial.Children = []Child{child}
	s.RecordEmitted(owner.Named(), &partial, nil)
	var reads ReadSet
	reads.Init(s, ownerID("observer"), nil)
	defer reads.Retire()
	assert.Equal(t, reads.GetObject(child.Obj.Named()), child.Obj)
	_, _, completed := s.GetEmission(owner.Named())
	completed.binding = sourceBinding{source: manifest.BootstrapSourceID, artifact: &SourceArtifact{Content: "chart"}}
	completed.Children, completed.Complete = []Child{child}, true
	s.RecordEmitted(owner.Named(), &completed, nil)
	assert.Equal(t, reads.Valid(), true)
	changed := emissionChild("prerequisite", "changed")
	changed.Generated = true
	_, _, update := s.GetEmission(owner.Named())
	defer update.Finish()
	update.Children = []Child{changed}
	s.RecordEmitted(owner.Named(), &update, nil)
	assert.Equal(t, reads.Valid(), false)
}

func testRecordEmittedPartialSubsetPreservesCompletedOutputCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	s := New()
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
	s.AddObject(owner)
	var output, observer, writer ReadSet
	output.Init(s, owner.Named(), nil)
	observer.Init(s, ownerID("observer"), nil)
	writer.Init(s, owner.Named(), nil)
	defer output.Retire()
	defer observer.Retire()
	defer writer.Retire()
	first, last := emissionChild("first", "a"), emissionChild("last", "b")
	removed, retained := emissionChild("removed", "c"), emissionChild("retained", "d")
	removed.Generated, retained.Generated = true, true
	_, _, complete := output.GetEmission(owner.Named())
	complete.Children = []Child{first, last}
	if (*testCaseInput) != "ordinary_subset" {
		complete.Children = append(complete.Children, removed, retained)
	}
	complete.Manifests = testutil.DocumentOccurrences([]map[string]any{first.Doc, last.Doc})
	firstOriginal := map[string]any{"value": "${FIRST}"}
	lastOriginal := map[string]any{"value": "${LAST}"}
	complete.Originals = map[int]map[string]any{0: firstOriginal, 1: lastOriginal}
	complete.Fingerprint = manifest.Fingerprint(complete.Manifests)
	complete.Complete = true
	output.Bind(&complete)
	s.RecordEmitted(owner.Named(), &complete, nil)
	complete.Finish()
	before := observer.GetArtifact(owner.Named(), ArtifactContent).(*Emission)
	borrowed := slices.Clone(before.Children)
	var objects, artifacts int
	stopObjects := s.AddListener(EventObjectAdded, func(manifest.NamedResource, any) { objects++ }, false)
	defer stopObjects()
	stopArtifacts := s.AddListener(
		EventArtifactUpdated,
		func(manifest.NamedResource, any) { artifacts++ },
		false,
	)
	defer stopArtifacts()
	_, _, partial := writer.GetEmission(owner.Named())
	partial.Children = []Child{last}
	if (*testCaseInput) == "generated_subset" {
		partial.Children = append(partial.Children, retained)
	}
	incoming := slices.Clone(partial.Children)
	assert.FatalIf(
		t,
		!before.Complete || !before.OutputReads.Valid(),
		"%s",
		"subset did not start from valid completed output",
	)
	s.RecordEmitted(owner.Named(), &partial, nil)

	assert.FatalIf(t, !slices.EqualFunc(partial.Children, incoming, Child.equal) ||
		!slices.EqualFunc(
			before.Children,
			borrowed,
			Child.equal,
		), "%s", "partial publication mutated borrowed children")

	partial.Finish()
	after := s.GetArtifact(owner.Named(), ArtifactContent).(*Emission)
	assert.FatalIf(
		t,
		!output.Valid() || !after.OutputReads.Valid(),
		"%s",
		"partial publication invalidated captured output reads",
	)
	if (*testCaseInput) == "ordinary_subset" {
		if !observer.Valid() || objects != 0 || artifacts != 0 {
			t.Fatalf(
				"equal partial subset invalidated output: valid=%t objects=%d artifacts=%d",
				observer.Valid(),
				objects,
				artifacts,
			)
		}

		assert.FatalIf(
			t,
			!after.Complete || after.Fingerprint != before.Fingerprint,
			"%s",
			"equal partial subset lost completed render identity",
		)

		assert.FatalIf(
			t,
			!slices.EqualFunc(after.Children, before.Children, Child.equal),
			"%s",
			"equal partial subset changed its children",
		)
	} else {
		assert.FatalIf(t, s.GetObject(removed.Obj.Named()) != nil || s.GetObject(first.Obj.Named()) == nil ||
			s.GetObject(
				last.Obj.Named(),
			) == nil, "%s", "partial subset failed to withdraw generated output while retaining ordinary children")
		{
			got := s.GetObject(retained.Obj.Named())
			assert.FatalIf(
				t,
				(got != nil) != ((*testCaseInput) == "generated_subset"),
				"%s",
				"partial subset retained the wrong generated membership",
			)
		}
		assert.FatalIf(
			t,
			after.Complete || len(after.Failures) != 0,
			"%s",
			"generated withdrawal forced completion or failure",
		)
	}
	assert.Diff(t, after.Manifests, before.Manifests)
	assert.Diff(t, after.Originals, map[int]map[string]any{0: firstOriginal, 1: lastOriginal})
}

func TestRecordEmitted_OriginalsForEqualDocuments(t *testing.T) {
	t.Parallel()
	for _, complete := range []bool{false, true} {
		t.Run(map[bool]string{false: "partial", true: "complete"}[complete], func(t *testing.T) {
			t.Parallel()
			s := New()
			owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
			s.AddObject(owner)
			first := emissionChild("first", "first")
			middle := emissionChild("middle", "middle")
			last := emissionChild("last", "last")
			documents := testutil.DocumentOccurrences([]map[string]any{first.Doc, middle.Doc, last.Doc})
			firstOriginal := map[string]any{"value": "${FIRST}"}
			middleOriginal := map[string]any{"value": "${MIDDLE}"}
			lastOriginal := map[string]any{"value": "${LAST}"}
			updatedOriginal := map[string]any{"value": "${NEW_MIDDLE}"}
			fingerprint := manifest.Fingerprint(documents)
			_, _, prior := s.GetEmission(owner.Named())
			defer prior.Finish()
			prior.Manifests, prior.Complete, prior.Fingerprint = documents, true, fingerprint
			prior.Originals = map[int]map[string]any{0: firstOriginal, 1: middleOriginal, 2: lastOriginal}
			s.RecordEmitted(owner.Named(), &prior, nil)
			_, _, next := s.GetEmission(owner.Named())
			defer next.Finish()
			if complete {
				next.Manifests, next.Complete, next.Fingerprint = documents, true, fingerprint
				next.Originals = map[int]map[string]any{0: firstOriginal, 1: updatedOriginal, 2: lastOriginal}
			} else {
				next.Manifests = []manifest.DocOccurrence{{Document: middle.Doc, Ordinal: documents[0].Ordinal}}
				next.Originals = map[int]map[string]any{0: updatedOriginal}
			}
			incomingOriginals := next.Originals
			s.RecordEmitted(owner.Named(), &next, nil)
			_, _, got := s.GetEmission(owner.Named())
			defer got.Finish()
			want := map[int]map[string]any{0: firstOriginal, 1: updatedOriginal, 2: lastOriginal}
			if !complete {
				want = map[int]map[string]any{0: updatedOriginal, 1: firstOriginal, 2: lastOriginal}
				assert.Diff(t, incomingOriginals, map[int]map[string]any{0: updatedOriginal})
				assert.Diff(t, got.Manifests, []manifest.DocOccurrence{
					{Document: middle.Doc, Ordinal: documents[0].Ordinal},
					documents[0], documents[2],
				})
			}
			assert.Diff(t, got.Originals, want)
			assert.Diff(t, prior.Originals, map[int]map[string]any{
				0: firstOriginal, 1: middleOriginal, 2: lastOriginal,
			})
		})
	}
}

func TestRecordEmitted_PartialSourceReplacement(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                          string
		generated, visible, inherited bool
	}{
		{name: "prerequisite", generated: true},
		{name: "inherited document", generated: true, inherited: true},
		{name: "visible generation", generated: true, visible: true},
		{name: "rendered"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := New()
			source := manifest.BootstrapSourceID
			owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
			owner.SourceRef.Kind, owner.SourceRef.Name, owner.SourceRef.Namespace = source.Kind, source.Name, source.Namespace
			s.AddObject(owner)
			child := emissionChild("prerequisite", "stable")
			child.Generated, child.VisibleGeneration = tc.generated, tc.visible
			publish := func(complete bool) {
				_, _, next := s.GetEmission(owner.Named())
				defer next.Finish()
				next.Children, next.Manifests, next.Complete = []Child{child}, nil, complete
				s.RecordEmitted(owner.Named(), &next, nil)
			}
			s.SetArtifact(source, &SourceArtifact{Content: "first"})
			if tc.inherited {
				rendered := emissionChild("rendered", "initial")
				_, _, initial := s.GetEmission(owner.Named())
				initial.Children = []Child{child, rendered}
				initial.Manifests = testutil.DocumentOccurrences([]map[string]any{rendered.Doc})
				s.RecordEmitted(owner.Named(), &initial, nil)
				initial.Finish()
			}
			publish(false)
			for _, artifact := range []*SourceArtifact{{Content: "second"}, nil, {Content: "third"}} {
				var material, observer ReadSet
				material.Init(s, owner.Named(), nil)
				material.GetArtifact(source, ArtifactContent)
				observer.Init(s, source, nil)
				assert.Equal(t, len(observer.Productions(child.Obj.Named(), nil)), 1)
				s.SetArtifact(source, artifact)
				assert.Equal(t, material.Valid(), false)
				assert.Equal(t, observer.Valid(), true)
				publish(false)
				assert.Equal(t, observer.Valid(), tc.generated && !tc.visible)
				observer.Retire()
				material.Retire()
			}
			updated := owner.Clone()
			updated.Path = "changed"
			s.AddObject(updated)
			s.SetArtifact(source, &SourceArtifact{Content: "replacement"})
			publish(false)
			_, _, current := s.GetEmission(owner.Named())
			defer current.Finish()
			assert.Equal(t, current.previous.binding.equal(&current.binding), true)

			var observer ReadSet
			observer.Init(s, source, nil)
			defer observer.Retire()
			observer.Productions(child.Obj.Named(), nil)
			publish(false)
			assert.Equal(t, observer.Valid(), true)
			publish(true)
			assert.Equal(t, observer.Valid(), false)
		})
	}
}
