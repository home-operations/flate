package store

import (
	"fmt"
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestReadRegistration_AbsentAdmission(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"direct", "derived-direct", "emission", "hidden-producer"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			testReadRegistrationAbsentAdmissionCase(t, &mode)
		},
		)
	}
}

func TestReadRegistration_RepresentativeCapture(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"plain", "hidden", "retired", "reference", "binding", "support"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testRepresentativeCapture(t, name)
		})
	}
}

func testRepresentativeCapture(t *testing.T, name string) {
	t.Helper()
	s := New()
	obj := &manifest.ConfigMap{Name: "input", Namespace: "apps"}
	id := obj.Named()
	doc := map[string]any{"data": map[string]any{"key": "authored"}}
	warnings := []manifest.Warning{{Resource: id, Category: manifest.WarnStaleValues, Message: "authored warning"}}
	wanted := capturedChild{Obj: obj, Doc: doc, Warnings: warnings, policy: DeclarationPolicy{Root: true, Report: true}}
	presence := declarationAvailable
	independent, known := true, false
	switch name {
	case "hidden":
		id = ownerID("hidden")
		s.RecordEmitted(id, &Emission{Complete: true}, nil)
		wanted, presence, known = capturedChild{}, producerKnown, true
	case "reference":
		s.AddDeclaration(Declaration{Obj: obj, Doc: doc, Warnings: warnings, Role: SuppliedDeclaration})
		wanted.policy, independent = DeclarationPolicy{role: SuppliedDeclaration}, false
	case "binding", "support":
		admitCaptureTestChild(t, s, &Child{Obj: obj, Doc: doc, Warnings: warnings}, name)
		wanted.Obj, presence = nil, objectMissing
	default:
		s.AddDeclaration(Declaration{Obj: obj, Doc: doc, Warnings: warnings})
		if name == "retired" {
			s.RetainOperand(id)
			s.lockAll()
			proposal := &Emission{entries: []admission{{child: Child{Obj: obj}}}}
			s.retireBootstrapMembersLocked(proposal, &objectRegion{})
			s.unlockAll()
			wanted.Obj, presence = nil, objectMissing
		}
	}

	sh := s.shardFor(id)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	cell := sh.cells[id]
	assert.Equal(t, sh.derived, name == "hidden")
	assert.Equal(t, cell.retired, name == "retired")
	assert.Equal(t, cell.hidden, name == "hidden")
	assert.Equal(t, cell.reference != nil, name == "reference")
	assert.Equal(t, cell.binding != nil, name == "binding" || name == "support")
	assert.Equal(t, cell.support != nil, name == "support")
	assertRepresentative := func(sh *shard, plain bool) {
		t.Helper()
		short := capture{short: true}
		var full capture
		for _, view := range []*capture{&short, &full} {
			obj, policy := sh.captureLocked(id, &cell, view)
			assert.Equal(t, obj, wanted.Obj)
			assert.Equal(t, policy, wanted.policy)
			assert.Equal(t, view.child.Obj, wanted.Obj)
			assert.Equal(t, view.child.policy, wanted.policy)
			assert.Diff(t, view.child.Doc, wanted.Doc)
			assert.Diff(t, view.child.Warnings, wanted.Warnings)
			assert.Equal(t, view.presence(), presence)
			assert.Equal(t, view.independent, independent)
			assert.Equal(t, view.producerKnown, known)
			assert.Equal(t, view.accepted || view.classified || view.owner != nil, false)
		}
		assert.Equal(t, sh.capturePresenceLocked(id, &cell), presence)
		assert.Equal(t, full.generation, cell.generation)
		assert.Equal(t, full.demand, uint8(demandUnrestricted))
		if plain {
			obj, policy := sh.captureLocked(id, &cell, nil)
			assert.Equal(t, obj, wanted.Obj)
			assert.Equal(t, policy, wanted.policy)
			assert.Equal(t, short.generation, 0)
			assert.Equal(t, short.demand, 0)
		}
	}
	assertRepresentative(sh, name == "plain")

	switch name {
	case "hidden":
		// hideProducerLocked and publishRegionObjectLocked can only publish hidden cells on derived shards.
		assertRepresentative(&shard{}, false)
	case "support":
		// ReadSet.admit always binds a source. Isolate the support guard from that binding.
		cell.binding = nil
		assertRepresentative(sh, false)
	}
}

func admitCaptureTestChild(t *testing.T, s *Store, child *Child, name string) {
	t.Helper()
	source := manifest.BootstrapSourceID
	s.SetArtifact(source, &SourceArtifact{Content: "first"})
	var owner manifest.NamedResource
	var reads ReadSet
	reads.Init(s, ownerID("admission"), nil)
	t.Cleanup(reads.Close)
	if name == "support" {
		producer := &manifest.Kustomization{Name: "producer", Namespace: "apps"}
		s.AddObject(producer)
		owner = producer.Named()
		s.RecordEmitted(owner, &Emission{Complete: true}, nil)
		sh := s.shardFor(owner)
		sh.mu.RLock()
		slot := sh.slots[owner]
		reads.sample(child.Obj.Named(), slot, slot.current.Load(), true)
		sh.mu.RUnlock()
		reads.activateProducers()
	}
	reads.Admit(*child, source, owner)
	if name == "binding" {
		s.SetArtifact(source, &SourceArtifact{Content: "second"})
	} else {
		s.DeleteObject(owner)
	}
}

func TestReadRegistration_AbsentDetachedAdmission(t *testing.T) {
	t.Parallel()
	for _, mask := range []ArtifactRead{0, ArtifactContent, ArtifactRevision, ArtifactOrigin, ArtifactContent | ArtifactRevision | ArtifactOrigin} {
		t.Run(fmt.Sprint(mask), func(t *testing.T) {
			t.Parallel()
			testReadRegistrationAbsentDetachedAdmissionCase(t, mask, true)
		})
	}
	t.Run("detached-only", func(t *testing.T) {
		t.Parallel()
		testReadRegistrationAbsentDetachedAdmissionCase(t, 0, false)
	})
}

func TestReadRegistration_RootAbsenceIgnoresSharedShardMembership(t *testing.T) {
	t.Parallel()
	const kind = "GrafanaDashboard"
	assert.FatalIf(t, kindShardIndex(kind) != kindShardIndex(""), "%s", "fixture kind no longer shares the root shard")
	for _, tc := range []struct {
		name  string
		read  func(*ReadSet)
		valid bool
	}{
		{"object", func(r *ReadSet) { r.GetObject(manifest.NamedResource{}) }, true},
		{"artifact", func(r *ReadSet) { r.GetArtifact(manifest.NamedResource{}, ArtifactContent) }, true},
		{"listing", func(r *ReadSet) { r.ListObjects("", "") }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := New()
			var reads ReadSet
			reads.Init(s, ownerID("reader"), nil)
			defer reads.Retire()
			tc.read(&reads)
			s.AddObject(&manifest.RawObject{
				APIVersion: "grafana.integreatly.org/v1beta1", Kind: kind, Namespace: "observability", Name: "ceph",
			})
			var want []manifest.NamedResource
			if !tc.valid {
				want = []manifest.NamedResource{reads.ID()}
			}
			assert.Diff(t, slices.Collect(s.Sweep()), want)
			assert.Equal(t, reads.Valid(), tc.valid)
		})
	}
}

func TestReadRegistration_InventoryActivationDuringBucketAdmission(t *testing.T) {
	t.Parallel()
	s := New()
	var reads ReadSet
	reads.Init(s, ownerID("reader"), nil)
	defer reads.Retire()
	// The prior artifact read makes the root input visible to shard writers before it gains an inventory.
	reads.GetArtifact(manifest.NamedResource{}, ArtifactContent)
	bucket := manifest.NamedResource{Group: "grafana.integreatly.org", Kind: "GrafanaDashboard"}
	sh := s.shardFor(bucket)
	sh.mu.Lock()
	listed := make(chan struct{})
	go func() {
		reads.ListObjects("", "")
		close(listed)
	}()
	sh.admitAbsenceLocked(bucket, bucketFacet, nil)
	sh.mu.Unlock()
	<-listed
	assert.Equal(t, reads.Valid(), true)
}

func TestReadRegistration_AbsenceExhaustionIsAtomic(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"object", "condition", "artifact", "revision", "origin", "union", "emission"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			testReadRegistrationAbsenceExhaustionIsAtomicCase(
				t,
				&operation,
			)
		},
		)
	}
}

func testReadRegistrationAbsentAdmissionCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	s := New()
	child := emissionChild("input", "new")
	producer := &manifest.Kustomization{Name: "producer", Namespace: "apps"}
	if (*testCaseInput) == "emission" {
		s.AddObject(producer)
	}
	id := child.Obj.Named()
	if *testCaseInput == "derived-direct" {
		s.AddObject(producer)
		other := emissionChild("unrelated", "existing")
		s.RecordEmitted(producer.Named(), &Emission{Children: []Child{other}, Complete: true}, nil)
	}
	if (*testCaseInput) == "hidden-producer" {
		id = producer.Named()
	}
	var reads ReadSet
	reads.Init(s, ownerID("reader"), nil)
	reads.GetObject(id)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if *testCaseInput == "direct" || *testCaseInput == "derived-direct" {
			s.AddObject(child.Obj)
		} else {
			s.RecordEmitted(producer.Named(), &Emission{Children: []Child{child}, Complete: true}, nil)
		}
	}()
	<-done
	assert.Diff(t, slices.Collect(s.Sweep()), []manifest.NamedResource{reads.id})
	assert.FatalIf(t, reads.Valid(), "%s", "first authority admission left consumed absence valid")
	reads.Retire()
	assert.Equal(t, len(slices.Collect(s.Sweep())), 0)
}

func testReadRegistrationAbsentDetachedAdmissionCase(t *testing.T, mask ArtifactRead, freshBeforePublish bool) {
	t.Helper()

	s := New()
	read := func(r *ReadSet, id manifest.NamedResource) {
		if mask == 0 {
			r.GetObject(id)
		} else {
			r.GetArtifact(id, mask)
		}
	}
	publish := func(id manifest.NamedResource) {
		if mask == 0 {
			s.AddObject(&manifest.Kustomization{Name: id.Name, Namespace: id.Namespace})
		} else {
			s.SetArtifact(
				id,
				&SourceArtifact{
					Revision: "present",
					Metadata: map[string]string{"org.opencontainers.image.revision": ""},
				},
			)
		}
	}
	var first, later, retired, fresh ReadSet
	for _, reads := range []*ReadSet{&first, &later, &retired, &fresh} {
		reads.Init(s, ownerID("reader"), nil)
	}
	first.id, later.id = ownerID("first-reader"), ownerID("later-reader")
	firstID, laterID := ownerID("first-input"), ownerID("later-input")
	read(&later, laterID)
	read(&retired, ownerID("retired-input"))
	read(&first, firstID)
	retired.Retire()
	publish(firstID)
	detached, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for id := range s.Sweep() {
			assert.Equal(t, id, first.id)
			close(detached)
			<-resume
		}
	}()
	<-detached
	first.Retire()
	if freshBeforePublish {
		read(&fresh, ownerID("still-absent"))
	} else {
		assert.Equal(t, s.shardFor(laterID).absence.first.Load(), nil)
	}
	publish(laterID)
	if !freshBeforePublish {
		read(&fresh, ownerID("still-absent"))
	}
	close(resume)
	<-done
	assert.Diff(t, slices.Collect(s.Sweep()), []manifest.NamedResource{later.id})
	assert.FatalIf(t, !fresh.Valid(), "%s", "new live absence registration was invalidated")
	later.Retire()
	fresh.Retire()
	assert.Equal(t, len(slices.Collect(s.Sweep())), 0)
	sh := s.shardFor(laterID)
	assert.FatalIf(
		t,
		sh.absence.first.Load() != nil || sh.absence.watch != nil || sh.absence.pending.Load(),
		"%s",
		"retired absence registrations survived reclamation",
	)
}

func testReadRegistrationAbsenceExhaustionIsAtomicCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	s := New()
	obj := &manifest.ConfigMap{Name: "new", Namespace: "apps"}
	producer := &manifest.Kustomization{Name: "producer", Namespace: "apps"}
	s.AddObject(producer)
	var reads ReadSet
	reads.Init(s, producer.Named(), nil)
	switch *testCaseInput {
	case "condition":
		reads.GetStatus(obj.Named())
	case "artifact", "revision", "origin", "union":
		reads.GetArtifact(obj.Named(), ArtifactContent|ArtifactRevision|ArtifactOrigin)
	default:
		reads.GetObject(obj.Named())
	}
	sh := s.shardFor(obj.Named())
	generation := ^uint64(0)
	if (*testCaseInput) == "object" || (*testCaseInput) == "emission" {
		generation--
	}
	if (*testCaseInput) == "union" {
		generation -= 2
	}
	sh.absence.generation.Store(generation)
	panicked := false
	func() {
		defer func() { panicked = recover() != nil }()
		switch *testCaseInput {
		case "object":
			s.AddObject(obj)
		case "condition":
			s.UpdateStatus(obj.Named(), StatusInfo{Status: StatusReady, Reason: "", Message: ""})
		case "artifact":
			s.SetArtifact(obj.Named(), &SourceArtifact{})
		case "revision":
			s.SetArtifact(obj.Named(), &SourceArtifact{Revision: "next"})
		case "origin":
			s.SetArtifact(
				obj.Named(),
				&SourceArtifact{Metadata: map[string]string{"org.opencontainers.image.revision": ""}},
			)
		case "union":
			s.SetArtifact(
				obj.Named(),
				&SourceArtifact{
					Revision: "next",
					Metadata: map[string]string{"org.opencontainers.image.revision": ""},
				},
			)
		case "emission":
			s.RecordEmitted(producer.Named(), &Emission{Children: []Child{{Obj: obj}}, Complete: true}, nil)
		}
	}()
	if !panicked || sh.absence.generation.Load() != generation || !reads.Valid() {
		t.Fatalf("panic=%t generation=%d valid=%t", panicked, sh.absence.generation.Load(), reads.Valid())
	}
	assert.FatalIf(
		t,
		s.GetObject(obj.Named()) != nil || s.GetArtifact(obj.Named(), ArtifactContent) != nil,
		"%s",
		"exhaustion partially admitted target",
	)
	{
		_, ok := s.GetStatus(obj.Named())
		assert.FatalIf(t, ok, "%s", "exhaustion partially published status")
	}
	assert.FatalIf(
		t,
		s.GetArtifact(producer.Named(), ArtifactContent) != nil,
		"%s",
		"exhaustion partially published inventory",
	)
}
