package selection

import (
	"maps"
	"slices"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// EntryRoute borrows discovery's immutable matched support and its captured observations.
type EntryRoute struct {
	Application            *manifest.EntryApplication
	Selected               bool
	Winners                *map[OccurrenceID]manifest.NamedResource
	PreviousGeneratedEntry bool
	Previous               manifest.NamedResource
	Producer               manifest.NamedResource
	Root                   manifest.NamedResource
	Replay                 manifest.NamedResource
	Reads                  *store.ReadSet
	Reach                  *EntryReach
	Bound                  bool
	Applications           *EntryApplicationPair
	MatchedApplication     manifest.BaseManifest
	Projected              bool
	ProjectedPatches       bool
}

// ProjectedEntryApplication borrows an application and its indexed owner before dispatch.
type ProjectedEntryApplication struct {
	Owner          manifest.NamedResource
	Object         manifest.BaseManifest
	Location       OccurrenceID
	SourceDocument manifest.BaseManifest
	SourceLocation OccurrenceID
	Patched        bool
	GeneratedPath  string
}

// EntryApplicationProjections retains the discovery records used to compare entry applications.
type EntryApplicationProjections struct {
	Index        *manifest.DiscoveryIndex
	Applications []ProjectedEntryApplication
}

// EntryApplicationPair holds the projected applications in base and head order.
type EntryApplicationPair [2][]ProjectedEntryApplication

// CompareEntryApplications takes an immutable snapshot before discovery can update either index.
func CompareEntryApplications(
	changes *change.Set, projections [2]EntryApplicationProjections,
) EntryApplicationPair {
	var pair EntryApplicationPair
	if len(projections[0].Applications)+len(projections[1].Applications) == 0 {
		return pair
	}
	paths := changes.Paths()
	for side, projection := range projections {
		if len(projection.Applications) == 0 {
			continue
		}
		affected := make(map[manifest.NamedResource]bool)
		for _, file := range paths {
			for reader := range projection.Index.ReadersOfFile(file) {
				affected[reader.Reader] = true
			}
		}
		for i := range projection.Applications {
			application := &projection.Applications[i]
			record, _ := projection.Index.Lookup(application.Owner)
			reads := affected[application.Owner]
			// The chart generating a patched sync need not read the sync's own inputs.
			if !reads && application.Patched && application.GeneratedPath != "" {
				scope := SourceReadPaths{Roots: []string{application.GeneratedPath}}
				reads = slices.ContainsFunc(paths, scope.matches)
			}
			if changes.Contains(record.File) || changes.Contains(application.SourceLocation.File) ||
				reads && !application.unchanged(paths, &projections, side) {
				pair[side] = append(pair[side], *application)
			}
		}
	}
	return pair
}

func (a *ProjectedEntryApplication) unchanged(
	paths []string, projections *[2]EntryApplicationProjections, side int,
) bool {
	if a.Location.File == "" {
		return false
	}
	peer := projections[1-side].Applications
	var b *ProjectedEntryApplication
	for i := range peer {
		if peer[i].Owner == a.Owner {
			b = &peer[i]
			break
		}
	}
	if b == nil {
		return false
	}
	left, leftOK := manifest.ApplicationFor(a.Object)
	right, rightOK := manifest.ApplicationFor(b.Object)
	if !leftOK || !rightOK || !SameEntryApplication(&left, &right) || !a.sameDeclaration(b) {
		return false
	}
	if left.Source != manifest.BootstrapSourceID && !a.sameSource(b) {
		return false
	}
	for _, file := range paths {
		if file == a.Location.File || file == a.SourceLocation.File ||
			!descendantEntryInput(projections, a.Owner, left.Source, file) {
			return false
		}
	}
	return true
}

func (a *ProjectedEntryApplication) sameDeclaration(b *ProjectedEntryApplication) bool {
	return a.Location == b.Location && manifest.Equal(a.Object, b.Object)
}

func (a *ProjectedEntryApplication) sameSource(b *ProjectedEntryApplication) bool {
	return a.SourceLocation.File != "" && a.SourceLocation == b.SourceLocation &&
		a.SourceDocument != nil && manifest.Equal(a.SourceDocument, b.SourceDocument)
}

func descendantEntryInput(
	projections *[2]EntryApplicationProjections, owner, source manifest.NamedResource, file string,
) bool {
	var documents [2]manifest.FileDeclarations
	for side, projection := range projections {
		record, _ := projection.Index.Lookup(owner)
		if slices.Contains(record.Inputs, file) || !entrySubtreeRead(projection.Index, owner, source, file) {
			return false
		}
		observation := projection.Index.Declarations[source][file]
		if !observation.Present || !observation.Complete || len(observation.Objects) == 0 {
			return false
		}
		for id := range observation.Objects {
			record, _ := projection.Index.Lookup(id)
			if record.File != file || len(record.Productions) != 1 {
				return false
			}
			production := &record.Productions[0]
			parent := production.Materializer(id)
			if !parent.KindInfo().Structural || parent == owner || production.Source != source ||
				production.File != file {
				return false
			}
		}
		documents[side] = observation
	}
	return maps.EqualFunc(documents[0].Objects, documents[1].Objects, func(_, _ string) bool { return true })
}

func entrySubtreeRead(index *manifest.DiscoveryIndex, owner, source manifest.NamedResource, file string) bool {
	if slices.ContainsFunc(index.Readers[file], func(reader manifest.FileReader) bool {
		return reader.Reader == owner
	}) {
		return false
	}
	read := false
	for reader := range index.ReadersOfFile(file) {
		if reader.Reader != owner {
			continue
		}
		if reader.Source != source || reader.Materialize || reader.Declaration != (manifest.NamedResource{}) {
			return false
		}
		read = true
	}
	return read
}

// SameEntryApplication compares source and normalized package coordinates.
func SameEntryApplication(a, b *manifest.EntryApplication) bool {
	return a != nil && b != nil && a.Source == b.Source &&
		manifest.NormalizeClaimBase(a.Path) == manifest.NormalizeClaimBase(b.Path)
}

func (r *EntryRoute) ownsApplication(owner manifest.NamedResource, object manifest.BaseManifest) bool {
	if owner == r.Producer || owner == r.Root {
		return true
	}
	application, ok := manifest.ApplicationFor(object)
	return ok && SameEntryApplication(&application, r.Application)
}

// EntryReach binds immutable reach evidence to the current qualification producer.
type EntryReach struct {
	Producer manifest.NamedResource
	Possible func([]manifest.BaseManifest) bool
}

func (r *EntryRoute) equal(other *EntryRoute) bool {
	if r == other {
		return true
	}
	if r == nil || other == nil {
		return false
	}
	left, right := *r, *other
	left.Winners, right.Winners = nil, nil
	if left != right {
		return false
	}
	if r.Winners == other.Winners {
		return true
	}
	return r.Winners != nil && other.Winners != nil && maps.Equal(*r.Winners, *other.Winners)
}

func (r *EntryRoute) generatedPath(reads *store.ReadSet) bool {
	return r != nil && !r.Selected && r.Producer != (manifest.NamedResource{}) &&
		reads.GeneratedDocument(r.Producer)
}

// PublishEntry MUST receive a completed immutable route from the entry qualification owner.
func (s *Session) PublishEntry(route *EntryRoute) {
	if s == nil {
		return
	}
	previous := s.entry.Load()
	if previous.equal(route) {
		return
	}
	s.entry.Store(route)
}

// EntryReplay reports a producer needed to restore a validated entry route.
func (s *Session) EntryReplay(id manifest.NamedResource) bool {
	if s == nil {
		return false
	}
	route := s.entry.Load()
	return route != nil && route.Replay == id
}

// QualifiedEntryReach borrows the evidence for the current qualification candidate.
func (s *Session) QualifiedEntryReach(id manifest.NamedResource) func([]manifest.BaseManifest) bool {
	if s != nil {
		route := s.entry.Load()
		if route != nil && route.Reach != nil && route.Reach.Producer == id {
			reach := route.Reach
			return func(objects []manifest.BaseManifest) bool {
				possible := reach.Possible(objects)
				current := s.entry.Load()
				return possible || current == nil || current.Reach != reach
			}
		}
	}
	return nil
}

func (a *Admission) entrySupported() bool {
	route := a.entry
	if route == nil || route.Application == nil ||
		route.Producer == (manifest.NamedResource{}) || route.Reads == nil || !a.reads.Matches(route.Reads) {
		return false
	}
	for id := range route.Reads.Inputs() {
		if !route.Reads.MatchesContent(a.reads, id) {
			return false
		}
	}
	a.entryReads = a.reads
	return true
}

func (c *admissionClosure) pendingEntrySources() bool {
	route := c.proposal.entry
	if route == nil || route.Reads == nil {
		return false
	}
	// An unavailable acquisition MUST settle before its accepted route can be replaced.
	pending := false
	for id := range route.Reads.Inputs() {
		if !id.KindInfo().SourceArtifact || !c.objects.HasDeclaration(id) ||
			c.objects.GetArtifact(id, store.ArtifactContent) != nil {
			continue
		}
		status, _ := c.objects.GetStatus(id)
		if status.Outcome() == store.OutcomeFailed || status.Outcome() == store.OutcomeSkipped {
			continue
		}
		c.add(id, admissionRole{needed: true, ordinary: true})
		pending = true
	}
	return pending
}
