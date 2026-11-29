package selection

import (
	"slices"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// DeclarationLocation borrows the index and reads from one construction or admission view.
type DeclarationLocation struct {
	Index           *manifest.DiscoveryIndex
	Objects         rootReader
	Root            func(manifest.NamedResource) RootEvidence
	Productions     func(manifest.NamedResource) []manifest.Production
	ConfiguredInput *store.SourceArtifact
	Initial         bool
}

// Located accepts projected declarations only through production evidence from the same view.
func (l *DeclarationLocation) Located(id manifest.NamedResource) bool {
	record, _ := l.Index.Lookup(id)
	if HasPhysicalDeclaration(record.Path, record.Builder) || l.Objects.GetDeclaration(id) != nil {
		return true
	}
	return l.follow(&declarationLink{id: id}, &record, manifest.NamedResource{})
}

// HasPhysicalDeclaration reports whether a declaration has a raw file or a prepared builder.
func HasPhysicalDeclaration(path, builder string) bool {
	return path != "" || builder != ""
}

type declarationLink struct {
	id     manifest.NamedResource
	source manifest.NamedResource
	child  *declarationLink
	input  *declarationMount
}

func (l *DeclarationLocation) reachesProducer(link *declarationLink, production *manifest.Production) bool {
	id := link.id
	for child := link.child; child != nil; child = child.child {
		if child.id == id {
			return false
		}
	}
	facts := l.Root(id)
	if facts.Stale || facts.Scope.Terminal || facts.Scope.Eligibility == RootInactive ||
		!facts.EntryScope.allowsProduction(production, link.child.id) {
		return false
	}
	if facts.Scope.NativeEntry {
		return true
	}
	root := Root(facts)
	independent := root.Independent
	if l.Initial {
		independent = root.InitialIndependent
	}
	// Transient producers must qualify independently before their output is located.
	if id.KindInfo().TransientOutput {
		return independent && l.matchesDeclarationSource(&facts, link.source)
	}
	record, _ := l.Index.Lookup(id)
	if !HasPhysicalDeclaration(record.Path, record.Builder) {
		return l.follow(link, &record, manifest.NamedResource{})
	}
	if !facts.Scope.NamespaceEligible {
		return false
	}
	if !l.matchesDeclarationSource(&facts, link.source) {
		// A prepared declaration without a raw file uses the builder's current source binding.
		return record.Builder != "" && record.Path == "" && l.follow(link, &record, record.BuilderOwner)
	}
	// A selector can demand a physical owner before its own package edge becomes visible.
	if independent || link.child.input != nil || l.Objects.GetDeclaration(id) != nil {
		return true
	}
	return l.follow(link, &record, root.Owner)
}

func (l *DeclarationLocation) follow(
	link *declarationLink, record *manifest.DiscoveryRecord, owner manifest.NamedResource,
) bool {
	if len(record.Productions) == 0 {
		return false
	}
	productions := l.Productions(link.id)
	for i := range productions {
		p := &productions[i]
		if l.followsProduction(link, record, p, owner) {
			return true
		}
	}
	return false
}

func (l *DeclarationLocation) followsProduction(
	link *declarationLink, record *manifest.DiscoveryRecord, p *manifest.Production, owner manifest.NamedResource,
) bool {
	if !slices.Contains(record.Productions, *p) || !matchesDeclarationProduction(link, record, p, owner) {
		return false
	}
	next := declarationLink{id: p.Owner, source: p.Source, child: link}
	// A physical production identifies the child's input, not the owner's declaration source.
	if HasPhysicalDeclaration(record.Path, record.Builder) {
		if link.input != nil && (p.Authored != record.Authored || !link.input.allows(l.Objects, link.id, p.Source)) {
			return false
		}
		next.source = manifest.NamedResource{}
	}
	return l.reachesProducer(&next, p)
}

func matchesDeclarationProduction(
	link *declarationLink, record *manifest.DiscoveryRecord, p *manifest.Production, owner manifest.NamedResource,
) bool {
	owned := p.Owner != (manifest.NamedResource{}) && p.Owner != link.id
	bound := p.Source != (manifest.NamedResource{}) &&
		(link.source == (manifest.NamedResource{}) || p.Source == link.source)
	if !owned || !bound {
		return false
	}
	if !HasPhysicalDeclaration(record.Path, record.Builder) {
		return p.Owner == record.Parent && p.Declaration == record.Parent
	}
	ownerMatches := owner == (manifest.NamedResource{}) || p.Owner == owner
	pathOrDeclarationMatches := p.Path == record.Path || p.Declaration == link.id
	return ownerMatches && pathOrDeclarationMatches && p.File == record.File
}

func (l *DeclarationLocation) matchesDeclarationSource(facts *RootEvidence, source manifest.NamedResource) bool {
	if source == (manifest.NamedResource{}) {
		return true
	}
	mount := declarationMount{mounted: facts.Occurrence.Mounted, configuredInput: l.ConfiguredInput}
	return mount.allows(l.Objects, facts.Identity, source)
}
