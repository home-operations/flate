package selection

import (
	"context"
	"io/fs"
	"iter"
	"path"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// SourceContext borrows construction facts shared by one preparation.
type SourceContext struct {
	ConstructionRevision       uint64
	Root                       string
	Roots                      []NativeRootFacts
	InputReaders, InputObjects map[manifest.NamedResource][]manifest.NamedResource
	TransformingProducers      []manifest.NamedResource
	TemplateProjections        map[manifest.NamedResource]manifest.TemplateProjection
	EntryPath                  string
	NativeEntry                bool
	PlainEntry                 bool
	Frozen                     bool
	SideKnown                  bool
	Side                       manifest.TreeSide
}

// SourceReadPaths distinguishes exact files from subtrees.
type SourceReadPaths struct {
	Files    []string
	Roots    []string
	Complete bool
	Handled  bool
}

// SourceReadRequest binds an effective reference to the accepted input on one side.
type SourceReadRequest struct {
	Reader      manifest.NamedResource
	Declaration manifest.BaseManifest
	Reference   *manifest.Reference
	Input       *store.SourceArtifact
	Peer        bool
}

// AddExplicit adds the reference's declared files without mutating borrowed paths.
func (p *SourceReadPaths) AddExplicit(ref *manifest.Reference) {
	if len(ref.Files) == 0 {
		return
	}
	paths := &p.Files
	if ref.Subtree {
		paths = &p.Roots
	}
	*paths = slices.Clip(*paths)
	for _, file := range ref.Files {
		name := path.Clean(file)
		if !fs.ValidPath(name) || name == "." || strings.IndexByte(name, 0) >= 0 {
			continue
		}
		if !p.Handled {
			p.Handled, p.Complete = true, true
		}
		*paths = append(*paths, name)
	}
}

func (p *SourceReadPaths) all() iter.Seq2[string, bool] {
	return func(yield func(string, bool) bool) {
		for _, root := range p.Roots {
			if !yield(root, false) {
				return
			}
		}
		for _, file := range p.Files {
			if !yield(file, true) {
				return
			}
		}
	}
}

func (p *SourceReadPaths) matches(file string) bool {
	if slices.Contains(p.Files, file) {
		return true
	}
	for _, root := range p.Roots {
		name := manifest.NormalizeClaimBase(root)
		suffix, matched := strings.CutPrefix(file, name)
		if name == "" || name == "." || matched && (suffix == "" || strings.HasPrefix(suffix, "/")) {
			return true
		}
	}
	return false
}

// SourceFile preserves both source-relative and census-relative coordinates.
type SourceFile struct {
	Path    string
	Indexed string
}

// SourceFacts borrows the source owner's immutable qualified comparison.
type SourceFacts struct {
	Comparison           *change.Set
	Context              SourceContext
	EntryScopes          *atomic.Pointer[EntryScopes]
	Source               manifest.NamedResource
	Changes, Delta       *change.Set
	Snapshots            [2]*store.SourceArtifact
	Declarations         [2]manifest.BaseManifest
	Declaration          manifest.BaseManifest
	Input, Initial       *store.SourceArtifact
	ConfiguredInput      *store.SourceArtifact
	Origin               string
	Path                 string
	Files                []SourceFile // Sorted by source-relative path.
	Paired, InitialKnown bool
	Pinned, External     bool
	PendingGeneration    bool
	Derived              bool
	// CurrentSnapshot qualifies material and the declaration against the active side.
	CurrentSnapshot bool
}

func (f *SourceFacts) generated() bool {
	return f.PendingGeneration || f.Input != nil && f.Input.Provider.Generated()
}

func (f *SourceFacts) sameAdmissionEvidence(previous *SourceFacts) bool {
	return f.sameCoordinates(previous) && f.sameComparison(previous) &&
		f.sameSnapshot(previous) && f.sameSourceDeclaration(previous)
}

func (f *SourceFacts) sameCoordinates(previous *SourceFacts) bool {
	return f.Origin == previous.Origin && f.Path == previous.Path &&
		f.Pinned == previous.Pinned && f.External == previous.External
}

func (f *SourceFacts) sameComparison(previous *SourceFacts) bool {
	return f.PendingGeneration == previous.PendingGeneration && f.Changes == previous.Changes &&
		f.Delta == previous.Delta && f.sameSourceInputs(previous)
}

func (f *SourceFacts) sameSourceInputs(previous *SourceFacts) bool {
	return f.Input == previous.Input && f.Initial == previous.Initial
}

func (f *SourceFacts) sameSnapshot(previous *SourceFacts) bool {
	return f.Snapshots == previous.Snapshots && f.Declarations == previous.Declarations &&
		f.Paired == previous.Paired && f.CurrentSnapshot == previous.CurrentSnapshot
}

func (f *SourceFacts) sameSourceDeclaration(previous *SourceFacts) bool {
	return f.InitialKnown == previous.InitialKnown && manifest.Equal(f.Declaration, previous.Declaration) &&
		slices.Equal(f.Files, previous.Files)
}

func (f *SourceFacts) comparisonAvailable(requireCurrentPair bool) bool {
	if f.Delta == nil || !f.Input.Available() {
		return false
	}
	if !requireCurrentPair {
		return true
	}
	return f.CurrentSnapshot &&
		f.Snapshots[manifest.TreeBase].Available() && f.Snapshots[manifest.TreeHead].Available()
}

// ProducerFacts preserves an immutable producer projection and its derivation witness.
type ProducerFacts struct {
	Declaration manifest.BaseManifest
	Derived     bool
	Occurrence  OccurrenceFacts
}

// EntryMatch distinguishes a query-specific exclusion from a proof for every input.
type EntryMatch uint8

const (
	// EntryPossible keeps incomplete evidence eligible for a build.
	EntryPossible EntryMatch = iota
	// EntryNoMatch excludes the package only for this filter.
	EntryNoMatch
	// EntryDataOnly excludes the same package unless the owner supplies additional inputs.
	EntryDataOnly
)

// EntryFilter qualifies projected applications or readers of changed external inputs.
type EntryFilter struct {
	// ProducerRoot confines the data-only proof to a generated artifact's contents.
	ProducerRoot string
	// A source producer can also come from a component supplied by the owner.
	SourceOwner *manifest.Kustomization
	Projected   func(manifest.BaseManifest) bool
	Inputs      []manifest.NamedResource
}

// DocumentRole must retain source producers even when their names contain substitutions.
func (f *EntryFilter) DocumentRole() manifest.DocumentRole {
	switch {
	case f.SourceOwner != nil:
		return manifest.RequiredDocuments
	case len(f.Inputs) > 0:
		return manifest.IncidentalDocuments
	default:
		return manifest.ApplicationDocuments
	}
}

// Empty means discovery must consider the whole package.
func (f *EntryFilter) Empty() bool {
	return f.SourceOwner == nil && f.ProducerRoot == "" && f.Projected == nil && len(f.Inputs) == 0
}

type census interface {
	EntryFrontier(context.Context, *store.SourceArtifact, string, EntryFilter) (EntryMatch, error)
	ReadReference(context.Context, *SourceReadRequest) SourceReadPaths
	DeclarationContents() func(map[string]any) store.DeclarationContent
	ResolveRoot(context.Context, *store.ReadSet, manifest.NamedResource, string) (string, bool, error)
	OccurrenceObject(context.Context, *OccurrenceFacts, *store.SourceArtifact) (store.Child, error)
	SelectionIndex() *manifest.DiscoveryIndex
	Occurrence(manifest.NamedResource) (OccurrenceFacts, bool)
	AdmissionCandidate(manifest.NamedResource) store.Child
	OccurrenceRoots(manifest.NamedResource) (manifest.NamedResource, []string)
	PreparedObject(manifest.NamedResource, *store.ReadSet) (store.Child, bool)
	RootEvidence(manifest.NamedResource, *store.ReadSet) RootEvidence
	ProducerFacts(manifest.BaseManifest) ProducerFacts
	SourceFacts(manifest.NamedResource, *store.ReadSet) SourceFacts
}
