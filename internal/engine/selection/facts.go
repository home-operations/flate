package selection

import (
	"iter"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// OccurrenceID preserves document and List-item coordinates within a source.
type OccurrenceID struct {
	Source   string
	File     string
	Document int
	Item     int
}

// OccurrenceFacts borrows immutable parsed data; its collections must not be mutated.
type OccurrenceFacts struct {
	Declaration     OccurrenceID
	Identity        manifest.NamedResource
	Authored        manifest.NamedResource
	Object          manifest.BaseManifest
	Catalog         manifest.BaseManifest
	Parsed          manifest.BaseManifest
	Source          manifest.NamedResource
	Path            string
	HasPath         bool
	Application     bool
	Namespaced      bool
	Uncertain       bool
	RequiresBuild   bool
	OrderingKnown   bool
	Retained        bool
	Structural      *manifest.Kustomization
	NeedsCandidates bool
	Labels          map[string]string
	Labeled         bool
	Traversed       bool
	Mounted         *store.SourceArtifact
	Witness         any
	Located         bool
	CatalogKnown    bool
	AllowAuthored   bool
	DerivedInputs   int
	ImplicitGate    *manifest.Reference
	Refs            []manifest.Reference
	Reverse         []manifest.NamedResource
	TemplateInputs  []manifest.TemplateInput
	TemplateObjects []manifest.BaseManifest
	Roots           []string
	Targets         []manifest.ProducerTarget
	AuthoredTargets []manifest.ProducerTarget
	Policy          *manifest.EmissionPolicy
}

// SourcePath reads the source and path resolved by the loader.
func (o *OccurrenceFacts) SourcePath() (manifest.NamedResource, string, bool) {
	return o.Source, o.Path, o.HasPath
}

// EntryApplication requires application eligibility in addition to a source and path.
func (o *OccurrenceFacts) EntryApplication() (manifest.EntryApplication, bool) {
	return manifest.EntryApplication{Source: o.Source, Path: o.Path}, o.Application
}

// EffectiveObject preserves the borrowed object when its namespace already matches.
func (o *OccurrenceFacts) EffectiveObject() manifest.BaseManifest {
	object := o.Object
	if object == nil {
		object = o.Catalog
	}
	if object != nil && object.Named().Namespace != o.Identity.Namespace {
		object = object.WithNamespace(o.Identity.Namespace)
	}
	return object
}

// PendingPackageProductions traverses discovered package ownership for a declaration that needs a build.
func PendingPackageProductions(
	id manifest.NamedResource, record *manifest.DiscoveryRecord,
) iter.Seq2[manifest.NamedResource, *manifest.Production] {
	return func(yield func(manifest.NamedResource, *manifest.Production) bool) {
		for i := range record.Productions {
			production := &record.Productions[i]
			owner := production.Materializer(id)
			if owner != id && owner.KindInfo().Structural && !yield(owner, production) {
				return
			}
		}
	}
}

// NativeRootFacts borrows one physical package's graph membership and construction state.
type NativeRootFacts struct {
	Path           string
	Identities     []manifest.NamedResource
	Owners         []manifest.NamedResource
	GeneratorFiles []string
	Index          *manifest.DiscoveryIndex
	Entry          bool
	Built          bool
	Selected       bool
	Excluded       bool
	Component      bool
}

// RootScopeFacts borrows physical scope relationships without membership verdicts.
type RootScopeFacts struct {
	store.ApplicationFacts

	Path              string
	Eligibility       RootEligibility
	Owners            []RootOwnerFacts
	Peers             [][]manifest.NamedResource
	Records           map[manifest.NamedResource]manifest.DiscoveryRecord
	Claims            map[string][]manifest.NamedResource
	ApplicationSource manifest.NamedResource
	ApplicationPath   string
	Loaded            bool
	Bootstrap         bool
	Initial           bool
	Terminal          bool
	NamespaceEligible bool
	NativeOperand     bool
	NativeEntry       bool
	EntryKustomize    bool
	OutsideInventory  bool
	Application       bool
	Prepared          bool
	Candidate         bool
	Compact           bool
	PackageKnown      bool
	PackagePaths      []string
	PackageOwners     [][]int
	PackageIndex      int
	PackageRoot       bool
	PackageEligible   bool
	PackageRunnable   bool
	NativePackage     bool
}

// OutsideInventorySource excludes checkout sources already handled by bootstrap.
func (s *RootScopeFacts) OutsideInventorySource(id manifest.NamedResource) bool {
	physical := s.OutsideInventory && s.Loaded && id.KindInfo().IsSource()
	return physical && !s.Bootstrap && s.Eligibility != RootInactive
}

// RootOwnerFacts borrows a scope owner's indexed path.
type RootOwnerFacts struct {
	Identity manifest.NamedResource
	Path     string
	Indexed  bool
	Initial  bool
}

// RootSourceSupport captures authority from one source generation.
type RootSourceSupport struct {
	Allowed   bool
	Available bool
	Path      string
	Origin    string
}

// RootCoveringOwner borrows producer ancestry and captured output authority.
type RootCoveringOwner struct {
	Identity     manifest.NamedResource
	Object       manifest.BaseManifest
	Productions  []manifest.Production
	Source       manifest.NamedResource
	Path         string
	Root         string
	Applications map[manifest.NamedResource]manifest.DiscoveryRecord
	Replaced     bool
	Output       *store.Emission
	Input        *store.SourceArtifact
	claims       *manifest.DiscoveryIndex
	claimRoot    string
	covering     bool
}

// RootRecord retains only the coordinates used for root classification and support.
type RootRecord struct {
	Builder      string
	Authored     manifest.NamedResource
	Path         string
	Parent       manifest.NamedResource
	BuilderOwner manifest.NamedResource
}

// RootRecordFrom excludes declaration payloads from retained root evidence.
func RootRecordFrom(record *manifest.DiscoveryRecord) RootRecord {
	return RootRecord{
		Authored: record.Authored, Path: record.Path, Parent: record.Parent,
		Builder: record.Builder, BuilderOwner: record.BuilderOwner,
	}
}

// RootEvidence combines immutable discovery facts with captured current support.
type RootEvidence struct {
	rootSupport

	Native            *NativeRootFacts
	Identity          manifest.NamedResource
	StaticRecord      *RootRecord
	Occurrence        OccurrenceFacts
	InitialScope      *RootScopeFacts
	InitialOccurrence *OccurrenceFacts
	PreparedRoot      string
	EntryScope        *EntryScope
	BuiltChild        store.Child
	BuiltCurrent      bool
}

// Only these fields can change when selection enriches the physical evidence.
type rootSupport struct {
	Record            RootRecord
	Scope             RootScopeFacts
	Productions       []manifest.Production
	LiveProductions   []manifest.Production
	Declaration       manifest.BaseManifest
	Sources           [2]RootSourceSupport
	CoveringOwners    []RootCoveringOwner
	Supplied          bool
	Incoming          bool
	Needed            bool
	StaticOwner       bool
	DeclarationSource string
	Captured          bool
	Stale             bool
}

// References yields the occurrence's references in its effective namespace.
func (o *OccurrenceFacts) References(view manifest.ReferenceView) iter.Seq[manifest.Reference] {
	return func(yield func(manifest.Reference) bool) {
		o.walkReferences(view, yield)
	}
}

func (o *OccurrenceFacts) walkReferences(view manifest.ReferenceView, yield func(manifest.Reference) bool) bool {
	if o.Witness == nil && !o.CatalogKnown && o.Refs == nil && o.ImplicitGate == nil {
		return walkObjectReferences(o.EffectiveObject(), view, yield)
	}
	if view == manifest.ReferenceAll && o.ImplicitGate != nil {
		ref, _ := ResolveReferenceNamespace(*o.ImplicitGate, o.Identity.Namespace, replaceDefaultNamespace)
		if !yield(ref) {
			return false
		}
	}
	for i := range o.Refs {
		ref, _ := ResolveReferenceNamespace(o.Refs[i], o.Identity.Namespace, replaceDefaultNamespace)
		if !yield(ref) {
			return false
		}
	}
	return true
}

// ReferenceNamespacePolicy controls how an inherited reference namespace is applied.
type ReferenceNamespacePolicy uint8

const (
	replaceDefaultNamespace ReferenceNamespacePolicy = iota
	// RequireDefaultNamespace skips namespaced references that have no emission namespace.
	RequireDefaultNamespace
	// FillDefaultNamespace preserves a namespace that the template already resolved.
	FillDefaultNamespace
)

// ResolveReferenceNamespace returns a copy and reports whether the reference can be used.
//
//nolint:gocritic // A value parameter keeps the borrowed reference immutable.
func ResolveReferenceNamespace(
	ref manifest.Reference, namespace string, policy ReferenceNamespacePolicy,
) (manifest.Reference, bool) {
	if !ref.NamespaceDefault || policy == FillDefaultNamespace && ref.Namespace != "" {
		return ref, true
	}
	if policy == RequireDefaultNamespace {
		if !ref.NamedResource.KindInfo().Namespaced() {
			return ref, true
		}
		if namespace == "" {
			return ref, false
		}
	}
	ref.Namespace = namespace
	return ref, true
}
