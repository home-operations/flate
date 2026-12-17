package selection

import (
	"cmp"
	"context"
	"hash/maphash"
	"iter"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// Session publishes immutable decisions from guarded admission proposals.
type Session struct {
	store                   *store.Store
	facts                   census
	request                 Request
	mu                      sync.Mutex
	decision                atomic.Pointer[Decision]
	entry                   atomic.Pointer[EntryRoute]
	catalog                 atomic.Pointer[admissionCatalog]
	entryComparisonPending  bool
	entryComparisonComplete bool
	orderingComparison      []manifest.NamedResource
	comparisonOnly          bool
}

// DeferEntryComparison MUST precede dispatch of both trees.
func (s *Session) DeferEntryComparison(pair *EntryApplicationPair) {
	if s == nil || s.entryComparisonPending || pair == nil {
		return
	}
	for _, applications := range pair {
		if slices.ContainsFunc(
			applications,
			func(application ProjectedEntryApplication) bool { return application.Patched },
		) {
			s.entryComparisonPending = true
			return
		}
	}
}

// EntryComparisonPending reports whether root outputs are still being collected.
func (s *Session) EntryComparisonPending() bool { return s != nil && s.entryComparisonPending }

// ResolveEntryComparison MUST run after every render task in the pair drains.
func (s *Session) ResolveEntryComparison(compared bool) {
	s.entryComparisonPending, s.entryComparisonComplete = false, compared
}

// New MUST retain an admission session for every request.
func New(st *store.Store, facts census, request Request) (*Session, error) {
	s := &Session{store: st, facts: facts, request: request}
	s.decision.Store(
		&Decision{
			seed:         maphash.MakeSeed(),
			unrestricted: !request.Changed && request.AllRoots(),
			changedOnly:  request.Changed,
		},
	)
	return s, nil
}

// ComparesDeclarations MUST follow the immutable invocation request.
func (s *Session) ComparesDeclarations() bool {
	return s != nil && s.request.Changed
}

// Snapshot permits nil sessions and returns an immutable decision.
func (s *Session) Snapshot() *Decision {
	if s == nil {
		return nil
	}
	return s.decision.Load()
}

// DiscardConstruction ends an aborted invocation without changing accepted execution membership.
func (s *Session) DiscardConstruction() {
	if s == nil {
		return
	}
	s.mu.Lock()
	current := s.decision.Load()
	if !current.execution {
		s.decision.Store(
			&Decision{
				seed:         current.seed,
				revision:     current.revision + 1,
				unrestricted: current.unrestricted,
				changedOnly:  current.changedOnly,
			},
		)
	}
	s.mu.Unlock()
}

// Include MUST precede an execution's capture of a newly arrived identity.
func (s *Session) Include(id manifest.NamedResource, incoming ...manifest.BaseManifest) {
	if s == nil {
		return
	}
	decision := s.Snapshot()
	s.include(id, cmp.Or(incoming...), decision, decision)
}

func (s *Session) include(id manifest.NamedResource, incoming manifest.BaseManifest, previous, next *Decision) {
	if next.unrestricted {
		return
	}
	for {
		var demand store.Demand
		if next.execution {
			demand = next.demand(id)
		}
		if !next.execution && next.EvaluationOnly(id) {
			return
		}
		var indexedChanged bool
		if previous != next || incoming != nil {
			before, after := previous.IndexedAssessment(id), next.IndexedAssessment(id)
			indexedChanged = before != after || after &&
				(incoming != nil || previous.orderingDeclarations[id] != next.orderingDeclarations[id])
		}
		s.store.SetIncluded(id, next.execution && next.Assess(id), demand, store.InclusionEvidence{
			Incoming: incoming, IndexedChanged: indexedChanged,
		})
		current := s.Snapshot()
		if current == next {
			return
		}
		previous, next = next, current
	}
}

func (d *Decision) version() uint64 {
	if d == nil {
		return 0
	}
	return d.revision
}

// Admission is a temporary proposal computed outside execution-membership locks.
type Admission struct {
	Needed       []manifest.NamedResource
	Selected     []manifest.NamedResource
	Dirty        []manifest.NamedResource
	Ordinary     []manifest.NamedResource
	Fatal        []manifest.NamedResource
	Objects      []store.Child
	Blocked      []string
	Revision     uint64
	Namespaces   []string
	EntryReceipt *manifest.EntryApplication
	entry        *EntryRoute
	coordinate   entryCoordinate
	entryReads   *store.ReadSet
	scopes       entryScopeCapture
	owned        store.ReadSet
	inputStorage [2]store.Input
	reads        *store.ReadSet
	preparation  *Preparation
	local        *Preparation
	Request      PrepareRequest
	stale        bool
	reused       bool
	sources      []manifest.NamedResource
	demands      []Demand
	producers    []producerObligation
	lookups      []manifest.NamedResource

	materializers        []manifest.NamedResource
	producerOwner        *producerObligation
	ordering             map[manifest.NamedResource][]store.OrderingEdge
	orderingDeclarations map[manifest.NamedResource]orderingDeclaration
	occurrences          map[manifest.NamedResource]*occurrencePreparation
	packages             []nativePackage // Nil until nativePackages derives it; a derived empty list is non-nil.
}

// InputAdmission MUST expose only the effect that selection needs.
type InputAdmission uint8

// Admission effects MUST not expose data classification across the policy seam.
const (
	AvailableInput InputAdmission = iota + 1
	OptionalInput
	RequiredInput
)

type missingPolicy interface {
	Admission(*manifest.Reference, *store.ReferenceFacts) InputAdmission
}

// LookupSource identifies generated material and its known producer.
type LookupSource struct {
	Source, Materializer manifest.NamedResource
}

// PrepareRequest describes the evidence and selection intent for an admission proposal.
type PrepareRequest struct {
	construction      bool
	Preparation       **Preparation
	ContentReferences []manifest.Reference
	ReadHistory       func(context.Context, *Demand) (iter.Seq2[manifest.NamedResource, manifest.DiscoveryRecord], bool)
	Changes           *change.Set
	HistoryOwners     map[manifest.NamedResource][]manifest.SourceEvidence
	LookupSources     []LookupSource
	Acquired          []Acquisition
	// Missing MUST retain one immutable policy pointer across proposal retries.
	Missing missingPolicy
	// Generation MUST remain immutable until its preparation retires.
	Generation         []store.Child
	Owner              manifest.NamedResource
	Reads              *store.ReadSet
	Invocation         bool
	CompleteGeneration bool
	// AwaitEmission binds child activation to the pending store publication.
	AwaitEmission bool
	// LookupScope supplies an unpublished owner scope to a prerequisite proposal.
	LookupScope *EntryScope
	// OrderingCandidates asks for changed producer identities without publishing demand.
	OrderingCandidates []manifest.NamedResource
	History            map[manifest.NamedResource]struct {
		Records  iter.Seq2[manifest.NamedResource, manifest.DiscoveryRecord]
		Complete bool
	}
}

// Preparation MUST remain with one logical admission owner until its final consumer.
type Preparation struct {
	closure            admissionClosure
	evidence           *store.ReadSet
	completed          *retainedAdmission
	index              *manifest.DiscoveryIndex
	changes            *change.Set
	decision           *Decision
	invocation         bool
	completeGeneration bool
	awaitEmission      bool
	acquired           map[acquisitionKey]Acquisition
	occurrences        map[manifest.NamedResource]*occurrencePreparation
	matched            map[*store.ReadSet]bool
	publication        uint64

	producerOwner *producerObligation
}

type retainedAdmission struct {
	AdmissionResult

	Fatal    []manifest.NamedResource
	ordering map[manifest.NamedResource][]store.OrderingEdge
}

// Retire MUST follow every active proposal and preserve accepted store borrowers.
func (p *Preparation) Retire() {
	if p == nil {
		return
	}
	if p.closure.session != nil {
		p.closure.session.store.Retire(p.evidence)
	}
	*p = Preparation{}
}

// CommitStage separates construction admission from execution membership.
type CommitStage uint8

const (
	// Construction admits dependencies without execution membership.
	Construction CommitStage = iota
	// Execution commits the settled invocation selection.
	Execution
)

// Retire ends proposal payload access, preserving borrowed guards and identity results.
func (a *Admission) Retire() {
	if a == nil || a.preparation == nil {
		return
	}
	preparation := a.preparation
	preparation.closure.session.store.Retire(a.reads)
	clear(preparation.matched)
	local := a.local != nil && a.Request.Preparation == nil
	if preparation.closure.proposal == a {
		preparation.closure.objects, preparation.closure.proposal = nil, nil
	}
	a.reads, a.preparation, a.sources, a.Objects, a.demands, a.occurrences = nil, nil, nil, nil, nil, nil
	a.Request = PrepareRequest{}
	if local {
		preparation.Retire()
		a.local = nil
	}
}

type admissionReader interface {
	SourceAdmission(manifest.NamedResource, manifest.NamedResource) bool
	Lookup(manifest.NamedResource) (manifest.BaseManifest, store.DeclarationPolicy)
	WorkScope() manifest.WorkScope
	GetObject(manifest.NamedResource) manifest.BaseManifest
	GetDeclaration(manifest.NamedResource) manifest.BaseManifest
	HasDeclaration(manifest.NamedResource) bool
	ReferenceFacts(manifest.NamedResource, *manifest.DiscoveryIndex, manifest.NamedResource) store.ReferenceFacts
	GetArtifact(manifest.NamedResource, store.ArtifactRead) store.Artifact
	GetStatus(manifest.NamedResource) (store.StatusInfo, bool)
	Productions(manifest.NamedResource, *manifest.DiscoveryIndex) []manifest.Production
	IncomingProductions(store.Child, *manifest.DiscoveryIndex) []manifest.Production
	DeclarationDocument(manifest.NamedResource) (manifest.BaseManifest, map[string]any)
	EmissionChildren(manifest.NamedResource) []store.Child
	ListObjects(string, string) []manifest.BaseManifest
	MaterializerObjects(string, string) []manifest.BaseManifest
	ListProductionCandidates(
		string,
		string,
		*manifest.DiscoveryIndex,
		map[manifest.NamedResource]bool,
	) []manifest.BaseManifest
}

// Demand borrows its artifact and capture until the successor preparation consumes its acquisition.
type Demand struct {
	Identity    manifest.NamedResource
	Occurrence  OccurrenceFacts
	Application OccurrenceID
	Source      manifest.NamedResource
	Root        string
	History     bool
	Materialize bool
	Artifact    *store.SourceArtifact
	Reads       *store.ReadSet
	Witness     manifest.BaseManifest
}

// Acquisition borrows an exact driver's result until its preparation consumes it.
type Acquisition struct {
	Demand    Demand
	Child     store.Child
	Root      string
	Available bool
	Reads     *store.ReadSet
}

type acquisitionKey struct {
	declarationIdentity

	identity, source     manifest.NamedResource
	application          OccurrenceID
	root                 string
	history, materialize bool
	witness              manifest.BaseManifest
}

func (d *Demand) key() acquisitionKey {
	return acquisitionKey{
		declarationIdentity: occurrenceIdentity(&d.Occurrence, d.Artifact),
		identity:            d.Identity, source: d.Source, application: d.Application,
		root: d.Root, history: d.History, materialize: d.Materialize, witness: d.Witness,
	}
}

// Occurrence consumers MUST capture source admission before borrowing the parsed document.
func (a *Acquisition) fixedOccurrence() bool {
	return a.Available && a.Child.Obj != nil && a.Demand.Artifact != nil &&
		a.Demand.Occurrence.Identity != (manifest.NamedResource{})
}

func (p *Preparation) acceptAcquired(acquired []Acquisition) {
	clear(p.matched)
	for i := range acquired {
		result := acquired[i]
		if result.Reads == nil {
			result.Reads = result.Demand.Reads
		}
		if result.fixedOccurrence() {
			result.Reads, result.Demand.Reads = nil, nil
		} else if !result.Reads.Valid() || !result.Demand.Reads.Valid() {
			continue
		}
		if p.acquired == nil {
			p.acquired = make(map[acquisitionKey]Acquisition, len(acquired))
		}
		p.acquired[result.Demand.key()] = result
	}
}

func (p *Preparation) acquisition(demand *Demand, reads *store.ReadSet) (Acquisition, bool) {
	key := demand.key()
	result, known := p.acquired[key]
	if !known || result.fixedOccurrence() {
		return result, known
	}
	// Physical root resolution depends only on the exact source generation in the key.
	if !demand.History || demand.Root == "" {
		if !result.Reads.Valid() || !result.Demand.Reads.Valid() {
			delete(p.acquired, key)
			return Acquisition{}, false
		}
		if !p.matchesAcquisition(reads, result.Reads) {
			delete(p.acquired, key)
			return Acquisition{}, false
		}
	}
	result.Reads, result.Demand.Reads = reads, reads
	p.acquired[key] = result
	return result, true
}

// EntryPrerequisites retain ordering declarations past the proposal without granting render demand.
func (a *Admission) EntryPrerequisites() map[manifest.NamedResource]bool {
	var prerequisites map[manifest.NamedResource]bool
	for i := range a.Request.Generation {
		child := a.Request.Generation[i].Obj
		if child == nil {
			continue
		}
		id := child.Named()
		role := a.preparation.closure.role(id)
		if role.readiness && !role.ordinary {
			if prerequisites == nil {
				prerequisites = make(map[manifest.NamedResource]bool)
			}
			prerequisites[id] = true
		}
	}
	return prerequisites
}

// Demands borrow proposal storage until Retire.
func (a *Admission) Demands() iter.Seq[Demand] {
	return func(yield func(Demand) bool) {
		for i := range a.demands {
			if !yield(a.demands[i]) {
				return
			}
		}
	}
}

func (s *Session) publish(proposal *Admission, current, next *Decision) bool {
	s.mu.Lock()
	valid := proposal.reads.Valid() && s.guardCurrent(proposal) &&
		s.decision.Load() == current && proposal.Revision == current.version()
	if valid {
		s.decision.Store(next)
	}
	s.mu.Unlock()
	return valid
}

func (a *Admission) accept(stage CommitStage, decision *Decision) {
	a.Revision = decision.version()
	if len(a.occurrences) != 0 {
		if a.preparation.occurrences == nil {
			a.preparation.occurrences = a.occurrences
		} else {
			maps.Copy(a.preparation.occurrences, a.occurrences)
		}
	}
	if stage == Execution {
		a.preparation.completed = &retainedAdmission{
			AdmissionResult: a.observations(),
			Fatal:           a.Fatal,
			ordering:        a.ordering,
		}
		a.preparation.index = a.preparation.closure.facts.SelectionIndex()
		a.preparation.changes = a.Request.Changes
		a.preparation.decision = decision
		a.preparation.invocation = a.Request.Invocation
		a.preparation.completeGeneration = a.Request.CompleteGeneration
		a.preparation.awaitEmission = a.Request.AwaitEmission
	}
	a.Retire()
}

func (s *Session) guardCurrent(a *Admission) bool {
	return !a.stale && (a.Request.Reads == nil || a.Request.Reads.Valid()) &&
		a.entry == s.entry.Load() &&
		a.entryReads.Valid() && a.scopes.current()
}

func (a *Admission) admitObjects(ctx context.Context, session *Session) bool {
	if !a.reused && len(a.Objects) != 0 {
		return a.reads.AdmitSelection(ctx, a.Objects, a.sources, func() bool {
			return session.guardCurrent(a)
		})
	}
	return ctx.Err() == nil && a.reads.Valid() && session.guardCurrent(a)
}

//nolint:gocritic // The queued demand retains an independent immutable snapshot.
func (c *admissionClosure) acquire(demand Demand) (Acquisition, bool) {
	demand.Reads = c.proposal.reads
	if result, known := c.proposal.preparation.acquisition(&demand, c.proposal.reads); known {
		return result, true
	}
	key := demand.key()
	for i := range c.proposal.demands {
		if c.proposal.demands[i].key() == key {
			return Acquisition{}, false
		}
	}
	c.proposal.demands = append(c.proposal.demands, demand)
	return Acquisition{}, false
}

func (p *Preparation) matchesAcquisition(reads, captured *store.ReadSet) bool {
	if captured == reads {
		return true
	}
	if matched, known := p.matched[captured]; known {
		return matched
	}
	matched := captured == nil || reads.Matches(captured)
	if p.matched == nil {
		p.matched = make(map[*store.ReadSet]bool)
	}
	p.matched[captured] = matched
	return matched
}
