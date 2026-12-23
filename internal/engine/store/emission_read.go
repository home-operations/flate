package store

import (
	"cmp"
	"iter"
	"slices"

	"github.com/home-operations/flate/pkg/manifest"
)

// ReportHidden classifies the coherent representative's auxiliary provenance.
func (s *Store) ReportHidden(id manifest.NamedResource) bool {
	return !s.Policy(id).Report
}

func (sh *shard) reportHiddenLocked(id manifest.NamedResource) bool {
	return !sh.policyLocked(id).Report
}

// EmissionOwner returns the generated producer supplying the representative for id.
// Static, hidden or absent representatives have an empty owner. This individual
// read does not form an atomic pair with a separate GetEmission call.
func (s *Store) EmissionOwner(id manifest.NamedResource) manifest.NamedResource {
	sh := s.shardFor(id)
	sh.mu.RLock()
	var view capture
	sh.captureLocked(id, new(sh.cells[id]), &view)
	sh.mu.RUnlock()
	if view.owner != nil {
		return view.owner.id
	}
	return manifest.NamedResource{}
}

// GetDeclaration returns the effective input authorized by static or accepted support.
func (s *Store) GetDeclaration(id manifest.NamedResource) manifest.BaseManifest {
	obj, _ := s.DeclarationDocument(id)
	return obj
}

// HasDeclaration reports whether static or accepted support authorizes the declaration.
func (s *Store) HasDeclaration(id manifest.NamedResource) bool { return s.GetDeclaration(id) != nil }

// Withheld distinguishes a hidden file from a missing one because re-adding the file can mask its owner's output.
func (s *Store) Withheld(id manifest.NamedResource) bool {
	sh := s.shardFor(id)
	sh.mu.RLock()
	cell := sh.cells[id]
	sh.mu.RUnlock()
	return cell.hidden && cell.static != nil
}

// RawDeclarationAuthority reports whether the indexed file can supply the declaration.
// Raw self evidence MUST NOT override another builder's transformed declaration.
func RawDeclarationAuthority(index *manifest.DiscoveryIndex, id manifest.NamedResource, classified bool) bool {
	record, _ := index.Lookup(id)
	return rawDeclarationAuthority(&record, id, manifest.NamedResource{}, classified)
}

func rawDeclarationAuthority(
	record *manifest.DiscoveryRecord,
	id, source manifest.NamedResource,
	classified bool,
) bool {
	self := rawSelf(record, id)
	if source == (manifest.NamedResource{}) && self && (classified || len(record.Productions) == 0) {
		return true
	}
	return slices.ContainsFunc(record.Productions, func(p manifest.Production) bool {
		return rawProductionAuthority(&p, id, source, self)
	})
}

// GetEmission borrows valid accepted inventory and binds an attempt to its current input.
// The captured document remains available while declaration authority is parked.
// Render identity is available through Emission.Replay.
// OutputReads preserves validity evidence for withdrawal without exposing invalid inventory.
// Returned slices and their contents MUST be copied before mutation.
func (s *Store) GetEmission(id manifest.NamedResource) (manifest.BaseManifest, map[string]any, Emission) {
	return s.getEmission(nil, id)
}

func (s *Store) getEmission(
	reads *ReadSet,
	id manifest.NamedResource,
) (manifest.BaseManifest, map[string]any, Emission) {
	var obj manifest.BaseManifest
	var view capture
	if reads != nil {
		obj = reads.GetDeclaration(id)
		view = reads.input(id).view
	}
	sh := s.shardFor(id)
	sh.mu.RLock()
	if reads == nil {
		sh.captureLocked(id, new(sh.cells[id]), &view)
	}
	head := sh.cells[id].links
	prev := sh.visibleEmissionLocked(id, nil)
	sh.mu.RUnlock()
	if reads == nil {
		obj = new(view).declaration()
	}
	e := Emission{
		Reads:    reads,
		input:    obj,
		inputDoc: view.child.Doc,
		previous: prev,
		inputHead: inputStamp{
			owner:      view.owner,
			generation: view.generation,
			revision:   view.revision,
			binding:    view.source,
		},
	}
	if view.child.VisibleGeneration && obj != nil && manifest.KindOf(obj).Structural {
		e.syncOwnerKeys = obj.EmissionPolicy().OwnerKeys
	}
	if head != nil {
		e.renderCache = &head.rendered
	}
	if prev != nil {
		e.OutputReads = prev.OutputReads
		if prev.validOutput() {
			e.Children = prev.Children
			e.Manifests = prev.Manifests
			e.Originals = prev.Originals
			e.documentOwners = prev.documentOwners
			e.Unreadable = prev.Unreadable
			if reads == nil || prev.Reads == reads {
				e.Failures = prev.Failures
			}
			e.Render = prev.Render
		}
	}
	if obj == nil {
		return nil, view.child.Doc, e
	}
	if c := s.coverage[id]; c != nil {
		e.coverage = c.records
	}
	e.bindSource(s, obj, reads)
	return obj, view.child.Doc, e
}

// ReferenceFacts MUST retain selected warnings and the original data before supply.
type ReferenceFacts struct {
	Data, Original              manifest.Data
	Declared                    bool
	Keys                        manifest.KeySet
	Warnings                    []manifest.Warning
	Materializers               []manifest.NamedResource
	Generated, Offline, Private bool
	Accepted                    bool
	// Private preparation MUST remain distinct from authored-consumer input authority.
	Prepared      bool
	Productions   []manifest.Production
	ReferenceData []manifest.ReferenceData
}

// Productions merges discovery evidence with accepted reverse memberships into a read-only snapshot.
func (s *Store) Productions(id manifest.NamedResource, index *manifest.DiscoveryIndex) []manifest.Production {
	var result productionResult
	s.visitProductions(id, index, &result)
	return result.out
}

// IncomingProductions projects prospective evidence without the stored target's state.
//
//nolint:gocritic // The SDK query accepts a value snapshot independent of caller storage.
func (s *Store) IncomingProductions(child Child, index *manifest.DiscoveryIndex) []manifest.Production {
	result := productionResult{incoming: &child}
	s.visitProductions(child.Obj.Named(), index, &result)
	return result.out
}

// ReferenceFacts selects visible data and source-qualified production evidence.
func (s *Store) ReferenceFacts(
	id manifest.NamedResource,
	index *manifest.DiscoveryIndex,

	consumer manifest.NamedResource,
) ReferenceFacts {
	if index == nil {
		index = s.index.Load()
	}
	result := productionResult{facts: true}
	s.visitProductions(id, index, &result)
	var candidates []manifest.ReferenceData
	if len(result.out) != 0 {
		candidates = s.referenceData(id, index, result.out, nil)
	}
	facts := ReferenceFacts{
		Data:          result.data,
		Warnings:      result.warnings,
		Accepted:      result.accepted,
		Productions:   result.out,
		ReferenceData: candidates,
	}
	return facts.resolve(
		id,

		&referenceResolution{index: index, consumer: consumer, reference: result.reference},
	)
}

func (s *Store) referenceData(
	id manifest.NamedResource,
	index *manifest.DiscoveryIndex,
	productions []manifest.Production,
	reads *ReadSet,
) []manifest.ReferenceData {
	if index == nil {
		index = s.index.Load()
	}
	records := referenceRecords(index, id)
	var out []manifest.ReferenceData
	for _, candidates := range records {
		for i := range candidates {
			candidate := &candidates[i]
			if !slices.Contains(productions, candidate.Production) {
				continue
			}
			if projected, valid := s.recordReferenceData(id, reads, candidate); valid {
				out = append(out, projected)
			}
		}
	}
	{
		pValues2 := productions
		for pIndex2 := range pValues2 {
			p := pValues2[pIndex2]
			if p.Declaration == (manifest.NamedResource{}) ||
				slices.ContainsFunc(records[0], func(c manifest.ReferenceData) bool { return c.Production == p }) ||
				slices.ContainsFunc(records[1], func(c manifest.ReferenceData) bool { return c.Production == p }) {
				continue
			}
			if candidate, valid := s.projectReferenceData(id, reads, &manifest.ReferenceData{Production: p}); valid {
				out = append(out, candidate)
			}
		}
	}
	return out
}

func (s *Store) recordReferenceData(
	id manifest.NamedResource,
	reads *ReadSet,
	value *manifest.ReferenceData,
) (manifest.ReferenceData, bool) {
	candidate, valid := s.sourceQualifiedReferenceData(reads, value)
	if !valid {
		if candidate.Production.Declaration == (manifest.NamedResource{}) {
			return candidate, false
		}
		candidate.Keys, candidate.OfflineData = manifest.KeySet{}, nil
	}
	return s.projectReferenceData(id, reads, &candidate)
}

func (s *Store) projectReferenceData(
	id manifest.NamedResource,
	reads *ReadSet,
	value *manifest.ReferenceData,
) (manifest.ReferenceData, bool) {
	candidate, valid := s.declaredReferenceData(id, reads, value)
	if !valid {
		return candidate, false
	}
	if object, ok := candidate.OfflineData.(manifest.BaseManifest); ok && object.Named().Namespace != id.Namespace {
		//nolint:errcheck // Namespace projection retains the source Data implementation and its assertion contract.
		candidate.OfflineData = object.WithNamespace(id.Namespace).(manifest.Data)
	}
	return candidate, true
}

// Parent MUST prefer indexed structure over accepted rendered relations.
func (s *Store) Parent(id manifest.NamedResource, index *manifest.DiscoveryIndex) (manifest.NamedResource, bool) {
	if index == nil {
		index = s.index.Load()
	}
	if record, _ := index.Lookup(id); record.Parent != (manifest.NamedResource{}) {
		return record.Parent, true
	}
	result := productionResult{parentOnly: true}
	s.visitProductions(id, index, &result)
	return result.parent, result.parent != (manifest.NamedResource{})
}

// RenderedParents MUST exclude self relations and retain every accepted producer.
func (s *Store) RenderedParents(
	id manifest.NamedResource,
	index *manifest.DiscoveryIndex,
) iter.Seq[manifest.NamedResource] {
	return func(yield func(manifest.NamedResource) bool) {
		result := productionResult{parentOnly: true, allParents: true}
		s.visitProductions(id, index, &result)
		slices.SortFunc(result.parents, manifest.NamedResource.Compare)
		for _, parent := range slices.Compact(result.parents) {
			if !yield(parent) {
				return
			}
		}
	}
}

// SourceAdmission rejects initial source support after accepted ownership retires it.
func (s *Store) SourceAdmission(id, source manifest.NamedResource) bool {
	result := productionResult{source: source, open: true}
	s.visitProductions(id, nil, &result)
	return result.open
}

type productionResult struct {
	source        manifest.NamedResource
	open          bool
	qualified     bool
	sourceSupport bool
	provisional   bool
	retiredStatic bool
	hideEvidence  bool
	reference     *Declaration
	data          manifest.Data
	warnings      []manifest.Warning
	out           []manifest.Production
	id            manifest.NamedResource
	parent        manifest.NamedResource
	matched       int
	facts         bool
	accepted      bool
	owned         bool
	parentOnly    bool
	allParents    bool
	parents       []manifest.NamedResource
	reads         *ReadSet
	captureTarget bool
	incoming      *Child
	watch         bool
	retainOmitted bool
}

func (r *productionResult) add(p *manifest.Production) {
	if r.source != (manifest.NamedResource{}) {
		return
	}
	if r.parentOnly {
		if p.Owner != (manifest.NamedResource{}) && p.Owner != r.id && p.Authored == (manifest.NamedResource{}) &&
			p.Declaration == (manifest.NamedResource{}) {
			if r.allParents {
				r.parents = append(r.parents, p.Owner)
			} else if r.parent == (manifest.NamedResource{}) || p.Owner.Compare(r.parent) < 0 {
				r.parent = p.Owner
			}
		}
		return
	}
	if !r.owned && r.matched < len(r.out) && (&r.out[r.matched] == p || r.out[r.matched] == *p) {
		r.matched++
		return
	}
	if !r.owned {
		if slices.Contains(r.out[:r.matched], *p) {
			return
		}
		r.out = slices.Clone(r.out[:r.matched])
		r.owned = true
	}
	r.out = append(r.out, *p)
}

// result MUST be fresh for each traversal.
func (s *Store) visitProductions(id manifest.NamedResource, index *manifest.DiscoveryIndex, result *productionResult) {
	reads := result.reads
	if reads != nil && result.captureTarget {
		reads.GetObject(id)
	}
	if index == nil {
		index = s.index.Load()
	}
	var evidence, bare []manifest.Production
	if index != nil {
		record := index.Records[id]
		bareRecord := bareDiscoveryRecord(index, id)
		evidence, bare = record.Productions, bareRecord.Productions
		support := s.classifySourceSupport(id, result.source, &record, &bareRecord)
		result.provisional, result.sourceSupport = support.provisional, support.retained
		if reads != nil && result.captureTarget && len(bare) != 0 {
			key := id
			key.Namespace = ""
			reads.GetObject(key)
		}
	}
	if result.incoming != nil {
		incoming := result.incomingProductions(id, reads, bare)
		evidence, bare = incoming.evidence, incoming.bare
	}
	var storage [1]manifest.NamedResource
	retired := storage[:0]
	visit := func(p *manifest.Production) bool {
		if binding := result.addVisibleProduction(s, p); binding != nil && productionRetiresSource(p, true) {
			retired = append(retired, binding.source)
		}
		return true
	}
	result.out, result.id = evidence, id
	sh := s.shardFor(id)
	sh.mu.RLock()
	result.classifyTarget(new(sh.cells[id]))
	for i := range evidence {
		if result.incoming == nil {
			visit(&evidence[i])
		} else {
			result.add(&evidence[i])
		}
	}
	s.visitBareProductions(id, [2][]manifest.Production{evidence, bare}, result.incoming != nil, visit)
	if result.facts {
		result.captureReferenceLocked(sh, id)
	}
	if result.incoming == nil {
		sh.addProductionMembers(id, result, reads)
	}
	sh.mu.RUnlock()
	if reads != nil {
		reads.activateProducers()
	}
	result.finishProductions()
	result.retireShadowedFiles(retired)
}

func (r *productionResult) classifyTarget(cell *objectCell) {
	r.qualified = cell.static != nil &&
		(cell.classified && cell.binding != nil && cell.binding.Ref.NamedResource == r.source ||
			r.provisional && r.source == manifest.BootstrapSourceID)
	if r.qualified && cell.retired {
		r.open = false
	}
	if r.incoming != nil {
		return
	}
	hidden := cell.hidden && cell.reference == nil
	r.retiredStatic = hidden || cell.static != nil && cell.retired && (r.provisional || cell.classified)
	// Retiring source-bound bytes MUST leave other producers' predictions eligible.
	r.hideEvidence = hidden && (!cell.retired || !cell.classified || cell.binding == nil)
}

func sameProductionContext(
	coverage map[manifest.NamedResource]*contributor,
	aValue *manifest.Production,
	bValue *manifest.Production,
) bool {
	a := *aValue
	b := *bValue
	if a.Source != b.Source {
		return false
	}
	ac, bc := coverage[a.Owner], coverage[b.Owner]
	return ac == nil || bc == nil || ac.binding(a.Source).equal(bc.binding(b.Source))
}

//nolint:gocritic // The slices callback contract requires value parameters.
func compareProduction(a, b manifest.Production) int {
	return cmp.Or(a.Owner.Compare(b.Owner), a.Declaration.Compare(b.Declaration),
		a.Source.Compare(b.Source), a.Authored.Compare(b.Authored),
		cmp.Compare(a.Path, b.Path), cmp.Compare(a.File, b.File))
}

// SetDiscoveryIndex installs frozen source-qualified evidence before reconciliation.
// Discovery is never rebuilt on the render path.
func (s *Store) SetDiscoveryIndex(index *manifest.DiscoveryIndex) {
	if index == nil || s.index.Load() != nil {
		return
	}
	coverage := s.discoveryCoverage(index)
	for _, contributor := range coverage {
		slices.SortFunc(contributor.records, func(a, b footprint) int { return a.id.Compare(b.id) })
	}
	s.lockAll()
	s.installDiscoveryCoverageLocked(index, coverage)
	s.unlockAll()
}

func (e *Emission) bindSource(s *Store, obj manifest.BaseManifest, reads *ReadSet) {
	getArtifact := s.GetArtifact
	if reads != nil {
		getArtifact = reads.GetArtifact
	}
	for ref := range manifest.References(obj, manifest.ReferenceRelations) {
		if ref.BindsSource() {
			e.binding.source = ref.NamedResource
			break
		}
	}
	if binding := sourcePathBinding(obj, getArtifact); binding.artifact != nil {
		e.binding = binding
		return
	}
	if e.binding.source == (manifest.NamedResource{}) {
		e.binding.source = s.coverage[obj.Named()].unambiguousSource()
	}
	if e.binding.source != (manifest.NamedResource{}) {
		e.binding = bindSourceArtifact(e.binding.source, getArtifact)
	}
}

func bindSourceArtifact(
	source manifest.NamedResource,
	getArtifact func(manifest.NamedResource, ArtifactRead) Artifact,
) sourceBinding {
	artifact, _ := getArtifact(source, ArtifactContent).(*SourceArtifact)
	return sourceBinding{source: source, artifact: artifact}
}

func sourcePathBinding(
	obj manifest.BaseManifest,
	getArtifact func(manifest.NamedResource, ArtifactRead) Artifact,
) sourceBinding {
	if obj == nil {
		return sourceBinding{}
	}
	source, _, applies := obj.SourcePath()
	if !applies {
		return sourceBinding{}
	}
	binding := bindSourceArtifact(source, getArtifact)
	if binding.artifact == nil {
		return sourceBinding{}
	}
	return binding
}

func (s *Store) discoveryCoverage(index *manifest.DiscoveryIndex) map[manifest.NamedResource]*contributor {
	coverage := map[manifest.NamedResource]*contributor{}
	//nolint:gocritic // Map iteration supplies value snapshots without an additional lookup.
	for id, r := range index.Records {
		if len(r.Productions) == 0 {
			continue
		}
		record := footprint{
			id: id, record: r,
			independent: rawDeclarationAuthority(&r, id, manifest.NamedResource{}, false),
			classified:  rawDeclarationAuthority(&r, id, manifest.NamedResource{}, true),
		}
		s.addDiscoveryCoverage(index, coverage, &record)
	}
	return coverage
}

func (s *Store) installDiscoveryCoverageLocked(
	index *manifest.DiscoveryIndex,
	coverage map[manifest.NamedResource]*contributor,
) {
	if s.index.Load() == nil {
		// Every non-independent declaration MUST occur in a contributor footprint.
		for owner, c := range coverage {
			{
				recordValues := c.records
				for recordIndex := range recordValues {
					record := recordValues[recordIndex]
					sh := s.shardFor(record.id)
					if cell, exists := sh.cells[record.id]; exists {
						cell.independent = record.independent
						cell.classified = cell.classified && record.classified
						sh.cells[record.id] = cell
					}
				}
			}
			sh := s.shardFor(owner)
			slot := sh.slots[owner]
			if slot == nil {
				slot = &producerSlot{id: owner, links: sh.newHeadLocked(0)}
				slot.visible.Store(sh.objectLocked(owner) != nil)
				slot.hidden.Store(sh.cells[owner].hidden)
				sh.slots[owner] = slot
			}
			c.slot = slot
		}
		s.coverage = coverage
		s.index.Store(index)
	}
}

func (s *Store) addDiscoveryCoverage(
	index *manifest.DiscoveryIndex,
	coverage map[manifest.NamedResource]*contributor,
	record *footprint,
) {
	id, r := record.id, &record.record
	{
		pValues5 := r.Productions
		for pIndex4 := range pValues5 {
			p := pValues5[pIndex4]
			if p.Owner == (manifest.NamedResource{}) || p.Owner == id {
				continue
			}
			c := coverage[p.Owner]
			if c == nil {
				c = &contributor{bindings: map[manifest.NamedResource]*sourceBinding{}}
				coverage[p.Owner] = c
			}
			if c.binding(p.Source) == nil {
				c.bindings[p.Source] = new(s.discoveryBinding(index, p.Owner, p.Source))
			}
			c.declaredOutputs = c.declaredOutputs || p.Declaration != (manifest.NamedResource{}) && p.Declaration != id
			c.directOutputs = c.directOutputs || directOutput(&p)
			// Each identity is visited once, so repeated owner evidence can only match the tail.
			if len(c.records) == 0 || c.records[len(c.records)-1].id != id {
				c.records = append(c.records, *record)
			}
		}
	}
}

func (r *productionResult) finishProductions() {
	if !r.owned {
		r.out = r.out[:r.matched]
		for i := 1; i < len(r.out); i++ {
			if compareProduction(r.out[i-1], r.out[i]) >= 0 {
				r.out = slices.Clone(r.out)
				r.owned = true
				break
			}
		}
	}
	if r.owned {
		slices.SortFunc(r.out, compareProduction)
		r.out = slices.Compact(r.out)
	}
}

func (sh *shard) addProductionMembers(
	id manifest.NamedResource,
	result *productionResult,
	reads *ReadSet,
) {
	cell := sh.cells[id]
	if cell.hidden && cell.reference == nil {
		return
	}
	cell.addBoundProductions(result, sh.generatedDeclarations[id])
	for _, m := range sh.members[id] {
		e := m.slot.current.Load()
		if reads != nil {
			reads.sample(id, m.slot, e, result.watch)
		}
		if !m.slot.visible.Load() {
			continue
		}
		entry := &e.entries[m.position]
		if m.declaration {
			p := manifest.Production{
				Owner:       m.slot.id,
				Declaration: entry.child.Obj.Named(),
				Source:      entry.binding.source,
			}
			result.add(&p)
			continue
		}
		if !slices.ContainsFunc(
			entry.child.Productions,
			func(p manifest.Production) bool { return p.Owner == m.slot.id },
		) {
			p := manifest.Production{Owner: m.slot.id, Source: entry.binding.source}
			result.add(&p)
		}
		for i := range entry.child.Productions {
			result.add(&entry.child.Productions[i])
		}
	}
}

// A directly bound declaration can precede its discovery record.
func (c *objectCell) addBoundProductions(result *productionResult, generated *Child) {
	if result.retiredStatic || c.static == nil || c.binding == nil || !c.bound() {
		return
	}
	if generated != nil {
		for i := range generated.Productions {
			result.add(&generated.Productions[i])
		}
		return
	}
	if len(result.out) == 0 && c.support == nil {
		result.add(&manifest.Production{Source: c.binding.Ref.NamedResource})
	}
}

func (s *Store) visitBareProductions(
	id manifest.NamedResource,
	productions [2][]manifest.Production,
	incoming bool,
	yield func(*manifest.Production) bool,
) {
	evidence, bare := productions[0], productions[1]
	sameFamily := func(a, b manifest.Production) bool {
		return a.Source == b.Source &&
			(incoming || a.Path == "" || a.File == b.File && a.Authored == b.Authored)
	}
	var first *manifest.Production
	for i := range bare {
		p := &bare[i]
		if bareProductionExcluded(p, id) {
			continue
		}
		matches := slices.ContainsFunc(evidence, func(e manifest.Production) bool {
			return sameFamily(e, *p) && sameProductionContext(s.coverage, new(e), p)
		})
		if len(evidence) == 0 {
			matches = first == nil ||
				sameFamily(*first, *p) && sameProductionContext(s.coverage, first, p)
		}
		if !matches && !slices.ContainsFunc(bare[:i], func(e manifest.Production) bool {
			return e.Path != "" && e.Authored.Namespace == "" && sameFamily(e, *p) &&
				s.coverage[e.Owner] == nil &&
				(len(evidence) == 0 && sameFamily(*first, e) || slices.ContainsFunc(evidence, func(d manifest.Production) bool {
					return sameFamily(d, e)
				}))
		}) {
			continue
		}
		first = cmp.Or(first, p)
		if !yield(p) {
			return
		}
	}
}

func (r *productionResult) addVisibleProduction(s *Store, p *manifest.Production) *sourceBinding {
	id := r.id
	var omitted, pendingProduction bool
	if c := s.coverage[p.Owner]; c != nil {
		accepted, binding := c.slot.current.Load(), c.binding(p.Source)
		if reads := r.reads; reads != nil {
			reads.sample(id, c.slot, accepted, r.watch)
		}
		coverage := accepted.productionCoverage(p, binding, r.source, r.sourceSupport)
		omitted = coverage != coverageNone
		if coverage == coverageRetired && r.source != (manifest.NamedResource{}) {
			r.open = r.open && r.qualified
		}
		otherDeclaration := p.Declaration != (manifest.NamedResource{}) && p.Declaration != id
		switch {
		case c.slot.hidden.Load():
			return nil
		case omitted && (!r.retainOmitted || otherDeclaration):
			return binding
		}
		pendingProduction = r.hideEvidence && !omitted && binding.bound() &&
			s.projectionNeedsProducer(id, p)
	}
	externalOwner := p.Owner != (manifest.NamedResource{}) && p.Owner != id
	visible := !r.hideEvidence || pendingProduction
	if omitted || visible && (!r.retiredStatic || externalOwner) {
		r.add(p)
	}
	return nil
}

type incomingProductionEvidence struct {
	evidence []manifest.Production
	bare     []manifest.Production
}

func (r *productionResult) incomingProductions(
	id manifest.NamedResource,
	reads *ReadSet,
	bare []manifest.Production,
) incomingProductionEvidence {
	evidence := r.incoming.Productions
	if len(evidence) == 0 || slices.ContainsFunc(evidence, func(p manifest.Production) bool {
		return p.Path != "" && manifest.Resolve(p.Authored, id.Namespace, "") == id
	}) {
		bare = nil
	}
	if reads != nil {
		for _, productions := range [2][]manifest.Production{evidence, bare} {
			{
				pValues3 := productions
				for pIndex3 := range pValues3 {
					p := pValues3[pIndex3]
					reads.GetArtifact(p.Source, ArtifactContent)
				}
			}
		}
	}
	return incomingProductionEvidence{evidence: evidence, bare: bare}
}

func bareProductionExcluded(pValue *manifest.Production, id manifest.NamedResource) bool {
	p := *pValue
	return p.Path == "" || p.Authored.Namespace != "" ||
		p.Authored != (manifest.NamedResource{}) && manifest.Resolve(p.Authored, id.Namespace, "") != id
}

func (s *Store) declaredReferenceData(
	id manifest.NamedResource,
	reads *ReadSet,
	candidateValue *manifest.ReferenceData,
) (manifest.ReferenceData, bool) {
	candidate := *candidateValue
	p := candidate.Production
	if p.Declaration == (manifest.NamedResource{}) {
		return candidate, true
	}
	view := s.captureReferenceDeclaration(reads, new(p))
	object := view.child.Obj
	if object == nil {
		return candidate, true
	}
	candidate.Keys = manifest.KeySet{}
	binding := view.source
	if (view.owner == nil || view.owner.id == p.Owner) &&
		(p.Source == (manifest.NamedResource{}) || binding.source == (manifest.NamedResource{}) || p.Source == binding.source) {
		for _, target := range manifest.ProducerTargets(object, id) {
			if target.NamedResource == id {
				candidate.Keys = target.Keys
				return candidate, true
			}
		}
	}
	return candidate, false
}

func (s *Store) captureReferenceDeclaration(reads *ReadSet, pValue *manifest.Production) capture {
	p := *pValue
	var view capture
	if reads != nil {
		reads.GetObject(p.Declaration)
		view = reads.input(p.Declaration).view
	} else {
		sh := s.shardFor(p.Declaration)
		sh.mu.RLock()
		sh.captureLocked(p.Declaration, new(sh.cells[p.Declaration]), &view)
		sh.mu.RUnlock()
	}
	return view
}

func (s *Store) sourceQualifiedReferenceData(
	reads *ReadSet,
	candidateValue *manifest.ReferenceData,
) (manifest.ReferenceData, bool) {
	candidate := *candidateValue
	getArtifact := s.GetArtifact
	if reads != nil {
		getArtifact = reads.GetArtifact
	}
	p := candidate.Production
	if frozen := s.coverage[p.Owner].binding(p.Source); frozen != nil && frozen.artifact != nil {
		binding := bindSourceArtifact(frozen.source, getArtifact)
		if !frozen.equal(&binding) {
			return candidate, false
		}
	}
	return candidate, true
}

func referenceRecords(index *manifest.DiscoveryIndex, id manifest.NamedResource) [2][]manifest.ReferenceData {
	var records [2][]manifest.ReferenceData
	if index != nil {
		records[0] = index.Records[id].ReferenceData
		if id.Namespace != "" {
			bare := id
			bare.Namespace = ""
			records[1] = index.Records[bare].ReferenceData
		}
	}
	return records
}

func (r *productionResult) captureReferenceLocked(sh *shard, id manifest.NamedResource) {
	var view capture
	sh.captureLocked(id, new(sh.cells[id]), &view)
	if view.child.policy.Root {
		r.data, _ = view.child.Obj.(manifest.Data)
		r.warnings = view.child.Warnings
	}
	r.reference = view.reference
	r.accepted = view.accepted || view.owner != nil
}

func preparedDeclaration(record *manifest.DiscoveryRecord, object manifest.BaseManifest) bool {
	return record.Builder != "" && record.Declaration == object
}
