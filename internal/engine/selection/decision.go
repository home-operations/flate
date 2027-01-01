package selection

import (
	"hash/maphash"
	"iter"
	"maps"
	"slices"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	needed uint8 = 1 << iota
	selected
	dirty
	ordinary
	promoted
	namedLookup
	readiness
	fatal
)

const decisionBuckets = 64

// Decision MUST remain immutable after publication, including every borrowed bucket.
type Decision struct {
	seed                 maphash.Seed
	buckets              [decisionBuckets]map[manifest.NamedResource]uint8
	revision             uint64
	ordering             map[manifest.NamedResource][]store.OrderingEdge
	dataOnly             map[dataPackage]bool
	orderingDeclarations map[manifest.NamedResource]orderingDeclaration
	execution            bool
	unrestricted         bool
	changedOnly          bool
}

type orderingDeclaration struct {
	declarationIdentity

	object     manifest.BaseManifest
	source     manifest.NamedResource
	sourceView *store.SourceArtifact
	owner      manifest.NamedResource
}

// OrderingDeclaration keeps indexed evidence subordinate to accepted producer ownership.
func (d *Decision) OrderingDeclaration(
	reads *store.ReadSet, id manifest.NamedResource, expressionOperand bool,
) manifest.BaseManifest {
	if obj := reads.GetDeclaration(id); obj != nil {
		return obj
	}
	if !d.ProjectsOrdering(id) {
		return nil
	}
	evidence := d.orderingDeclarations[id]
	if evidence.object == nil || expressionOperand && evidence.owner != (manifest.NamedResource{}) {
		return nil
	}
	for _, owner := range reads.DeclarationProducers(id) {
		if reads.ProducerPublished(owner) || d.OrdinaryDemand(owner) && reads.GetDeclaration(owner) != nil {
			return nil
		}
	}
	if input := reads.GetArtifact(evidence.source, store.ArtifactContent); input != evidence.sourceView ||
		!reads.SourceAdmission(id, evidence.source) || reads.ProducerPublished(evidence.owner) {
		return nil
	}
	return evidence.object
}

func (d *Decision) roles(id manifest.NamedResource) uint8 {
	if d == nil {
		return needed | selected | dirty | ordinary
	}
	return d.buckets[maphash.Comparable(d.seed, id)%decisionBuckets][id]
}

// Reconcile admits every identity when the decision is nil.
func (d *Decision) Reconcile(id manifest.NamedResource) bool {
	return d == nil || d.unrestricted || d.roles(id)&needed != 0
}

// Assess also dispatches readers reached only for failure reporting.
func (d *Decision) Assess(id manifest.NamedResource) bool {
	return d.Reconcile(id) || d.roles(id)&fatal != 0
}

// Output includes every identity when the decision is nil.
func (d *Decision) Output(id manifest.NamedResource) bool {
	return d == nil || d.unrestricted || d.roles(id)&selected != 0
}

// Changed treats unrestricted execution as changed.
func (d *Decision) Changed(id manifest.NamedResource) bool {
	return d == nil || d.unrestricted || d.roles(id)&dirty != 0
}

// Promotion requires reconciliation without proving that input content changed.
func contentChanged(roles uint8) bool {
	return roles&(dirty|promoted) == dirty
}

// OrdinaryDemand permits ordinary execution when the decision is nil.
func (d *Decision) OrdinaryDemand(id manifest.NamedResource) bool {
	return d == nil || d.unrestricted || d.roles(id)&ordinary != 0
}

// ReadinessDemand includes prerequisites that can fail without contributing output.
func (d *Decision) ReadinessDemand(id manifest.NamedResource) bool {
	return d != nil && !d.unrestricted && d.roles(id)&readiness != 0
}

// ProjectsOrdering keeps gate evaluation independent of scheduling the target.
func (d *Decision) ProjectsOrdering(id manifest.NamedResource) bool {
	return d != nil && projectsOrdering(d.changedOnly, d.OrdinaryDemand(id))
}

func projectsOrdering(changedOnly, ordinary bool) bool {
	return changedOnly && !ordinary
}

// EvaluationOnly applies the change boundary to ordering prerequisites.
func (d *Decision) EvaluationOnly(id manifest.NamedResource) bool {
	if d == nil {
		return false
	}
	roles := d.roles(id)
	return evaluationOnly(d.changedOnly, roles&ordinary != 0, roles&readiness != 0)
}

func evaluationOnly(changedOnly, ordinary, readiness bool) bool {
	return readiness && projectsOrdering(changedOnly, ordinary)
}

func (d *Decision) demand(id manifest.NamedResource) store.Demand {
	if d == nil || d.unrestricted {
		return store.DemandOrdinary
	}
	roles := d.roles(id)
	return executionDemand(roles&ordinary != 0, roles&readiness != 0, d.changedOnly)
}

func executionDemand(ordinary, readiness, changedOnly bool) store.Demand {
	var demand store.Demand
	if ordinary {
		demand = store.DemandOrdinary
	}
	if readiness && !projectsOrdering(changedOnly, ordinary) {
		demand |= store.DemandReadiness
	}
	return demand
}

// IndexedAssessment admits a qualified fatal declaration to readiness evaluation.
func (d *Decision) IndexedAssessment(id manifest.NamedResource) bool {
	if d == nil || !d.execution {
		return false
	}
	return d.orderingDeclarations[id].object != nil && d.roles(id)&fatal != 0 && d.EvaluationOnly(id)
}

// EvaluationSubjects includes prerequisites needed only for fatal diagnostics.
func (d *Decision) EvaluationSubjects() iter.Seq[manifest.NamedResource] {
	return func(yield func(manifest.NamedResource) bool) {
		if d == nil || !d.changedOnly {
			return
		}
		for _, bucket := range d.buckets {
			for id, roles := range bucket {
				if roles&(needed|fatal) != 0 && d.EvaluationOnly(id) && !yield(id) {
					return
				}
			}
		}
	}
}

// IndexedAssessments provides diagnostic subjects before their declarations enter the store.
func (d *Decision) IndexedAssessments() iter.Seq[manifest.NamedResource] {
	return func(yield func(manifest.NamedResource) bool) {
		if d == nil {
			return
		}
		for id := range d.orderingDeclarations {
			if d.IndexedAssessment(id) && !yield(id) {
				return
			}
		}
	}
}

func (d *Decision) reportsFailure(id manifest.NamedResource) bool {
	return d.Output(id) || d.roles(id)&fatal != 0
}

func (d *Decision) namespaces() map[string]struct{} {
	if !d.restricted() {
		return nil
	}
	var result map[string]struct{}
	for _, bucket := range d.buckets {
		for id, roles := range bucket {
			if roles&(selected|fatal) == 0 || id.ReportHidden() || id.Namespace == "" {
				continue
			}
			if result == nil {
				result = map[string]struct{}{}
			}
			result[id.Namespace] = struct{}{}
		}
	}
	return result
}

func (d *Decision) include(update *Admission, execution bool) (*Decision, []manifest.NamedResource) {
	if d.execution && !execution {
		return d, nil
	}
	next := *d
	if execution && !d.execution {
		next.buckets = [decisionBuckets]map[manifest.NamedResource]uint8{}
	}
	var copied [decisionBuckets]bool
	var included []manifest.NamedResource
	next.execution = execution
	changed := d.execution != execution
	for _, axis := range [7]struct {
		ids  []manifest.NamedResource
		role uint8
	}{
		{update.Ordinary, ordinary},
		{update.Needed, needed},
		{update.Selected, selected},
		{update.Dirty, dirty},
		{update.lookups, namedLookup},
		{update.Fatal, fatal},
		{update.materializers, promoted},
	} {
		if !execution && (axis.role == selected || axis.role == dirty) {
			continue
		}
		for _, id := range axis.ids {
			updated, admitted := d.includeRole(&next, &copied, id, axis.role, execution)
			changed = changed || updated
			if admitted {
				included = append(included, id)
			}
		}
	}
	// Construction can still have unassessed ordering edges when roles are unchanged.
	if execution && !changed && len(update.ordering) == 0 && len(update.orderingDeclarations) == 0 {
		return d, nil
	}
	orderingChanged, included := d.updateOrdering(&next, update, &copied, included)
	declarationsChanged, included := d.updateOrderingDeclarations(&next, update.orderingDeclarations, included)
	if !changed && !orderingChanged && !declarationsChanged {
		return d, nil
	}
	next.revision = d.revision + 1
	slices.SortFunc(included, manifest.NamedResource.Compare)
	return &next, slices.Compact(included)
}

//nolint:revive,gocritic // Copy-on-write publication MUST retain both snapshots, copy ownership, and separate change/admission flags.
func (d *Decision) includeRole(
	next *Decision, copied *[decisionBuckets]bool, id manifest.NamedResource, role uint8, execution bool,
) (bool, bool) {
	if id == (manifest.NamedResource{}) {
		return false, false
	}
	bucket := maphash.Comparable(d.seed, id) % decisionBuckets
	previous := next.buckets[bucket][id]
	roles := previous | (role &^ promoted)
	if !d.changedOnly || role != fatal {
		roles |= needed
	}
	if role == selected {
		roles |= ordinary
	}
	var committed uint8
	if d.execution {
		committed = d.buckets[bucket][id]
	}
	addsOrdinaryDemand := committed&ordinary == 0 && roles&ordinary != 0
	promotesNeeded := execution && committed&needed != 0 && addsOrdinaryDemand
	if roles&dirty == 0 && (role == promoted || promotesNeeded) {
		roles |= dirty | promoted
	}
	if role == dirty {
		roles &^= promoted
	}
	if previous == roles {
		return false, false
	}
	next.setRoles(copied, id, roles)
	newlyDirty := committed&dirty == 0 && roles&dirty != 0
	demandChanged := committed&(ordinary|readiness) != roles&(ordinary|readiness)
	needsDispatch := committed&(needed|fatal) == 0 || demandChanged || newlyDirty
	return true, execution && roles&(needed|fatal) != 0 && needsDispatch
}

func (d *Decision) setRoles(copied *[decisionBuckets]bool, id manifest.NamedResource, roles uint8) {
	bucket := maphash.Comparable(d.seed, id) % decisionBuckets
	if !copied[bucket] {
		d.buckets[bucket] = maps.Clone(d.buckets[bucket])
		if d.buckets[bucket] == nil {
			d.buckets[bucket] = map[manifest.NamedResource]uint8{}
		}
		copied[bucket] = true
	}
	d.buckets[bucket][id] = roles
}

// HasOrdering avoids capturing prior inventories when no ordering edges can be withdrawn.
func (d *Decision) HasOrdering() bool {
	if d == nil {
		return false
	}
	if d.changedOnly {
		return len(d.ordering) != 0
	}
	for _, edges := range d.ordering {
		if len(edges) != 0 {
			return true
		}
	}
	return false
}

// HasOrderingFor detects a prior edge set that an empty capture must withdraw.
func (d *Decision) HasOrderingFor(id manifest.NamedResource) bool {
	return d != nil && len(d.ordering[id]) != 0
}

// PublishesOrdering includes an empty assessment that withdraws prior edges.
func (d *Decision) PublishesOrdering(
	reads *store.ReadSet, pending map[manifest.NamedResource][]store.OrderingEdge,
) bool {
	if d == nil || !reads.OrderingAssessed() {
		return false
	}
	id := reads.ID()
	existing, proposed := pending[id]
	if !proposed {
		existing = d.ordering[id]
	}
	if !reads.HasOrdering() || len(existing) == 0 {
		return reads.HasOrdering() != (len(existing) != 0)
	}
	count := 0
	for edge := range reads.Ordering() {
		if _, found := slices.BinarySearchFunc(existing, edge, store.OrderingEdge.Compare); !found {
			return true
		}
		count++
	}
	return count != len(existing)
}

func (d *Decision) updateOrdering(
	next *Decision, update *Admission, copied *[decisionBuckets]bool,
	included []manifest.NamedResource,
) (bool, []manifest.NamedResource) {
	if d.unrestricted {
		return next.replaceOrdering(update.ordering), included
	}
	if len(update.ordering) == 0 && !d.HasOrdering() && len(update.Fatal) == 0 {
		return false, included
	}
	changed := next.replaceOrdering(update.ordering)
	// Roles grow during execution. An added reader with no gates cannot change the readiness graph.
	if !changed && d.execution == next.execution && len(update.Fatal) == 0 &&
		!slices.ContainsFunc(included, d.HasOrderingFor) {
		return false, included
	}
	targets := next.orderingTargets()
	withdrawn, included := next.withdrawReadiness(targets, copied, included)
	changed = changed || withdrawn
	for id := range targets {
		roles := next.roles(id)
		if roles&readiness != 0 {
			continue
		}
		roles |= readiness
		if !next.changedOnly {
			roles |= needed
		}
		included = next.publishReadiness(copied, id, roles, included)
		changed = true
	}
	return changed, included
}

func (d *Decision) withdrawReadiness(
	targets map[manifest.NamedResource]bool, copied *[decisionBuckets]bool, included []manifest.NamedResource,
) (bool, []manifest.NamedResource) {
	changed := false
	for _, bucket := range d.buckets {
		for id, roles := range bucket {
			if roles&fatal != 0 {
				if roles&readiness == 0 {
					targets[id] = true
				}
				continue
			}
			if roles&readiness != 0 && !targets[id] {
				included = d.publishReadiness(copied, id, roles&^readiness, included)
				changed = true
			}
		}
	}
	return changed, included
}

func (d *Decision) publishReadiness(
	copied *[decisionBuckets]bool, id manifest.NamedResource, roles uint8, included []manifest.NamedResource,
) []manifest.NamedResource {
	d.setRoles(copied, id, roles)
	if d.execution || d.changedOnly && roles&ordinary == 0 {
		included = append(included, id)
	}
	return included
}

func (d *Decision) replaceOrdering(changes map[manifest.NamedResource][]store.OrderingEdge) bool {
	changed := false
	for reader, targets := range changes {
		prior, assessed := d.ordering[reader]
		if (d.changedOnly || assessed) && slices.Equal(targets, prior) {
			continue
		}
		if !changed {
			d.ordering = maps.Clone(d.ordering)
			if d.ordering == nil {
				d.ordering = make(map[manifest.NamedResource][]store.OrderingEdge)
			}
			changed = true
		}
		// Full lookup MUST distinguish an empty assessment from an unassessed indexed reader.
		if d.changedOnly && len(targets) == 0 {
			delete(d.ordering, reader)
		} else {
			d.ordering[reader] = targets
		}
	}
	return changed
}

func (d *Decision) updateOrderingDeclarations(
	next *Decision, changes map[manifest.NamedResource]orderingDeclaration, included []manifest.NamedResource,
) (bool, []manifest.NamedResource) {
	if !next.replaceOrderingDeclarations(changes) {
		return false, included
	}
	for id := range changes {
		if (d.IndexedAssessment(id) || next.IndexedAssessment(id)) &&
			d.orderingDeclarations[id] != next.orderingDeclarations[id] {
			included = append(included, id)
		}
	}
	return true, included
}

func (d *Decision) replaceOrderingDeclarations(changes map[manifest.NamedResource]orderingDeclaration) bool {
	changed := false
	for id := range changes {
		evidence := changes[id]
		prior := d.orderingDeclarations[id]
		if prior.source == evidence.source && prior.sourceView == evidence.sourceView &&
			prior.owner == evidence.owner &&
			prior.declarationIdentity == evidence.declarationIdentity && manifest.Equal(prior.object, evidence.object) {
			continue
		}
		if !changed {
			d.orderingDeclarations = maps.Clone(d.orderingDeclarations)
			if d.orderingDeclarations == nil {
				d.orderingDeclarations = make(map[manifest.NamedResource]orderingDeclaration)
			}
			changed = true
		}
		if evidence.object == nil {
			delete(d.orderingDeclarations, id)
		} else {
			d.orderingDeclarations[id] = evidence
		}
	}
	return changed
}

func (d *Decision) orderingTargets() map[manifest.NamedResource]bool {
	var work [][]store.OrderingEdge
	needed := make(map[manifest.NamedResource]bool)
	for reader, edges := range d.ordering {
		if len(edges) != 0 && (reader == (manifest.NamedResource{}) || d.roles(reader)&(ordinary|fatal) != 0) {
			work = append(work, edges)
		}
	}
	for len(work) != 0 {
		last := len(work) - 1
		edges := work[last]
		work = work[:last]
		for _, edge := range edges {
			target := edge.Target
			if needed[target] {
				continue
			}
			needed[target] = true
			if next := d.ordering[target]; len(next) != 0 {
				work = append(work, next)
			}
		}
	}
	return needed
}
