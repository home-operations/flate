package selection

import (
	"context"
	"slices"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

func (p *Preparation) reusable(
	ctx context.Context, request *PrepareRequest, source *SourceFacts, published bool,
) *Decision {
	previous := p.completed
	c := &p.closure
	if previous == nil || !p.compatibleRequest(request, source) {
		return nil
	}
	if previous.scopes.source != source.EntryScopes || !request.Reads.Valid() ||
		!c.sameGeneration(request.Generation, request.AwaitEmission) {
		return nil
	}
	decision := c.session.Snapshot()
	if p.decision.PublishesOrdering(request.Reads, nil) || decision.PublishesOrdering(request.Reads, nil) {
		return nil
	}
	if p.decision != decision && !c.sameDecisionRoles(p.decision, decision) {
		return nil
	}
	if !p.acceptsRequired(request.Reads, decision) || !p.refreshEvidence(ctx, request.Reads, decision, published) {
		return nil
	}
	return decision
}

func (p *Preparation) compatibleRequest(request *PrepareRequest, source *SourceFacts) bool {
	c := &p.closure
	switch {
	case len(request.Acquired) != 0, len(request.OrderingCandidates) != 0,
		request.LookupScope != nil, len(request.ContentReferences) != 0,
		request.Changes != p.changes, source.ConfiguredInput != c.configuredInput:
		return false
	case !p.sameDiscovery(source.Context.ConstructionRevision), c.session.entry.Load() != p.completed.entry,
		request.Missing != c.missing, len(request.HistoryOwners) != 0:
		return false
	case len(request.LookupSources) != 0, request.Invocation, p.invocation, len(request.History) != 0:
		return false
	case request.CompleteGeneration != p.completeGeneration, request.AwaitEmission != p.awaitEmission:
		return false
	}
	return request.Owner == c.owner && c.frozen == source.Context.Frozen &&
		c.sideKnown == source.Context.SideKnown && c.side == source.Context.Side
}

func (p *Preparation) sameDiscovery(construction uint64) bool {
	c := &p.closure
	return p.index == c.facts.SelectionIndex() && c.construction == construction
}

func (p *Preparation) acceptsRequired(reads *store.ReadSet, decision *Decision) bool {
	owner := manifest.NamedResource{}
	if reads != nil {
		owner = reads.ID()
	}
	if owner != p.evidence.ID() {
		return false
	}
	for id, qualification := range reads.Required() {
		role := requiredReadRole(reads.RequiresOrdering(id), qualification, p.closure.session.request.Changed)
		switch {
		case role.readiness:
			if !decision.ReadinessDemand(id) {
				return false
			}
		case role.ordinary:
			if !decision.OrdinaryDemand(id) {
				return false
			}
		case role.needed && !decision.Reconcile(id):
			return false
		}
	}
	return true
}

func (p *Preparation) refreshEvidence(
	ctx context.Context, reads *store.ReadSet, decision *Decision, published bool,
) bool {
	c, previous := &p.closure, p.completed
	entryReads := previous.entryReads
	if entryReads == p.evidence {
		entryReads = nil
	}
	if !entryReads.Valid() {
		return false
	}
	proof := p.evidence
	if published {
		var matched bool
		proof, matched = proof.RefreshEmission(func(id manifest.NamedResource) *store.Child {
			index := c.nextGeneration[id]
			if index == 0 {
				return nil
			}
			return &c.generation[index-1]
		})
		if !matched {
			return false
		}
	}
	refreshSources := proof != p.evidence && c.sourceReads == p.evidence
	if refreshSources && !c.sameSourceFacts(proof) ||
		!currentAdmissionAuthority(ctx, proof, reads, entryReads) || !p.currentSelection(decision) {
		if proof != p.evidence {
			c.session.store.Retire(proof)
		}
		return false
	}
	if proof != p.evidence {
		if refreshSources {
			c.sourceReads = proof
		}
		if previous.entryReads == p.evidence {
			previous.entryReads = proof
		}
		c.session.store.Retire(p.evidence)
		p.evidence = proof
	}
	return true
}

func currentAdmissionAuthority(ctx context.Context, proof, reads, entryReads *store.ReadSet) bool {
	return ctx.Err() == nil && proof.Valid() && reads.Valid() && entryReads.Valid()
}

func (p *Preparation) currentSelection(decision *Decision) bool {
	c, previous := &p.closure, p.completed
	return previous.entry == c.session.entry.Load() && previous.scopes.current() &&
		decision == c.session.Snapshot() && p.index == c.facts.SelectionIndex()
}

func (a *Admission) reuse(p *Preparation, decision *Decision) {
	previous := p.completed
	a.Needed, a.Selected, a.Dirty = previous.Needed, previous.Selected, previous.Dirty
	a.Ordinary, a.Blocked, a.Namespaces = previous.Ordinary, previous.Blocked, previous.Namespaces
	a.Fatal, a.ordering = previous.Fatal, previous.ordering
	a.EntryReceipt, a.entry, a.entryReads, a.scopes = previous.EntryReceipt, previous.entry, previous.entryReads, previous.scopes
	a.producers, a.producerOwner = previous.producers, previous.producerOwner
	a.Revision, a.reads, a.reused = decision.version(), p.evidence, true
}

func (c *admissionClosure) sameDecisionRoles(previous, current *Decision) bool {
	if previous.execution != current.execution || previous.unrestricted != current.unrestricted {
		return false
	}
	for id := range c.states {
		if previous.roles(id) != current.roles(id) ||
			previous.orderingDeclarations[id] != current.orderingDeclarations[id] ||
			!slices.Equal(previous.ordering[id], current.ordering[id]) {
			return false
		}
	}
	return true
}
