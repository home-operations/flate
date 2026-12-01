package selection

import (
	"strings"

	"github.com/home-operations/flate/internal/core/resourcesetinput"
	"github.com/home-operations/flate/pkg/manifest"
)

func (c *admissionClosure) qualifyPossibleContentReaders() {
	changes := c.proposal.Request.Changes
	if !c.session.request.Changed || changes == nil {
		return
	}
	var changed []manifest.NamedResource
	collected := false
	changedInputs := func() []manifest.NamedResource {
		if !collected {
			changed, collected = c.changedDataInputs(), true
		}
		return changed
	}
	for _, identity := range c.identities {
		id := identity.id
		if id.Kind != manifest.KindResourceSet || c.role(id).ordinary || !c.matchesChangedScope(id) {
			continue
		}
		facts, _ := c.catalogOccurrence(id)
		if incoming := c.incoming(id).Obj; incoming != nil {
			facts = c.facts.ProducerFacts(incoming).Occurrence
		}
		if possibleContentReader(id, facts.TemplateInputs, changedInputs) {
			c.add(id, admissionRole{needed: true, ordinary: true})
		}
	}
}

func (c *admissionClosure) changedDataInputs() []manifest.NamedResource {
	var changed []manifest.NamedResource
	for _, identity := range c.identities {
		id := identity.id
		if id.KindInfo().Data && c.states[id].changed {
			changed = append(changed, id)
		}
	}
	for source := range c.proposal.Request.Changes.Sources() {
		delta, _, _ := c.delta(source)
		for id := range delta.Inputs(manifest.NamedResource{}) {
			if id.KindInfo().Data {
				changed = append(changed, id)
			}
		}
	}
	return changed
}

func possibleContentReader(
	reader manifest.NamedResource,
	inputs []manifest.TemplateInput,
	changedInputs func() []manifest.NamedResource,
) bool {
	for i := range inputs {
		input := &inputs[i]
		if input.Reader != reader || !input.UnresolvedPath || input.Reference.Use != resourcesetinput.DataUse {
			continue
		}
		changed := changedInputs()
		if len(changed) == 0 {
			return false
		}
		ref := input.Reference.NamedResource
		if ref == (manifest.NamedResource{}) {
			return true
		}
		for _, candidate := range changed {
			if possibleOperand(ref.Kind, candidate.Kind) && possibleOperand(ref.Namespace, candidate.Namespace) &&
				possibleOperand(ref.Name, candidate.Name) {
				return true
			}
		}
	}
	return false
}

func possibleOperand(projected, actual string) bool {
	if actual == "" || projected == actual || manifest.HasEnvsubstReference(projected) {
		return true
	}
	prefix, template, dynamic := strings.Cut(projected, "<<")
	if !dynamic {
		return false
	}
	_, suffix, closed := strings.Cut(template, ">>")
	if end := strings.LastIndex(suffix, ">>"); end >= 0 {
		suffix = suffix[end+2:]
	}
	if !closed {
		suffix = ""
	}
	return strings.HasPrefix(actual, prefix) && strings.HasSuffix(actual, suffix)
}

func (c *admissionClosure) qualifyContentReads(owner manifest.NamedResource, references []manifest.Reference) {
	if c.role(owner).dirty || !c.session.request.Changed || !c.matchesChangedScope(owner) {
		return
	}
	for i := range references {
		ref := &references[i]
		id := ref.NamedResource
		if c.reverseInputChanged(owner, id, ref) {
			c.markChanged(owner)
			c.add(owner, admissionRole{needed: true, ordinary: true, dirty: true, selected: c.lookupEligible(owner)})
			return
		}
	}
}
