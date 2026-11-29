package selection

import (
	"context"

	"github.com/home-operations/flate/pkg/manifest"
)

func (c *admissionClosure) finishPreparation(ctx context.Context, evaluateErr error) (err error) {
	if c.deriving {
		defer func() { c.objects.WorkScope().Admission().Finish(err) }()
	}
	if evaluateErr != nil {
		return evaluateErr
	}
	if contextErr := ctx.Err(); contextErr != nil {
		return contextErr
	}
	if c.prerequisitesMatched {
		for _, id := range c.pendingPrerequisites {
			if contextErr := ctx.Err(); contextErr != nil {
				return contextErr
			}
			c.capturePrerequisites(id)
		}
	} else {
		for id := range c.states {
			if contextErr := ctx.Err(); contextErr != nil {
				return contextErr
			}
			c.capturePrerequisites(id)
		}
	}
	c.prerequisitesComplete = true
	return nil
}

func (c *admissionClosure) capturePrerequisites(id manifest.NamedResource) {
	state := c.states[id]
	if state.captured || !state.initialKnown && !state.productionsKnown {
		return
	}
	c.currentProductions(id)
	object := c.objects.GetObject(id)
	for source := range c.sources(id) {
		c.boundSource(source)
	}
	for ref := range c.references(id, object) {
		if ref.Selector != nil {
			c.objects.ListObjects(ref.Group, ref.Kind)
		}
		if ref.Name != "" {
			c.objects.GetObject(ref.NamedResource)
		}
	}
	state = c.states[id]
	state.captured = true
	c.states[id] = state
}

func (c *admissionClosure) queuePrerequisites(id manifest.NamedResource, state *admissionState) {
	if c.prerequisitesMatched && !state.captured && !state.pendingPrerequisites {
		state.pendingPrerequisites = true
		c.pendingPrerequisites = append(c.pendingPrerequisites, id)
	}
}
