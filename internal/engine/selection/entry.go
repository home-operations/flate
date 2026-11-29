package selection

import (
	"path/filepath"
	"slices"

	"github.com/home-operations/flate/pkg/manifest"
)

type entryChange struct {
	literal, indexed, projected, child bool
}

func (c *admissionClosure) compareEntry(id manifest.NamedResource, object manifest.BaseManifest) entryChange {
	route := c.proposal.entry
	if id != (manifest.NamedResource{}) {
		if !c.session.entryComparisonComplete || route == nil || route.Producer == (manifest.NamedResource{}) {
			return entryChange{}
		}
		if !slices.ContainsFunc(c.productions(id), func(p manifest.Production) bool {
			return p.Owner == route.Producer
		}) {
			return entryChange{}
		}
		if object == nil {
			object = c.object(id)
		}
		ref := manifest.Reference{NamedResource: id}
		return entryChange{child: c.outputChanged(id, &ref, object).Changed}
	}

	evidence := entryChange{projected: route != nil && route.applicationChanged()}
	if c.context.EntryPath == "" || !c.session.request.Changed || !c.session.request.Matches(manifest.NamedResource{}) {
		return evidence
	}
	if len(c.session.request.Roots) == 0 {
		delta, _, _ := c.delta(manifest.BootstrapSourceID)
		evidence.literal = slices.ContainsFunc(delta.Paths(), c.entryFileDemand)
	}
	owner := c.nativeEntryCoordinate().owner
	record, _ := c.indexedRecord(owner)
	evidence.indexed = len(record.ContentRoots[manifest.BootstrapSourceID]) != 0 &&
		c.affected(owner, nil)
	return evidence
}

type entryCoordinate struct {
	owner manifest.NamedResource
	path  string
}

func (c *admissionClosure) nativeEntryCoordinate() entryCoordinate {
	proposal := c.proposal
	if proposal.coordinate.owner != (manifest.NamedResource{}) {
		return proposal.coordinate
	}
	relative, _ := filepath.Rel(c.context.Root, c.context.EntryPath)
	path := filepath.ToSlash(relative)
	proposal.coordinate = entryCoordinate{
		owner: manifest.NewEntryKustomization(manifest.BootstrapSourceID, path, manifest.NamedResource{}).Named(),
		path:  path,
	}
	return proposal.coordinate
}

func (c *admissionClosure) matchesChangedScope(id manifest.NamedResource) bool {
	if route := c.proposal.entry; route != nil && route.possibleSelectedApplication() {
		return c.session.request.Matches(id)
	}
	return c.session.request.MatchesScope(id)
}

func (c *admissionClosure) entryFileDemand(file string) bool {
	if file == "" || !containsPath(c.context.EntryPath, filepath.Join(c.context.Root, filepath.FromSlash(file))) {
		return false
	}
	index := *c.facts.SelectionIndex()
	index.Readers = nil
	localOwners := false
	for _, id := range index.OwnersOfFile(file).Owners {
		application, valid := manifest.ApplicationFor(c.catalogObject(id))
		if !valid {
			continue
		}
		source := c.boundSource(application.Source)
		if source.Pinned || source.External {
			continue
		}
		localOwners = true
		target := filepath.Join(source.Origin, manifest.NormalizeClaimBase(application.Path))
		if containsPath(source.Origin, target) && target == c.context.EntryPath {
			return true
		}
	}
	if localOwners {
		return false
	}
	if !c.context.NativeEntry {
		return !c.runnableDeclarationFile(file)
	}
	if len(c.facts.SelectionIndex().Readers[file]) != 0 {
		return true
	}
	for id := range c.facts.SelectionIndex().Records {
		record := c.facts.SelectionIndex().Records[id]
		if record.File == file && containsPath(c.context.EntryPath, record.Path) {
			return true
		}
	}
	return false
}

func (c *admissionClosure) runnableDeclarationFile(file string) bool {
	known := false
	for id := range c.facts.SelectionIndex().Records {
		record := c.facts.SelectionIndex().Records[id]
		if record.File != file || record.Path == "" {
			continue
		}
		if !id.KindInfo().Runnable {
			return false
		}
		known = true
	}
	return known
}
