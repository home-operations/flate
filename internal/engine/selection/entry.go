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
	entryPath := filepath.ToSlash(relative)
	proposal.coordinate = entryCoordinate{
		owner: manifest.NewEntryKustomization(manifest.BootstrapSourceID, entryPath, manifest.NamedResource{}).Named(),
		path:  entryPath,
	}
	return proposal.coordinate
}

func (c *admissionClosure) rootRequired(root *NativeRootFacts) bool {
	owner := manifest.NewEntryKustomization(manifest.BootstrapSourceID, root.Path, manifest.NamedResource{}).Named()
	if role := c.role(owner); role.needed && role.ordinary && c.states[owner].requested {
		return true
	}
	var changedSelection, generatedInput bool
	for id := range c.states {
		role := c.role(id)
		changedSelection = changedSelection || role.selected && role.dirty
		requested := c.states[id].requested
		if role.selected && !requested {
			continue
		}
		switch {
		case c.entryPending[id] || !role.needed || !role.ordinary:
			continue
		case id.KindInfo().Runnable:
			evidence := c.declarationEvidence(id, nil)
			if !evidence.known() && evidence.owner == owner {
				return true
			}
		case requested && !generatedInput && len(root.GeneratorFiles) != 0 && c.object(id) == nil:
			record, _ := c.indexedRecord(id)
			generatedInput = root.generatesInput(&record)
		}
	}
	// A prerequisite of an unchanged selection must not trigger native construction.
	return changedSelection && generatedInput
}

func (r *NativeRootFacts) generatesInput(record *manifest.DiscoveryRecord) bool {
	return slices.ContainsFunc(record.Productions, func(p manifest.Production) bool {
		return p == (manifest.Production{Source: manifest.BootstrapSourceID, File: p.File}) &&
			slices.Contains(r.GeneratorFiles, p.File)
	})
}

func (c *admissionClosure) matchesChangedScope(id manifest.NamedResource) bool {
	if route := c.proposal.entry; route != nil && route.possibleSelectedApplication() {
		return c.session.request.Matches(id)
	}
	return c.session.request.MatchesScope(id)
}

// A runnable declaration is also output of the generated sync root that applies it.
func (c *admissionClosure) admitChangedSyncRoots() {
	delta, _, _ := c.delta(manifest.BootstrapSourceID)
	if delta.Len() == 0 {
		return
	}
	for _, identity := range c.identities {
		id := identity.id
		if id.CanDeclareGeneratedEntry() {
			object := c.catalogObject(id)
			if object == nil {
				object = c.object(id)
			}
			c.admitChangedSync(id, object)
		}
		for _, object := range c.context.TemplateProjections[id].Objects {
			if object.Named().CanDeclareGeneratedEntry() {
				if object.Named().Namespace == "" {
					object = object.WithNamespace(id.Namespace)
				}
				c.admitChangedSync(id, object)
			}
		}
	}
}

func (c *admissionClosure) admitChangedSync(owner manifest.NamedResource, object manifest.BaseManifest) {
	root := c.localApplicationRoot(object)
	if root == "" {
		return
	}
	if containsPath(root, c.context.EntryPath) {
		root = c.context.EntryPath
	} else if !containsPath(c.context.EntryPath, root) {
		return
	}
	relative, err := filepath.Rel(c.context.Root, root)
	if err != nil || !filepath.IsLocal(relative) {
		return
	}
	scope := SourceReadPaths{Roots: []string{filepath.ToSlash(relative)}}
	delta, _, _ := c.delta(manifest.BootstrapSourceID)
	changed := delta.ComparePaths(scope.matches).Changed
	if !changed {
		// The generated sync still applies native packages after their construction reach expires.
		index := c.facts.SelectionIndex()
		for id := range index.Records {
			if !id.ReportHidden() || id == manifest.BootstrapSourceID || !scope.matches(id.Name) {
				continue
			}
			reads := SourceReadPaths{Roots: index.Records[id].ContentRoots[manifest.BootstrapSourceID]}
			if delta.ComparePaths(reads.matches).Changed {
				changed = true
				break
			}
		}
	}
	if !changed {
		return
	}
	for _, target := range c.referenceTargets(owner, object) {
		if target.KindInfo().Structural && c.session.request.Matches(target.NamedResource) {
			c.add(target.NamedResource, admissionRole{needed: true, ordinary: true, dirty: true, selected: true})
			c.add(owner, admissionRole{needed: true, ordinary: true, dirty: true})
		}
	}
}

func (c *admissionClosure) localApplicationRoot(object manifest.BaseManifest) string {
	application, valid := manifest.ApplicationFor(object)
	if !valid {
		return ""
	}
	source := c.boundSource(application.Source)
	root := filepath.Join(source.Origin, manifest.NormalizeClaimBase(application.Path))
	if source.Pinned || source.External || !containsPath(source.Origin, root) {
		return ""
	}
	return root
}

func (c *admissionClosure) entryFileDemand(file string) bool {
	if file == "" {
		return false
	}
	path := filepath.Join(c.context.Root, filepath.FromSlash(file))
	if !containsPath(c.context.EntryPath, path) {
		return c.context.NativeEntry && c.projectedEntryReads(path)
	}
	index := *c.facts.SelectionIndex()
	index.Readers = nil
	localOwners := false
	for _, id := range index.OwnersOfFile(file).Owners {
		target := c.localApplicationRoot(c.catalogObject(id))
		if target == "" {
			continue
		}
		localOwners = true
		if target == c.context.EntryPath {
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

// The native entry must publish its generators before a projected reader can claim files outside it.
func (c *admissionClosure) projectedEntryReads(path string) bool {
	for _, identity := range c.identities {
		projection, known := c.context.TemplateProjections[identity.id]
		if !known {
			continue
		}
		record, _ := c.indexedRecord(identity.id)
		if !containsPath(c.context.EntryPath, filepath.Join(c.context.Root, record.File)) {
			continue
		}
		for _, object := range projection.Objects {
			root := c.localApplicationRoot(object)
			if root != "" && manifest.KindOf(object).Runnable && containsPath(root, path) {
				return true
			}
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
