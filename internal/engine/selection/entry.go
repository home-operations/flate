package selection

import (
	"path/filepath"
	"slices"
	"strings"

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
		inputs, unclaimed := c.pathInputs(c.nativeEntryCoordinate().path)
		evidence.literal = slices.ContainsFunc(delta.Paths(), func(file string) bool {
			return c.entryFileDemand(file, inputs, unclaimed)
		})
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

func (c *admissionClosure) entryFileDemand(file string, inputs, unclaimed []string) bool {
	if file == "" {
		return false
	}
	reads := func(input string) bool { return containsPath(input, file) }
	// Flux applies an unclaimed package only through the entry, so another owner of its input MUST NOT hide the change.
	if slices.ContainsFunc(unclaimed, reads) {
		return true
	}
	if !containsPath(c.context.EntryPath, filepath.Join(c.context.Root, filepath.FromSlash(file))) &&
		!slices.ContainsFunc(inputs, reads) {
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

type nativePackage struct {
	path    string
	inputs  []string
	claimed bool
}

// pathInputs lists what Flux's build of the bootstrap path dir reads outside dir, and the reads of packages under dir
// that no Flux Kustomization claims. That build includes every native package under dir even when another owner
// claims it, so construction exclusion MUST NOT apply.
//
//nolint:gocritic // Results distinguish every outside read from the reads of unclaimed packages.
func (c *admissionClosure) pathInputs(dir string) ([]string, []string) {
	var inputs, unclaimed []string
	for _, native := range c.nativePackages() {
		if !containsPath(dir, native.path) {
			continue
		}
		for _, input := range native.inputs {
			if containsPath(dir, input) {
				continue
			}
			inputs = append(inputs, input)
			if !native.claimed {
				unclaimed = append(unclaimed, input)
			}
		}
	}
	slices.Sort(inputs)
	return slices.Compact(inputs), unclaimed
}

// Construction rounds rewrite the indexed package inputs, so the package list MUST NOT outlive one proposal.
func (c *admissionClosure) nativePackages() []nativePackage {
	if c.proposal.packages != nil {
		return c.proposal.packages
	}
	packages := []nativePackage{}
	index := c.facts.SelectionIndex()
	for id := range index.Records {
		if !id.ReportHidden() || id == manifest.BootstrapSourceID {
			continue
		}
		if inputs := index.Records[id].ContentRoots[manifest.BootstrapSourceID]; len(inputs) != 0 {
			claimed := len(index.Claims[id.Name+"/"]) != 0
			packages = append(packages, nativePackage{path: id.Name, inputs: inputs, claimed: claimed})
		}
	}
	slices.SortFunc(packages, func(a, b nativePackage) int { return strings.Compare(a.path, b.path) })
	c.proposal.packages = packages
	return packages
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
