package loader

import (
	"cmp"
	"slices"
	"strings"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

func (l *Loader) projectTemplates() {
	for owner := range l.locations {
		l.projectTemplateOwner(owner)
	}
	for owner := range l.builtRoots {
		if _, indexed := l.locations[owner]; !indexed {
			l.projectTemplateOwner(owner)
		}
	}
}

func (l *Loader) projectTemplateOwner(owner manifest.NamedResource) {
	parent, indexed := l.Index.Lookup(owner)
	if !indexed {
		return
	}
	objects, productions := l.templateProjectionInputs(owner, &parent)
	if len(productions) == 0 {
		return
	}
	if parent.Builder == "" {
		l.retainTemplateProjection(owner, &manifest.TemplateProjection{Objects: objects})
		objects = l.templateProjections[owner].Objects
	}
	for _, object := range objects {
		if parent.Builder != "" {
			if _, _, sourcePath := object.SourcePath(); !sourcePath {
				continue
			}
		}
		l.projectTemplate(owner, parent.File, object, productions)
	}
}

func (l *Loader) templateProjectionInputs(
	owner manifest.NamedResource, parent *manifest.DiscoveryRecord,
) ([]manifest.BaseManifest, []manifest.Production) {
	if parent.Builder != "" {
		if parent.Declaration == nil || !manifest.KindOf(parent.Declaration).Parent ||
			l.registeredRoot(owner, parent) == "" {
			return nil, nil
		}
		objects := l.ProducerFacts(parent.Declaration).Occurrence.TemplateObjects
		if len(objects) == 0 {
			return nil, nil
		}
		source := l.builtRoots[owner].batch.input.Source
		return objects, []manifest.Production{templateProduction(owner, source)}
	}
	occurrence := l.locations[owner]
	if occurrence.facts == nil || occurrence.requiresBuild {
		return nil, nil
	}
	objects := occurrence.facts.templateObjects
	if len(objects) == 0 && len(l.templateProjections[owner].Objects) == 0 {
		return nil, nil
	}
	return objects, l.templateProductions(owner, &occurrence, parent)
}

func (l *Loader) retainTemplateProjection(consumer manifest.NamedResource, refs *manifest.TemplateProjection) {
	if len(refs.Targets)+len(refs.Objects) == 0 {
		return
	}
	if l.templateProjections == nil {
		l.templateProjections = map[manifest.NamedResource]manifest.TemplateProjection{}
	}
	projection := l.templateProjections[consumer]
	for _, target := range refs.Targets {
		if !slices.ContainsFunc(projection.Targets, func(known manifest.ProducerTarget) bool {
			return known.NamedResource == target.NamedResource
		}) {
			projection.Targets = append(projection.Targets, target)
		}
	}
	projection.Objects = mergeProjectedObjects(projection.Objects, refs.Objects)
	l.templateProjections[consumer] = projection
}

// ProjectedObjects borrows the combined declaration and chart projections for one producer.
func (l *Loader) ProjectedObjects(producer manifest.BaseManifest) []manifest.BaseManifest {
	id := producer.Named()
	indexed := l.templateProjections[id].Objects
	if occurrence, known := l.catalogOccurrence(id); known && occurrence.object == producer && occurrence.facts != nil {
		return mergeProjectedObjects(indexed, occurrence.facts.templateObjects)
	}
	return mergeProjectedObjects(indexed, l.ProducerFacts(producer).Occurrence.TemplateObjects)
}

func mergeProjectedObjects(indexed, candidates []manifest.BaseManifest) []manifest.BaseManifest {
	objects := indexed
	for _, object := range candidates {
		if slices.ContainsFunc(objects, func(known manifest.BaseManifest) bool {
			return manifest.Equal(known, object)
		}) {
			continue
		}
		if len(objects) == len(indexed) {
			objects = slices.Clone(indexed)
		}
		objects = append(objects, object)
	}
	return objects
}

func (l *Loader) templateProductions(
	owner manifest.NamedResource,
	occurrence *authoredOccurrence,
	parent *manifest.DiscoveryRecord,
) []manifest.Production {
	var productions []manifest.Production
	{
		productionValues := parent.Productions
		for productionIndex := range productionValues {
			production := productionValues[productionIndex]
			source := production.Source
			input, _ := l.Store.GetArtifact(source, store.ArtifactContent).(*store.SourceArtifact)
			if input == nil || input.OriginPath(input.LocalPath) != occurrence.Declaration.Source {
				continue
			}
			if !slices.ContainsFunc(
				productions,
				func(p manifest.Production) bool { return p.Source == source },
			) {
				productions = append(
					productions,
					templateProduction(owner, source),
				)
			}
		}
	}
	if len(productions) == 0 && occurrence.Declaration.Source == l.SourceRoot {
		productions = []manifest.Production{
			templateProduction(owner, manifest.BootstrapSourceID),
		}
	}
	return productions
}

func templateProduction(owner, source manifest.NamedResource) manifest.Production {
	return manifest.Production{Owner: owner, Declaration: owner, Source: source}
}

func (l *Loader) projectTemplate(
	owner manifest.NamedResource,
	parentFile string,
	object manifest.BaseManifest,
	productions []manifest.Production,
) {
	id := object.Named()
	if id.Namespace == "" && id.KindInfo().Namespaced() {
		object = object.WithNamespace(owner.Namespace)
		id = object.Named()
	}
	if id.Name == "" {
		// Anonymous values can identify a runnable sync root without declaring its source.
		targets, _ := manifest.GeneratedTargets(object)
		targets = slices.DeleteFunc(targets, func(target manifest.ProducerTarget) bool {
			return !target.KindInfo().Render
		})
		l.retainTemplateProjection(owner, &manifest.TemplateProjection{Targets: targets})
		return
	}
	if id == owner {
		return
	}
	previous, known := l.Index.Lookup(id)
	if known && selection.HasPhysicalDeclaration(previous.Path, previous.Builder) {
		return
	}
	contributors := productions
	if known {
		contributors = slices.Clone(previous.Productions)
		{
			productionValues2 := productions
			for productionIndex2 := range productionValues2 {
				production := productionValues2[productionIndex2]
				if !slices.Contains(contributors, production) {
					contributors = append(contributors, production)
				}
			}
		}
		slices.SortFunc(contributors, func(a, b manifest.Production) int {
			return cmp.Or(
				a.Owner.Compare(b.Owner),
				a.Declaration.Compare(b.Declaration),
				a.Authored.Compare(b.Authored),
				a.Source.Compare(b.Source),
				strings.Compare(a.Path, b.Path),
				strings.Compare(a.File, b.File),
			)
		})
	}
	if known && previous.Parent != (manifest.NamedResource{}) && previous.Parent.Compare(owner) < 0 {
		previous.Productions = contributors
		l.Index.Records[id] = previous
		return
	}
	if l.candidates == nil {
		l.candidates = map[manifest.NamedResource]store.Child{}
	}
	l.candidates[id] = store.Child{Obj: object}
	record := manifest.DiscoveryRecord{File: parentFile, Parent: owner, Productions: contributors}
	record.Refs = discoveryReferences(nil, object)
	l.Index.Records[id] = record
}
