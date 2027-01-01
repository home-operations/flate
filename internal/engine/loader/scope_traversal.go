package loader

import (
	"context"
	"io/fs"
	"path"
	"path/filepath"
	"slices"

	fluxkustomize "github.com/fluxcd/pkg/kustomize"

	"github.com/home-operations/flate/internal/engine/kustomize/kustomizeinput"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/pkg/manifest"
)

type scopeTraversal struct {
	visits        []graphVisit
	reached       selection.RootEligibility
	controlled    bool
	unknownRecipe bool
}

type scopeContribution struct {
	owner, source  manifest.NamedResource
	visits         []graphVisit
	context        graphContext
	recipe         scopeRecipe
	unshared       bool
	active         bool
	applies        bool
	membershipOnly bool
	input          int
}

func (s *scopeContribution) appliesToResources() bool {
	return s.active && s.applies && !s.membershipOnly
}

func (l *Loader) reuseWalk(source *parsedSource, root *graphVisit) (physicalWalk, bool) {
	key := root.graphContext
	walk, known := source.walk(&key)
	entry := !known && key.entryResources
	if entry {
		key.entryResources = false
		walk, known = source.walk(&key)
	}
	if !known {
		return physicalWalk{}, false
	}
	if walk.cached != nil && walk.visits == nil {
		walk, known = l.restoreWalk(root, walk.cached)
		if !known {
			return physicalWalk{}, false
		}
		source.walks.values[key] = walk
	} else if len(walk.visits) != 0 {
		first := &walk.visits[0]
		if walk.sourceRoot != l.SourceRoot || first.prefix != root.prefix || first.localBase != root.localBase {
			return physicalWalk{}, false
		}
	}
	return walk, !entry || l.entryWalkReady(&walk)
}

// Entry walks skip nested directories and must restore documents before checking failures.
func (l *Loader) entryWalkReady(walk *physicalWalk) bool {
	if walk.cached != nil {
		if len(walk.cached.Listed) != 0 {
			return false
		}
	} else if len(walk.inputs) == 0 || slices.ContainsFunc(walk.inputs, func(i walkInput) bool { return i.listed }) {
		return false
	}
	for i := range walk.visits {
		visit := &walk.visits[i]
		if visit.document == nil {
			doc := l.documents.cache[visit.file]
			if doc.deferred != nil || doc.objects == nil {
				return false
			}
		}
	}
	return true
}

func (l *Loader) scopeWalk(rootArg *graphVisit) []graphVisit {
	root := *rootArg

	walk, seen := l.scopes.walks[root.graphContext]
	if seen {
		return walk.visits
	}
	source := l.sourceFacts(root.root)
	key := root.graphContext
	if physical, known := l.reuseWalk(&source, &root); known {
		walk.visits, walk.unknownRecipe = physical.visits, physical.unknownRecipe
		l.scopes.walks[root.graphContext] = walk
		return walk.visits
	}

	var visits []graphVisit
	var inputs []walkInput
	if k := l.documents.cache[filepath.Join(root.root, root.dir)].body; k != nil {
		visits = make([]graphVisit, 0, len(k.Resources)+len(k.Components)+1)
	}
	work := l.scopeWork(&root)
	w := traversal{work: work, documents: l.documents, loader: l, scopeVisits: &visits}
	if l.inputCaches[root.root] != nil {
		w.scopeInputs = &inputs
	}
	collect := func(v graphVisit) bool {
		if origin := new(l.documents).localPath(v.file); origin != v.file {
			v.origin = origin
		}
		if local := v.localCoordinate(); local != "" {
			v.localFile = filepath.Join(l.SourceRoot, filepath.FromSlash(local))
		}
		visits = append(visits, v)
		return true
	}
	physicalRoot := root
	physicalRoot.owner, physicalRoot.source, physicalRoot.input, physicalRoot.membershipOnly = manifest.NamedResource{}, manifest.NamedResource{}, 0, false
	w.walk(context.TODO(), physicalRoot, collect)
	walk.visits, walk.unknownRecipe = visits, w.unknownRecipes != 0
	source.walks.values[key] = physicalWalk{
		sourceRoot: l.SourceRoot, visits: visits, inputs: inputs, unknownRecipe: walk.unknownRecipe,
	}
	l.scopes.walks[root.graphContext] = walk

	return walk.visits
}

func (l *Loader) visitScope(rootArg *graphVisit, membershipOnly bool) {
	root := *rootArg

	root.role = kustomizeinput.Resource
	visits := l.scopeWalk(new(root))
	ks, _ := l.Store.Get[*manifest.Kustomization](root.owner)
	if ks == nil {
		record, _ := l.Index.Lookup(root.owner)
		ks, _ = l.IndexedObject(root.owner, record).Obj.(*manifest.Kustomization)
	}
	unshared := !membershipOnly && ks != nil && len(ks.Components) != 0
	var unknownComponent bool
	if unshared {
		visits, unknownComponent = l.scopeComponents(&root, visits, ks)
	}
	l.recordScopeVisits(&root, visits, membershipOnly, unshared)
	if unknownComponent {
		l.scopes.contributions[len(l.scopes.contributions)-1].recipe |= scopeUnknownRecipe
	}
}

func (l *Loader) scopeComponents(
	root *graphVisit,
	visits []graphVisit,
	ks *manifest.Kustomization,
) ([]graphVisit, bool) {
	namespace := root.namespace
	for i := range visits {
		visit := &visits[i]
		if visit.document != nil && visit.dir == root.dir {
			namespace = visit.namespace
			break
		}
	}
	combined := slices.Clone(visits)
	unknown := false
	for _, component := range ks.Components {
		if !fluxkustomize.IsLocalRelativePath(component) {
			continue
		}
		child := *root
		child.dir = path.Join(root.dir, filepath.ToSlash(component))
		file := filepath.Join(root.root, child.dir)
		inputFile := new(l.documents).input(file)
		info, err := fs.Stat(inputFile.fs, inputFile.name)
		new(l.documents).rememberStat(file, info, err)
		if err != nil && ks.IgnoreMissingComponents {
			continue
		}
		child.namespace = namespace
		child.edge, child.throughComponent = kustomizeinput.Component, true
		combined = append(combined, l.scopeWalk(new(child))...)
		unknown = unknown || l.scopes.walks[child.graphContext].unknownRecipe
	}
	return combined, unknown
}

func (l *Loader) recordScopeVisits(root *graphVisit, visits []graphVisit, membershipOnly, unshared bool) {
	l.scopes.contributions = append(
		l.scopes.contributions,
		scopeContribution{
			owner:          root.owner,
			source:         root.source,
			visits:         visits,
			context:        root.graphContext,
			unshared:       unshared,
			membershipOnly: membershipOnly,
			input:          root.input,
		},
	)
	contribution := len(l.scopes.contributions) - 1
	scope := &l.scopes.contributions[contribution]
	if l.scopes.walks[root.graphContext].unknownRecipe {
		scope.recipe |= scopeUnknownRecipe
	}
	applies := root.owner != (manifest.NamedResource{}) ||
		l.entry == entryKustomize && filepath.Join(root.root, root.dir) == l.entryPath
	for i := range visits {
		v := &visits[i]
		scope.recipe |= l.visitRecipe(v)
		ref := scopeVisit{contribution: contribution, visit: i}
		l.scopes.visits[v.file] = append(l.scopes.visits[v.file], ref)
		if v.localFile != "" && v.localFile != v.file {
			l.scopes.visits[v.localFile] = append(l.scopes.visits[v.localFile], ref)
		}
		if v.origin != "" && v.origin != v.file && v.origin != v.localFile {
			l.scopes.visits[v.origin] = append(l.scopes.visits[v.origin], ref)
		}
		if applies || l.documents.eager || v.role != kustomizeinput.Resource {
			continue
		}
		objects := l.documents.cache[v.file].objects
		for j := range objects {
			child := &objects[j]
			object := child.Obj
			application := false
			if child.fact != nil {
				object = child.fact.facts.catalog
				application = child.fact.hasPath
			} else if object != nil {
				_, _, application = object.SourcePath()
			}
			applies = applies || manifest.KindOf(object).Runnable || application
		}
	}
	scope.applies = applies
}

func (l *Loader) scopeWork(root *graphVisit) *manifest.WorkRecord {
	var work *manifest.WorkRecord
	if l.work != nil {
		work = l.work
		if sourceWork := l.scopes.traversalWork[root.root]; root.source == (manifest.NamedResource{}) &&
			sourceWork != nil {
			work = sourceWork
		}
		if root.input != 0 {
			source := &l.scopes.sources[l.scopes.inputs[root.input-1].source]
			if source.id == root.source && source.root == root.root {
				work = l.Options.Work.Traversal(source.id)
			}
		}
	}
	return work
}
