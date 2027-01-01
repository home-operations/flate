package discovery

import (
	"cmp"
	"context"
	"path/filepath"
	"slices"

	"github.com/home-operations/flate/internal/core/kustpath"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

func (p *entryPlanner) reach(ctx context.Context, root *clusterRoot) error {
	start := p.head
	var err error
	for p.head < len(p.queue) {
		visit := &p.queue[p.head]
		key := occurrenceIdentity(visit.occurrence)
		state, known := p.seen[key]
		if !known {
			state = rootVisitState{index: len(p.seen) + 1, initial: visit.scope == &p.scope}
			p.seen[key] = state
			visit.first = true
		}

		_, _, hasPath := visit.occurrence.SourcePath()
		p.recordReach(root, visit, hasPath)
		var next *rootScope
		if !visit.occurrence.RequiresBuild && (hasPath || visit.occurrence.Identity.KindInfo().Runnable) {
			resolved := rootApplication{visit: visit, state: state, object: visit.occurrence.EffectiveObject()}
			next, err = p.visitApplications(ctx, root, &resolved)
			if err != nil {
				break
			}
			if visit.first && resolved.state.prepared != nil {
				p.seen[key] = resolved.state
			}
		}
		visit.scope = nil
		p.head++
		if next != nil {
			p.enqueue(next)
		}
	}
	// A pending source must leave the completed visits visible before the retry.
	completed := p.queue[start:p.head]
	root.Occurrences = slices.Grow(root.Occurrences, len(p.seen)-len(root.Occurrences))
	for _, visit := range completed {
		if visit.first {
			root.Occurrences = append(root.Occurrences, *visit.occurrence)
		}
	}
	clear(completed)
	return err
}

func (p *entryPlanner) enqueue(scope *rootScope) {
	p.queue = slices.Grow(p.queue, len(scope.occurrences))
	for i := range scope.occurrences {
		p.queue = append(p.queue, rootVisit{occurrence: &scope.occurrences[i], scope: scope})
	}
}

//nolint:nilnil // An occurrence without an application leaves the queue unchanged.
func (p *entryPlanner) visitApplications(
	ctx context.Context, root *clusterRoot, resolved *rootApplication,
) (*rootScope, error) {
	var runnable bool
	resolved.application, runnable = runnableApplication(resolved.object, resolved.visit.occurrence)
	if resolved.visit.first {
		if err := p.followReferences(ctx, root, resolved); err != nil {
			return nil, err
		}
	}
	if !runnable {
		return nil, nil
	}
	return p.follow(ctx, root, resolved)
}

func (p *entryPlanner) recordReach(root *clusterRoot, visit *rootVisit, hasPath bool) {
	if len(p.roots) < 2 || visit.scope.parent == nil || !hasPath || visit.occurrence.RequiresBuild {
		return
	}
	if root.reached == nil {
		root.reached = map[selection.OccurrenceID]struct{}{}
	}
	root.reached[physicalDeclaration(visit.occurrence)] = struct{}{}
}

//nolint:nilnil // A completed route has no further visits to queue.
func (p *entryPlanner) follow(
	ctx context.Context, root *clusterRoot, resolved *rootApplication,
) (*rootScope, error) {
	visit := resolved.visit
	occurrence := visit.occurrence
	application := &resolved.application
	state := resolved.state
	resolved.origin = cmp.Or(visit.scope.seed, occurrence)
	var resolvedTarget rootTarget
	target := &resolvedTarget
	replay := state.initial && !visit.first
	if replay {
		if state.prepared == nil {
			return nil, nil
		}
		target = &state.prepared.target
	} else {
		target.reference = sourceReference(resolved.object, application.Source)
		target.reference.NamedResource = application.Source
		source, err := p.source(ctx, root, resolved, &target.reference)
		if err != nil {
			return nil, err
		}
		target.source = source
	}
	source := &target.source
	route := rootRoute{
		origin: physicalDeclaration(resolved.origin), index: state.index,
		declaration: source.declaration, object: source.object, entry: source.entry,
		material: source.input.MaterialKey(store.ArtifactContent | store.ArtifactRevision | store.ArtifactOrigin),
	}
	if _, complete := p.routes[route]; complete {
		return nil, nil
	}
	var scope *rootScope
	if replay {
		// A repeated seed MUST use the original target and the scope prepared under its authority.
		prepared := &state.prepared.scope
		scope = &rootScope{occurrences: prepared.occurrences, parent: prepared.parent, seed: resolved.origin}
	} else {
		var err error
		scope, err = p.prepareRoute(ctx, root, resolved, target)
		if err != nil {
			return nil, err
		}
	}
	p.completeRoute(root, &route, target, scope)
	return scope, nil
}

//nolint:nilnil // An unavailable target does not add a scope to the queue.
func (p *entryPlanner) prepareRoute(
	ctx context.Context, root *clusterRoot, resolved *rootApplication, target *rootTarget,
) (*rootScope, error) {
	visit := resolved.visit
	occurrence := visit.occurrence
	seed := p.coordinates[occurrence.Declaration]
	application := &resolved.application

	input := target.source.input
	application.Path = filepath.ToSlash(filepath.Clean(manifest.NormalizeClaimBase(application.Path)))
	target.path = application.Path
	declaration := physicalDeclaration(occurrence)
	qualifies := seed && p.bootstrapRoot(root, occurrence, &target.source, application)
	absolute, local := p.followTarget(root, input, target.path, seed)
	target.local = local
	if absolute == "" {
		if qualifies {
			root.qualifying = append(root.qualifying, declaration)
		}
		return nil, nil
	}
	total := 0
	_, err := p.session.loadAt(ctx, absolute, &total, &sourceLoad{
		work: p.session.cfg.Work.Source(application.Source).Record(manifest.WorkPreparation, absolute),
	})
	if err != nil {
		return nil, err
	}
	children, err := p.followOutput(ctx, input, resolved, absolute)
	if err != nil {
		return nil, err
	}
	var scope *rootScope
	if resolved.state.initial {
		resolved.state.prepared = &preparedRootRoute{target: *target}
		scope = &resolved.state.prepared.scope
	} else {
		scope = new(rootScope)
	}
	*scope = rootScope{occurrences: children, parent: visit.scope, seed: resolved.origin}
	if err := p.prepareScope(ctx, scope); err != nil {
		return nil, err
	}
	if qualifies {
		root.qualifying = append(root.qualifying, declaration)
	}
	pinned := p.session.pinnedWorkingTreeClaims(
		p.session.cfg.Input.LocalPath,
		[]selection.OccurrenceFacts{*occurrence},
	)
	if len(pinned.index.Claims) != 0 {
		if root.pinned == nil {
			root.pinned = make(map[string]struct{}, len(pinned.index.Claims))
		}
		for prefix := range pinned.index.Claims {
			root.pinned[prefix] = struct{}{}
		}
	}
	return scope, nil
}

func (p *entryPlanner) completeRoute(
	root *clusterRoot, route *rootRoute, target *rootTarget, scope *rootScope,
) {
	if p.routes == nil {
		p.routes = map[rootRoute]struct{}{}
	}
	p.routes[*route] = struct{}{}
	if scope == nil || !target.local {
		return
	}
	for i := range scope.occurrences {
		if physicalDeclaration(&scope.occurrences[i]) == route.origin {
			root.recordAnchor(target.path, &target.reference)
			return
		}
	}
}

func (r *clusterRoot) recordAnchor(target string, reference *manifest.Reference) {
	var source manifest.NamedResource
	if reference.BindsSource() {
		source = reference.NamedResource
	}
	i := slices.IndexFunc(r.anchors, func(anchor bootstrapAnchor) bool { return anchor.target == target })
	if i < 0 {
		r.anchors = append(r.anchors, bootstrapAnchor{target: target, source: source})
	} else if r.anchors[i].source == (manifest.NamedResource{}) {
		r.anchors[i].source = source
	}
}

type entryScope uint8

const (
	entryUnscoped entryScope = iota
	entryRejected
	entryAccepted
)

func (p *entryPlanner) scopedEntry(
	ctx context.Context, id manifest.NamedResource, source manifest.BaseManifest, scope *rootScope,
) (entryScope, error) {
	if !manifest.BootstrapSourceEligible(source, true, nil) {
		return entryUnscoped, nil
	}
	admission := p.session.admission()
	selected := scopedSource{object: source}
	if admission.sourceRoots.directory(id) != "" {
		selected.input = admission.entryArtifact(id, nil, &selected)
	}
	var target string
	for _, candidate := range scope.checkoutTargets(admission) {
		application := &candidate.application
		if application.Source != id {
			continue
		}
		path := candidate.checkoutPath
		if candidate.explicit {
			occurrence := candidate.occurrence
			path = admission.checkoutTarget(application, occurrence, occurrence.EffectiveObject(), &selected)
		}
		if len(path) > len(target) {
			target = path
		}
	}
	if target == "" {
		return entryUnscoped, nil
	}
	shadowed, err := p.checkoutShadows(ctx, scope, source, target)
	if err != nil || shadowed {
		return entryRejected, err
	}
	return entryAccepted, nil
}

func (p *entryPlanner) checkoutShadows(
	ctx context.Context, scope *rootScope, source manifest.BaseManifest, target string,
) (bool, error) {
	admission := p.session.admission()
	id := source.Named()
	explicit := admission.sourceRoots.directory(id) != ""
	preferred := manifest.BootstrapSourceEligible(source, explicit, admission.remotes)
	shadows := func(path string) bool {
		relation := kustpath.RelateHost(target, path)
		return relation == kustpath.HostAncestor || relation == kustpath.HostEqual && !preferred
	}
	type sourceKey struct {
		scope *rootScope
		id    manifest.NamedResource
	}
	sources := map[sourceKey]scopedSource{}
	// A broader target MUST NOT displace a narrower self-applying entry.
	for candidateScope, candidate := range scope.checkoutTargets(admission) {
		other := &candidate.application
		if other.Source == id || !candidate.explicit &&
			!shadows(candidate.checkoutPath) && !shadows(admission.entryOrigin(other, nil)) {
			continue
		}
		key := sourceKey{scope: candidateScope, id: other.Source}
		selected, known := sources[key]
		if !known {
			group := entrySourceGroup{reference: manifest.Reference{NamedResource: other.Source}}
			_, declaration, err := p.loadSourceDeclaration(ctx, candidateScope, &group)
			switch {
			case err != nil:
				return false, err
			case declaration != nil && declaration.RequiresBuild:
			default:
				selected.object = group.object
				selected.input = admission.entryArtifact(other.Source, nil, &selected)
			}
			sources[key] = selected
		}
		observed := selected.input.ApplicationOrigin(other.Path)
		path := observed
		switch {
		case observed != "":
		case candidate.explicit:
			occurrence := candidate.occurrence
			path = admission.checkoutTarget(other, occurrence, occurrence.EffectiveObject(), &selected)
		default:
			path = candidate.checkoutPath
		}
		if shadows(path) && (observed != "" ||
			manifest.BootstrapSourceEligible(selected.object, path != target || candidate.explicit, admission.remotes)) {
			return true, nil
		}
	}
	return false, nil
}

type scopedEntryTarget struct {
	occurrence   *selection.OccurrenceFacts
	application  manifest.EntryApplication
	checkoutPath string
	explicit     bool
}
