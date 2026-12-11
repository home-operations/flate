package discovery

import (
	"cmp"
	"context"
	"iter"
	"slices"

	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source/safepath"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

func (w *qualificationWalk) advance(ctx context.Context, hadCandidates bool) error {
	a, q := w.admission, w.q
	w.prepareProjectedOperands(ctx)
	if !q.closed && a.entryDemand && (len(q.packages) != 0 || len(q.active) != 0) {
		if err := w.advanceOperands(ctx); err != nil {
			return err
		}
		if q.pending || w.enoughMatches() {
			if q.pending {
				q.matches, q.winners = nil, nil
			}
			return nil
		}
	}
	if err := w.visitPublishedRoots(ctx); err != nil {
		return err
	}
	lostMatch := !q.pending && len(q.matches) == 0 && hadCandidates
	fullMatch := w.enoughMatches() && q.loader.Options.Session.Snapshot().Output(manifest.NamedResource{})
	if q.closed || lostMatch || fullMatch {
		if err := w.observe(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (w *qualificationWalk) advanceOperands(ctx context.Context) error {
	q := w.q
	if err := w.observe(ctx); err != nil {
		return err
	}
	if q.pending || w.selectedTargetsReached() {
		return nil
	}
	q.operandsSettled = false
	if q.session != nil && !q.session.finalized {
		q.pending = true
		return nil
	}
	before := len(q.active)
	for _, operands := range q.packages {
		ranked, err := w.rankEntryOperands(ctx, operands)
		if err != nil {
			return err
		}
		if err := w.admitOperandPackage(ctx, ranked); err != nil {
			return err
		}
	}
	q.packages = nil
	if len(q.active) > before {
		if q.changedOnly || len(w.admission.entryTargets) != 0 {
			q.candidates = []manifest.NamedResource{q.active[before]}
		} else {
			q.candidates = slices.Clone(q.active[before:])
		}
		q.pending = true
		return nil
	}
	failed, err := w.visitActiveOperands(ctx)
	if err != nil || q.pending {
		return err
	}
	q.operandsSettled = true
	if failed != (manifest.NamedResource{}) && len(q.matches) == 0 {
		q.pending = true
		q.candidates = []manifest.NamedResource{failed}
		w.reads.RequireQualification(failed)
		return nil
	}
	return nil
}

func (w *qualificationWalk) rankEntryOperands(
	ctx context.Context, operands []selection.OccurrenceFacts,
) ([]selection.OccurrenceFacts, error) {
	if !w.q.changedOnly || len(operands) <= 1 {
		return operands, nil
	}
	hints := make(map[manifest.NamedResource]int)
	for i := range operands {
		operand := &operands[i]
		_, target, applies := operand.SourcePath()
		if !applies || !operand.Identity.KindInfo().Structural {
			continue
		}
		hint, err := w.q.loader.EntryProducerHint(ctx, w.admission.input, target)
		if err != nil {
			return nil, err
		}
		if hint {
			hints[operand.Identity] = 1
		}
	}
	if len(hints) == 0 {
		return operands, nil
	}
	ranked := slices.Clone(operands)
	slices.SortStableFunc(ranked, func(a, b selection.OccurrenceFacts) int {
		return cmp.Compare(hints[b.Identity], hints[a.Identity])
	})
	return ranked, nil
}

func (w *qualificationWalk) prepareProjectedOperands(ctx context.Context) {
	a, q := w.admission, w.q
	a.entryMatch = w.matchEntryApplication()
	if q.closed || len(q.active) != 0 {
		return
	}
	changedPath := a.entryDemand && len(q.packages) == 0 && q.session != nil && q.session.cfg.Selection.Changed
	if len(a.entryTargets) == 0 && !changedPath {
		return
	}
	qualifies := w.projectedApplication
	if len(a.entryTargets) == 0 {
		direct := *w
		direct.projectedTargets = w.changedDefinitionTargets()
		qualifies = func(object manifest.BaseManifest) bool {
			projection := projectedPatch(object)
			if !projection.valid {
				return false
			}
			if projection.patches {
				return w.projectedApplication(object)
			}
			return len(direct.projectedTargets) != 0 && direct.projectedApplication(object)
		}
	}
	projections := q.loader.SourceFacts(manifest.BootstrapSourceID, w.reads).Context.TemplateProjections
	if len(projections) == 0 {
		return
	}
	if operands := w.projectedOperands(ctx, projections, qualifies); len(operands) != 0 {
		q.packages = [][]selection.OccurrenceFacts{operands}
	}
}

func (w *qualificationWalk) matchEntryApplication() manifest.BaseManifest {
	a := w.admission
	if len(a.entryTargets) == 0 || a.entryApplications == nil {
		return nil
	}
	for _, applications := range a.entryApplications {
		for i := range applications {
			application := &applications[i]
			if w.projectedApplication(application.Object) {
				return application.Object
			}
		}
	}
	return nil
}

type projectedOperandVisits struct {
	seen, visited map[manifest.NamedResource]bool
}

func (w *qualificationWalk) projectedOperands(
	ctx context.Context,
	projections map[manifest.NamedResource]manifest.TemplateProjection,
	qualifies func(manifest.BaseManifest) bool,
) []selection.OccurrenceFacts {
	l := w.q.loader
	entry := w.admission.input.OriginPath(w.admission.path)
	var operands []selection.OccurrenceFacts
	visits := projectedOperandVisits{
		seen:    make(map[manifest.NamedResource]bool),
		visited: make(map[manifest.NamedResource]bool),
	}
	for producer, projection := range projections {
		if !slices.ContainsFunc(projection.Objects, qualifies) &&
			(len(projection.Objects) == 0 || !w.projectedValuesMayChange(l.CatalogObject(producer))) {
			continue
		}
		if operand, ok := w.projectedOperand(ctx, producer, entry, visits); ok {
			operands = append(operands, operand)
		}
	}
	slices.SortFunc(operands, func(a, b selection.OccurrenceFacts) int { return a.Identity.Compare(b.Identity) })
	return operands
}

func (w *qualificationWalk) projectedOperand(
	ctx context.Context, producer manifest.NamedResource, entry string, visits projectedOperandVisits,
) (selection.OccurrenceFacts, bool) {
	l := w.q.loader
	seen, visited := visits.seen, visits.visited
	clear(visited)
	id := producer
	for !visited[id] {
		record, known := l.Index.Lookup(id)
		if !known || record.Parent == (manifest.NamedResource{}) || record.Parent.ReportHidden() {
			break
		}
		visited[id] = true
		id = record.Parent
	}
	if visited[id] {
		return selection.OccurrenceFacts{}, false
	}
	occurrence, known := l.Occurrence(id)
	if !known || !occurrence.Located || occurrence.Mounted == nil ||
		!containsDeclaration(entry, &occurrence.Declaration, occurrence.Mounted, nil) {
		return selection.OccurrenceFacts{}, false
	}
	if w.unavailableProjection(ctx, producer) || seen[id] {
		return selection.OccurrenceFacts{}, false
	}
	seen[id] = true
	return occurrence, true
}

// Only a located declaration can rule out a producer through its authored prerequisites.
func (w *qualificationWalk) unavailableProjection(ctx context.Context, id manifest.NamedResource) bool {
	l := w.q.loader
	occurrence, known := l.Occurrence(id)
	if !known || !occurrence.Located {
		return false
	}
	return projectionUnavailable(ctx, l, &occurrence, w.reads)
}

func projectionUnavailable(
	ctx context.Context, l *loader.Loader, occurrence *selection.OccurrenceFacts, reads *store.ReadSet,
) bool {
	if reads == nil {
		var captured store.ReadSet
		captured.Init(l.Store, occurrence.Identity, nil)
		defer captured.Retire()
		reads = &captured
	}
	waiter := depwait.Waiter{Store: reads, Parent: occurrence.Identity, Missing: l.Options.Missing}
	for ref := range occurrence.References(manifest.ReferenceRelations) {
		if ref.Use != "dependsOn" || l.IsFileIndexed(ref.NamedResource) {
			continue
		}
		gate := ref.DependencyRef
		gate.RequiresDeclaration = true
		if waiter.Classify(ctx, gate, manifest.DrainCascade).Kind == schedule.DependencyFailed {
			return true
		}
	}
	return false
}

func (w *qualificationWalk) visitActiveOperands(ctx context.Context) (manifest.NamedResource, error) {
	q := w.q
	var failed manifest.NamedResource
	for _, id := range q.active {
		if q.changedOnly && w.coveredOperand(id) {
			continue
		}
		obj := w.reads.GetDeclaration(id)
		if obj == nil || obj.Suspended() {
			continue
		}
		status, _ := w.reads.GetStatus(id)
		switch status.Outcome() {
		case store.OutcomeFailed, store.OutcomeBlocked:
			if failed == (manifest.NamedResource{}) {
				failed = id
			}
			continue
		case store.OutcomeSkipped, store.OutcomeSuspended:
			continue
		case store.OutcomePending, store.OutcomePassed, store.OutcomeUnchanged:
		}
		if q.session != nil {
			q.pending = true
			q.candidates = []manifest.NamedResource{id}
			break
		}
		q.root = id
		evidence := applicationEvidence{object: obj, root: id}
		w.captureOwner(&evidence)
		_, err := w.visit(ctx, &evidence)
		if err != nil || q.pending || w.selectedTargetsReached() {
			return failed, err
		}
	}
	return failed, nil
}

func (w *qualificationWalk) coveredOperand(id manifest.NamedResource) bool {
	if !id.KindInfo().Structural || len(w.q.matches) == 0 {
		return false
	}
	record, _ := w.q.loader.Index.Lookup(id)
	if record.Path == "" || !safepath.Contains(w.admission.input.LocalPath, record.Path) {
		return false
	}
	file := w.admission.input.OriginPath(record.Path)
	for i := range w.q.matches {
		match := &w.q.matches[i]
		owner, ok := match.object.(*manifest.Kustomization)
		if !ok || !match.visibleGeneration || match.source.artifact == nil {
			continue
		}
		output, accepted := acceptedApplicationOutput(w.reads, owner.Named())
		if accepted && slices.ContainsFunc(output.Children, func(child store.Child) bool {
			return child.Obj != nil && child.Obj.Named() == id
		}) && w.q.loader.EntryPackageReached(match.source.artifact, match.application.Path, owner, file) {
			return true
		}
	}
	return false
}

func (w *qualificationWalk) visitPublishedRoots(ctx context.Context) error {
	q := w.q
	roots := q.loader.EntryRoots(q.published(w.store, w.admission), w.reads)
	for i := range roots {
		evidence, err := w.root(ctx, &roots[i])
		if err != nil || q.pending {
			return err
		}
		if evidence == nil {
			continue
		}
		q.root = evidence.object.Named()
		_, err = w.visit(ctx, evidence)
		if err != nil || w.enoughMatches() || q.pending {
			return err
		}
	}
	if q.closed || !w.admission.entryDemand {
		return nil
	}
	inventories, err := w.admission.generatorInventories(ctx)
	if err != nil {
		return err
	}
	for _, frame := range inventories {
		batch := qualificationBatch{children: frame.children, private: true}
		_, err := w.follow(ctx, &batch, manifest.NamedResource{})
		if err != nil || w.enoughMatches() || q.pending {
			return err
		}
	}
	return nil
}

func (a *Admission) generatorInventories(ctx context.Context) ([]*declarationRender, error) {
	entry := a.entryPath()
	// An enclosing aggregate applies its transformations after the nested package builds.
	for _, dir := range slices.Backward(a.generatorPackages) {
		owner := manifest.NewEntryKustomization(manifest.BootstrapSourceID, dir, manifest.NamedResource{})
		frame, err := a.packageInventory(ctx, owner, inputprojection.Authored(a.Input()))
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err != nil {
			continue
		}
		inside := safepath.Contains(entry, dir)
		var applications []store.Child
		for i := range frame.children {
			child := &frame.children[i]
			application, applies := manifest.ApplicationFor(child.Obj)
			// Flux applies a package inside the entry through the generated root, so an installer there MUST be
			// followed to the generator it applies. An application of the entry or an ancestor stays out of
			// private evidence.
			installer := inside && !safepath.Contains(manifest.NormalizeClaimBase(application.Path), entry)
			if applies && (installer || !manifest.KindOf(child.Obj).Runnable) {
				applications = append(applications, *child)
			}
		}
		a.privateInventories = append(a.privateInventories, &declarationRender{owner: owner, children: applications})
	}
	a.generatorPackages = nil
	return a.privateInventories, ctx.Err()
}

// Physical package members start work without publishing an aggregate.
func (w *qualificationWalk) admitOperandPackage(ctx context.Context, operands []selection.OccurrenceFacts) error {
	decision := w.q.loader.Options.Session.Snapshot()
	for i := range operands {
		operand := &operands[i]
		obj := operand.EffectiveObject()
		if obj == nil || obj.Suspended() || operand.RequiresBuild {
			continue
		}
		id := obj.Named()
		hasPackageEvidence := operand.Structural != nil || operand.HasPath
		if !hasPackageEvidence && decision.EvaluationOnly(id) && len(w.q.loader.ProjectedObjects(obj)) == 0 {
			continue
		}
		child := store.Child{Obj: obj}
		unpublished := w.store.GetDeclaration(id) == nil
		input, consumesDocument := obj.(interface {
			ReconcileInput(map[string]any) manifest.ReconcileMetadata
		})
		if unpublished && operand.Declaration.File != "" && consumesDocument && input.ReconcileInput(nil).Consumes {
			var err error
			child, err = w.q.loader.OccurrenceObject(ctx, operand, w.admission.input)
			if err != nil {
				return err
			}
		}
		if child.Obj == nil {
			continue
		}
		if unpublished {
			w.reads.AdmitOperand(&child, manifest.BootstrapSourceID)
		}
		if manifest.KindOf(obj).Parent {
			w.q.active = append(w.q.active, id)
		}
	}
	return nil
}

func (p *entryPlanner) followReferences(ctx context.Context, root *clusterRoot, application *rootApplication) error {
	for ref := range application.visit.occurrence.References(manifest.ReferenceRelations) {
		if err := p.followReference(ctx, root, application, &ref); err != nil {
			return err
		}
	}
	return nil
}

func (p *entryPlanner) followReference(
	ctx context.Context, root *clusterRoot, application *rootApplication, ref *manifest.Reference,
) error {
	if !ref.IsSource() || !ref.NamedResource.KindInfo().IsSource() ||
		ref.NamedResource == application.application.Source {
		return nil
	}
	_, err := p.source(ctx, root, application, ref)
	return err
}

func (s *rootScope) checkoutTargets(admission *Admission) iter.Seq2[*rootScope, *scopedEntryTarget] {
	return func(yield func(*rootScope, *scopedEntryTarget) bool) {
		for scope := s; scope != nil; scope = scope.parent {
			scope.prepareCheckoutTargets(admission)
			for i := range scope.targets {
				if !yield(scope, &scope.targets[i]) {
					return
				}
			}
		}
	}
}

func (s *rootScope) prepareCheckoutTargets(admission *Admission) {
	if s.targets == nil {
		s.targets = []scopedEntryTarget{}
		for i := range s.occurrences {
			occurrence := &s.occurrences[i]
			object := occurrence.EffectiveObject()
			application, runnable := runnableApplication(object, occurrence)
			if !runnable || application.Source == (manifest.NamedResource{}) ||
				!checkoutNamespaceMatches(occurrence, object) {
				continue
			}
			s.targets = append(s.targets, scopedEntryTarget{
				occurrence: occurrence, application: application,
				explicit: admission.sourceRoots.directory(application.Source) != "",
			})
		}
	}
	if s.targetInput == admission.input {
		return
	}
	for i := range s.targets {
		target := &s.targets[i]
		if !target.explicit {
			occurrence := target.occurrence
			target.checkoutPath = admission.checkoutTarget(
				&target.application, occurrence, occurrence.EffectiveObject(), nil,
			)
		}
	}
	s.targetInput = admission.input
}
