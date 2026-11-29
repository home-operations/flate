package orchestrator

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/controllers/kustomization"
	sourcectrl "github.com/home-operations/flate/internal/engine/controllers/source"
	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type orchestratorExistence struct {
	*manifest.DiscoveryIndex

	o            *Orchestrator
	construction bool
}

func (e *orchestratorExistence) IsFileIndexed(id manifest.NamedResource) bool {
	if e.o.loader != nil {
		return e.o.loader.IsFileIndexed(id)
	}
	return e.DiscoveryIndex.IsFileIndexed(id)
}

//nolint:gocritic // The admission contract requires an independent request snapshot.
func (e *orchestratorExistence) Promote(
	ctx context.Context,
	request selection.PrepareRequest,
	id manifest.NamedResource,
) (bool, error) {
	if e.o.preparation != nil {
		return e.promotePrepared(ctx, request, id)
	}
	if !e.o.selection.Snapshot().Output(manifest.NamedResource{}) {
		if _, known := e.DiscoveryIndex.Lookup(id); !known && e.o.store.GetObject(id) == nil {
			return e.promoteAdmission(ctx, request, id)
		}
		return e.promoteSelected(ctx, &request, id)
	}
	if object := e.o.store.GetObject(id); object != nil {
		return promotableDeclaration(object), nil
	}
	return e.promoteFull(ctx, &request, id)
}

func promotableDeclaration(object manifest.BaseManifest) bool {
	for range selection.Declarations([]store.Child{{Obj: object}}) {
		return true
	}
	return false
}

func (e *orchestratorExistence) promoteSelected(
	ctx context.Context,
	request *selection.PrepareRequest,
	id manifest.NamedResource,
) (bool, error) {
	reads := request.Reads
	captured := reads
	if captured == nil {
		captured = &store.ReadSet{}
		captured.Init(e.o.store, id, nil)
		defer captured.Retire()
	}
	request.Reads = captured
	_, err := e.o.ksc.KeepEmitted(ctx, manifest.NamedResource{}, *request)
	if err != nil {
		return false, err
	}
	if captured.GetObject(id) == nil {
		return e.promoteAdmission(ctx, *request, id)
	}
	return e.o.selection.Snapshot().Reconcile(id), nil
}

func (e *orchestratorExistence) promoteFull(
	ctx context.Context,
	request *selection.PrepareRequest,
	id manifest.NamedResource,
) (bool, error) {
	reads := request.Reads
	if reads == nil {
		reads = &store.ReadSet{}
		reads.Init(e.o.store, id, nil)
		defer reads.Retire()
	}
	request.Reads = reads
	record, _ := e.o.index.Lookup(id)
	if record.Declaration != nil && !promotableDeclaration(record.Declaration) {
		return false, nil
	}
	productions := reads.Promotions(id, e.o.index)
	if e.construction && len(productions) == 0 && record.Path != "" && record.Builder == "" {
		productions = []manifest.Production{
			{Path: record.Path, File: record.File, Authored: record.Authored, Source: manifest.BootstrapSourceID},
		}
	}
	for i := range productions {
		production := &productions[i]
		children, err := loader.Promote(ctx, e.o.store, id, loader.PromoteOptions{Record: *production, Reads: reads})
		if err != nil {
			return false, err
		}
		for child := range selection.Declarations(children) {
			if err := ctx.Err(); err != nil {
				return false, fmt.Errorf("context: %w", err)
			}
			if !reads.Valid() {
				return false, nil
			}

			reads.Admit(child, child.SourceSupport, production.Owner)
		}
		if e.o.store.GetObject(id) != nil {
			reads.Productions(id, e.o.index)
			return true, nil
		}
	}

	return e.promoteAdmission(ctx, *request, id)
}

//nolint:gocritic // The admission contract requires an independent request snapshot.
func (e *orchestratorExistence) promotePrepared(
	ctx context.Context,
	request selection.PrepareRequest,
	id manifest.NamedResource,
) (bool, error) {
	reads := request.Reads
	if err := ctx.Err(); err != nil {
		return false, fmt.Errorf("context: %w", err)
	}
	obj := e.o.store.GetDeclaration(id)
	if reads != nil {
		obj = reads.GetDeclaration(id)
	}
	if obj == nil {
		return e.promoteAdmission(ctx, request, id)
	}
	return slices.Contains(e.o.preparation.Needed, id), nil
}

//nolint:gocritic // The admission contract requires an independent request snapshot.
func (e *orchestratorExistence) promoteAdmission(
	ctx context.Context,
	request selection.PrepareRequest,
	id manifest.NamedResource,
) (bool, error) {
	reads := request.Reads
	if e.o.admission == nil || reads == nil || reads.GetDeclaration(reads.ID()) == nil {
		return false, nil
	}
	return e.o.admission.Publish(ctx, id, reads, func(child store.Child) (bool, error) {
		if !reads.Valid() {
			return false, nil
		}
		if e.construction {
			reads.AdmitConstructed(&child)
			return e.o.store.GetDeclaration(id) != nil, nil
		}
		request.Generation = slices.Collect(selection.Declarations([]store.Child{child}))
		if len(request.Generation) == 0 {
			return false, nil
		}
		return e.o.ksc.KeepEmitted(ctx, manifest.NamedResource{}, request)
	})
}

func (o *Orchestrator) watchRun(ctx context.Context) func() {
	o.cfg.work.Scope().Reserve(len(o.index.Records))
	if o.selection.Snapshot().Output(manifest.NamedResource{}) {
		o.configureControllers()
	}
	// Cycle failures MUST publish before scheduler admission of emitted objects.
	return o.store.AddListener(store.EventObjectAdded, func(id manifest.NamedResource, _ any) {
		if !id.KindInfo().Render {
			return
		}
		// Only caller cancellation can fail publication; Scheduler.Run returns it.
		if err := o.updateDependencyGraphFor(ctx, id); err != nil {
			return
		}
	}, false)
}

func (o *Orchestrator) run(ctx context.Context) error {
	defer o.watchRun(ctx)()
	return o.runDAG(ctx)
}

// Configure MUST precede dispatch; controllers freeze shaping config on start.
func (o *Orchestrator) configureControllers() {
	o.configureControllerStage(false)
}

func (o *Orchestrator) configureControllerStage(construction bool) {
	o.configureSources(false, construction)
	existence := &orchestratorExistence{DiscoveryIndex: o.index, o: o}
	common := base.Options{
		Construction: construction,
		Cache:        o.cache,
		SkipKinds:    o.cfg.HelmOptions.SkipKinds,
		Session:      o.selection,
		Loader:       o.loader,
		Index:        o.index,
		Existence:    existence,
		Missing:      o.cfg.missing,
	}
	if o.admission != nil {
		common.PreparedGeneration = o.admission.PreparedGeneration
	}
	var localInputs map[manifest.NamedResource]*kustomize.LocalInputs
	if o.kustomizeInputs != nil {
		localInputs = o.kustomizeInputs.prepared
	}
	o.ksc.Configure(kustomization.Options{
		LocalInputs:         localInputs,
		Discovery:           o.discoveryResult,
		Options:             common,
		StrictSubstitutions: o.cfg.StrictSubstitutions,
	}, o.cfg.SourceRetry)
	o.hrc.Configure(common)
	o.rsc.Configure(common)
	o.agc.Configure(common)
}

func (o *Orchestrator) collectResult(ctx context.Context, runErr error) (*Result, error) {
	assessment := o.store.AssessProducers()
	if o.admission != nil {
		assessment.Warnings = o.admission.Warnings(assessment.Warnings)
	}
	res := &Result{
		Work:     o.freezeWork(),
		Failed:   map[manifest.NamedResource]store.StatusInfo{},
		Orphans:  map[manifest.NamedResource]string{},
		Blocked:  map[manifest.NamedResource][]manifest.NamedResource{},
		Warnings: assessment.Warnings,
	}
	if o.discoveryResult != nil {
		res.lookupFailures = slices.Clone(o.discoveryResult.LookupFailures)
		res.lookupEvidence = o.discoveryResult.LookupEvidence
	}
	// Completed inventory survives a failed successor; diagnostics remain attached to its input.
	failed := o.store.FailedResources()
	res.Manifests, res.emissions = o.collectCompletedManifests(assessment.GeneratedOverlaps)
	res.catalog = o.loader.DetachCatalog()
	if res.catalog.EntryScopes != nil {
		for owner, scope := range *res.catalog.EntryScopes {
			if !scope.Current() && failed[owner].Outcome() == store.OutcomeFailed &&
				!slices.Contains(res.lookupFailures, owner) {
				res.lookupFailures = append(res.lookupFailures, owner)
			}
		}
		slices.SortFunc(res.lookupFailures, manifest.NamedResource.Compare)
	}
	discovered := o.index
	o.index = selection.ProjectIndex(o.index, o.selection.Snapshot())
	o.store.SetDiscoveryIndex(o.index)
	maps.Copy(res.Failed, failed)
	snapshot := selection.Snapshot{
		Store:    o.store,
		Index:    o.index,
		Facts:    res.catalog,
		Decision: o.selection.Snapshot(),
		Failed:   failed,
		Entry:    o.entryBinding.Projection(),
	}
	predictedOrderingFailure := false
	for id, references := range snapshot.Predictions() {
		var reads store.ReadSet
		reads.Init(o.store, id, nil)
		waiter := depwait.Waiter{
			Store: &reads, Parent: id, Missing: o.cfg.missing, Decision: snapshot.Decision,
		}
		if err := waiter.Prediction(ctx, &reads, references, discovered); err != nil {
			res.Failed[id] = store.FailureStatus(err)
			decision := snapshot.Decision
			predictedOrderingFailure = predictedOrderingFailure ||
				decision.ReadinessDemand(id) && decision.EvaluationOnly(id) && decision.Assess(id)
		}
		reads.Retire()
	}
	if runErr == nil && predictedOrderingFailure {
		runErr = o.aggregateFailures(res.Failed)
	}
	snapshot.Decision.ProjectOrderingFailures(res.Failed)
	maps.Copy(res.Orphans, o.orphans)
	for id, info := range res.Failed {
		if info.IsDependencyFailure() {
			res.Blocked[id] = info.BlockedBy()
		}
	}
	return res, runErr
}

// Accepted completed output MUST remain available after a failed successor.
func (o *Orchestrator) collectCompletedManifests(
	overlaps map[manifest.NamedResource]map[manifest.NamedResource]struct{},
) ([]manifest.DocumentBatch, []selection.EmissionFacts) {
	var emissions []selection.EmissionFacts
	var objects []manifest.BaseManifest
	for info := range manifest.Kinds() {
		if info.Runnable {
			objects = append(objects, o.store.ListObjects(info.Group, info.Kind)...)
		}
	}
	slices.SortFunc(objects, func(a, b manifest.BaseManifest) int { return a.Named().Compare(b.Named()) })
	for _, obj := range objects {
		id := obj.Named()
		effective, _, attempt := o.store.GetEmission(id)
		attempt.Finish()
		if effective == nil || len(attempt.Manifests) == 0 {
			continue
		}
		emission := selection.EmissionFacts{
			Emitter: obj, Parent: obj, ParentAttributed: !manifest.KindOf(obj).Render,
		}
		if emission.ParentAttributed {
			parent, recorded := o.store.Parent(id, o.index)
			emission.Parent, emission.ParentRecorded = o.store.GetObject(parent), recorded
		}
		policy := obj.EmissionPolicy()
		emission.Documents = make([]selection.DocumentFact, len(attempt.Manifests))
		for i := range attempt.Manifests {
			doc := attempt.Manifests[i].Document
			child := attempt.DocumentChild(i)
			_, shared := overlaps[id][child]
			emission.Documents[i] = selection.DocumentFact{
				Document: doc, Original: attempt.Originals[i],
				Identity: policy.EmittedIdentity(doc), Child: child, GeneratedOverlap: shared,
			}
		}
		emissions = append(emissions, emission)
	}
	snapshot := selection.Snapshot{
		Store:            o.store,
		Index:            o.index,
		Decision:         o.selection.Snapshot(),
		RestrictedLookup: o.cfg.Selection.RestrictedPackageLookup(),
		Emissions:        emissions,
		Entry:            o.entryBinding.Projection(),
	}
	if o.loader != nil {
		catalog := o.loader.DetachCatalog()
		snapshot.Facts, snapshot.EntryScopes = catalog, catalog.EntryScopes
	}
	snapshot.CollectEmissions(nil)
	return snapshot.Manifests, emissions
}

func (o *Orchestrator) stop() {
	o.inputs.Close()
	o.tasks.BlockTillDone()
	o.sweepProbes(true)
	o.preparation = nil
	o.admissionPreparation.Retire()
	o.admissionPreparation = nil
	o.discoveryResult.Close()
	o.discoveryResult = nil
	o.session.Close()
	o.loader.Close()
	if o.unsubStatus != nil {
		o.unsubStatus()
		o.unsubStatus = nil
	}
	o.cfg.StatusListener = nil
}

func (o *Orchestrator) configureSources(bootstrap, construction bool) {
	owner := o
	session := o.selection
	configuredLoader, index := o.loader, o.loader.Index
	if bootstrap {
		owner = &Orchestrator{store: o.store, loader: o.loader, index: o.loader.Index, admission: o.admission}
		session = nil
		configuredLoader, index = nil, nil
	}
	o.src.Configure(
		sourcectrl.FetchOptions{
			Session:   session,
			Loader:    configuredLoader,
			Admission: o.admission,
		},
		o.cfg.SourceRetry,
	)
	o.src.Controller.Configure(
		base.Options{
			Construction: construction,
			Session:      session,
			Loader:       o.loader,
			Index:        index,
			Missing:      o.cfg.missing,
			Existence:    &orchestratorExistence{DiscoveryIndex: o.loader.Index, o: owner, construction: bootstrap},
		},
	)
}
