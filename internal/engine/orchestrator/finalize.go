package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

func (o *Orchestrator) reportingIndex() *manifest.DiscoveryIndex {
	candidates := o.store.ListAs[*manifest.Kustomization](manifest.FluxKustomizeDomain, manifest.KindKustomization)
	snapshot := selection.Snapshot{Store: o.store, Index: o.index, Decision: o.selection.Snapshot()}
	if o.selection != nil {
		snapshot.Facts = o.loader.DetachCatalog()
	}
	for object := range snapshot.UnchangedDeclarations(o.cfg.Selection) {
		if ks, ok := object.(*manifest.Kustomization); ok {
			candidates = append(candidates, ks)
		}
	}
	slices.SortFunc(candidates, func(a, b *manifest.Kustomization) int { return a.Named().Compare(b.Named()) })
	return loader.Claims(o.store, o.repoRoot, candidates, o.index)
}

// detectOrphans finds failed resources a successful covering parent never emitted.
// Flux never sees these local files; failed-parent cascade victims remain failures.
func (o *Orchestrator) detectOrphans(
	failed map[manifest.NamedResource]store.StatusInfo,
	index *manifest.DiscoveryIndex,
) map[manifest.NamedResource]string {
	out := make(map[manifest.NamedResource]string)
	var reads store.ReadSet
	reads.Init(o.store, manifest.NamedResource{}, nil)
	defer reads.Retire()
	for id, info := range failed {
		if !id.KindInfo().Render {
			continue
		}
		emitted := false
		for range o.store.RenderedParents(id, o.index) {
			emitted = true
			break
		}
		if emitted {
			continue
		}
		record, _ := o.index.Lookup(id)
		file := record.File
		if file == "" {
			continue
		}
		var parent manifest.NamedResource
		for owners := range index.ClaimOwners(file, manifest.NamedResource{}, id, func(owner manifest.NamedResource) bool {
			object := index.Records[owner].Declaration
			source, _, _ := object.SourcePath()
			return o.admission.Provider(source, &reads, index) != store.ProviderFetch
		}) {
			parent = owners[0]
			break
		}
		if parent == (manifest.NamedResource{}) {
			continue
		}
		// A failed covering parent emitted nothing. Its children are cascade
		// victims and MUST retain the failure that attributes their root cause.
		if _, parentFailed := failed[parent]; parentFailed {
			continue
		}
		if status, _ := o.store.GetStatus(parent); status.Status == store.StatusReady {
			out[id] = info.Message
		}
	}
	return out
}

const orphanedMessage = "orphaned (not referenced by any parent kustomization.yaml)"

func (o *Orchestrator) classifyCompleted() {
	for id := range o.orphans {
		if info, _ := o.store.GetStatus(id); info.Status != store.StatusReady || info.Message != orphanedMessage {
			delete(o.orphans, id)
		}
	}
	failed := o.store.FailedResources()
	if len(failed) == 0 {
		return
	}
	orphans := o.detectOrphans(failed, o.reportingIndex())
	o.controllers.CompleteOrphans(orphans, orphanedMessage)
	if len(orphans) != 0 && o.orphans == nil {
		o.orphans = make(map[manifest.NamedResource]string)
	}
	for _, id := range slices.SortedFunc(maps.Keys(orphans), manifest.NamedResource.Compare) {
		o.orphans[id] = orphans[id]
	}
}

func (o *Orchestrator) resourceFailures(decision *selection.Decision) map[manifest.NamedResource]store.StatusInfo {
	failed := o.store.FailedResources()
	o.store.ReadinessFailures(decision.EvaluationSubjects(), failed)
	return failed
}

func (o *Orchestrator) finalize() error {
	decision := o.selection.Snapshot()
	failed := o.resourceFailures(decision)
	snapshot := selection.Snapshot{Store: o.store, Index: o.index, Decision: decision}
	if o.selection != nil {
		snapshot.Facts = o.loader.DetachCatalog()
	}
	counts := snapshot.ReportCounts(o.cfg.Selection)
	ksCount, hrCount := counts[manifest.KindKustomization], counts[manifest.KindHelmRelease]
	for _, id := range slices.SortedFunc(maps.Keys(o.orphans), manifest.NamedResource.Compare) {
		o.store.AddWarning(
			manifest.Warning{
				Resource: id,
				Category: manifest.WarnOrphanedResource,
				Message:  "resource orphaned",
				Detail:   []string{o.fileOf(id), o.orphans[id]},
			},
		)
	}
	o.warnMissingCRDs()
	o.logSummary(failed, ksCount, hrCount)
	return o.reconcileFailures(o.aggregateFailures(failed))
}

func (o *Orchestrator) reconcileFailures(resourceErr error) error {
	if n := o.tasks.Failures(); n > 0 {
		return errors.Join(
			fmt.Errorf("%d task(s) panicked without per-resource attribution; check logs", n),
			resourceErr,
		)
	}
	return resourceErr
}

func (o *Orchestrator) warnMissingCRDs() {
	if !o.cfg.missing.AllowsKind(manifest.KindCustomResourceDefinition) {
		return
	}
	missing := make(map[manifest.NamedResource]map[manifest.NamedResource]struct{})
	for _, reads := range o.store.AssessmentsWithToleratedCRDs() {
		id := reads.ID()
		if !o.hasAcceptedCRDOutput(id) {
			continue
		}
		for crd := range reads.ToleratedCRDs() {
			if missing[crd] == nil {
				missing[crd] = make(map[manifest.NamedResource]struct{})
			}
			missing[crd][id] = struct{}{}
		}
	}
	o.emitMissingCRDWarnings(missing)
}

func (o *Orchestrator) hasAcceptedCRDOutput(id manifest.NamedResource) bool {
	info, ok := o.store.GetStatus(id)
	if !ok || info.Status != store.StatusReady {
		return false
	}
	_, _, inventory := o.store.GetEmission(id)
	valid := inventory.OutputReads.Valid()
	inventory.Finish()
	if !valid || !o.store.HasInventory(id) {
		return false
	}
	return true
}

func (o *Orchestrator) emitMissingCRDWarnings(missing map[manifest.NamedResource]map[manifest.NamedResource]struct{}) {
	for _, crd := range slices.SortedFunc(maps.Keys(missing), manifest.NamedResource.Compare) {
		dependents := slices.SortedFunc(maps.Keys(missing[crd]), manifest.NamedResource.Compare)
		names := make([]string, len(dependents))
		for i, id := range dependents {
			names[i] = o.diagnostic(id).String()
		}
		o.store.AddWarning(manifest.Warning{
			Resource: crd,
			Related:  dependents,
			Category: manifest.WarnMissingCRD,
			Message: fmt.Sprintf(
				"CRD %s absent from offline inputs; accepted for %s",
				crd.String(),
				strings.Join(names, ", "),
			),
		})
	}
}

func (o *Orchestrator) logSummary(failed map[manifest.NamedResource]store.StatusInfo, ksCount, hrCount int) {
	slog.Debug("orchestrator: reconcile complete",
		"kustomizations", ksCount,
		"helm_releases", hrCount,
		"failed", len(failed),
		"work", &o.work)
	if !o.selection.Snapshot().Output(manifest.NamedResource{}) && ksCount == 0 && hrCount == 0 {
		if o.loader.RootEvidence(o.entryBinding.Producer, nil).Scope.NativeEntry {
			return
		}
		for id := range o.index.Records {
			if id.KindInfo().Render && !id.ReportHidden() && o.index.Records[id].Origin.Policy(id, nil).Root {
				return
			}
		}
	}
	if ksCount == 0 && hrCount == 0 {
		o.store.AddWarning(manifest.Warning{
			Category: manifest.WarnEmptyScan,
			Message:  "no Flux Kustomization or HelmRelease objects found under the input path",
		})
	}
}

func (o *Orchestrator) aggregateFailures(failed map[manifest.NamedResource]store.StatusInfo) error {
	if len(failed) == 0 {
		return nil
	}
	return &selection.FailuresError{Message: o.failureMessage(failed)}
}

func (o *Orchestrator) failureMessage(failed map[manifest.NamedResource]store.StatusInfo) string {
	msgs := make([]string, 0, len(failed))
	for id, info := range failed {
		if f := o.fileOf(id); f != "" {
			msgs = append(msgs, fmt.Sprintf("%s (%s): %s", o.diagnostic(id), f, info.String()))
		} else {
			msgs = append(msgs, fmt.Sprintf("%s: %s", o.diagnostic(id), info.String()))
		}
	}
	slices.Sort(msgs) // deterministic ordering across runs
	return fmt.Sprintf("reconcile completed with %d failure(s):\n  %s", len(msgs), strings.Join(msgs, "\n  "))
}

func (o *Orchestrator) fileOf(id manifest.NamedResource) string {
	r, _ := o.index.Lookup(id)
	return r.File
}

func (o *Orchestrator) diagnostic(id manifest.NamedResource) manifest.DiagnosticIdentity {
	obj := o.store.GetObject(id)
	if obj == nil {
		obj = o.catalogObject(id)
	}
	return manifest.DiagnosticFor(id, obj)
}

func (o *Orchestrator) catalogObject(id manifest.NamedResource) manifest.BaseManifest {
	if o.loader != nil {
		return o.loader.CatalogObject(id)
	}
	record, _ := o.index.Lookup(id)
	return record.Declaration
}

func (r *Invocation) workOnlyBase(i int) bool {
	return r.Config.HeadOnly && r.results[i].ID.Side == manifest.TreeBase
}

func (r *Invocation) collectTree(ctx context.Context, i int, runErr error) {
	rendered := &r.results[i]
	if r.sourceEvidence != nil {
		r.sourceEvidence[i] = rendered.admission.SourceRootEvidence()
	}
	if r.workOnlyBase(i) {
		rendered.stop()
		rendered.Result = &Result{Work: rendered.freezeWork()}
		rendered.Orchestrator = nil
		if runErr != nil {
			rendered.Err = &treeError{id: rendered.ID, err: runErr, attributed: len(r.results) > 1}
		}
		return
	}
	defer rendered.stop()
	result, failure := rendered.collectResult(ctx, runErr)
	rendered.Result = result
	if failure != nil {
		rendered.Err = &treeError{id: rendered.ID, err: failure, attributed: len(r.results) > 1}
	}
}

type treeError struct {
	id         manifest.TreeID
	err        error
	attributed bool
}

func (e *treeError) Error() string {
	if !e.attributed {
		return e.err.Error()
	}
	side := "orig"
	if e.id.Side == manifest.TreeHead {
		side = "current"
	}
	return fmt.Sprintf("cluster %s %s snapshot: %s", e.id.Cluster, side, e.err)
}

func (e *treeError) Unwrap() error { return e.err }
