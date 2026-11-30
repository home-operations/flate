package loader

import (
	"cmp"
	"context"
	"iter"
	"slices"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/pkg/manifest"
)

// References MUST consume immutable declaration evidence synchronously.
func (l *Loader) References(id manifest.NamedResource) iter.Seq[manifest.Reference] {
	return func(yield func(manifest.Reference) bool) {
		l.WalkReferences(id, selection.ReferenceEvidence{
			Declaration:  l.Store.GetDeclaration(id),
			ReadAuthored: true,
		}, yield)
	}
}

// WalkReferences relies on the caller's declaration read, including captured absence.
//
//nolint:gocritic // The caller's evidence is immutable while the walk enriches its copy.
func (l *Loader) WalkReferences(
	id manifest.NamedResource,
	evidence selection.ReferenceEvidence,
	yield func(manifest.Reference) bool,
) {
	record, _ := l.Index.Lookup(id)
	if record.Origin == manifest.SuppliedDeclaration && evidence.Declaration == nil && evidence.Incoming == nil {
		return
	}
	evidence.Indexed, evidence.Candidate = record.Declaration, l.candidates[id].Obj
	evidence.Project = l
	evidence.Projected = record.Builder != ""
	var view selection.OccurrenceFacts
	if occurrence, ok := l.catalogOccurrence(id); ok && occurrence.facts != nil {
		view = l.referenceOccurrence(&occurrence, true)
		evidence.Eager = !view.AllowAuthored
	}
	evidence.Walk(&view, manifest.ReferenceRelations, func() (manifest.BaseManifest, []manifest.NamedResource) {
		return l.IndexedObject(id, record).Obj, record.Refs
	}, yield)
}

func (rf *readerFinalizer) collectPendingPackageReads(
	ctx context.Context, occurrence *authoredOccurrence, record *manifest.DiscoveryRecord,
) error {
	id := occurrence.Identity
	var visited []manifest.NamedResource
	for owner := range selection.PendingPackageProductions(id, record) {
		if slices.Contains(visited, owner) {
			continue
		}
		visited = append(visited, owner)
		clear(rf.visited)
		clear(rf.templateWalks)
		if err := rf.projectOccurrence(ctx, occurrence, owner); err != nil {
			return err
		}
		namespace := id.Namespace
		if object := rf.object(owner); object != nil {
			namespace = cmp.Or(object.EmissionPolicy().Namespace, namespace)
		}
		for authored := range rf.loader.References(id) {
			ref, eligible := selection.ResolveReferenceNamespace(authored, namespace, selection.RequireDefaultNamespace)
			if !eligible {
				continue
			}
			if err := rf.observe(ctx, &ref, owner, false); err != nil {
				return err
			}
		}
	}
	return nil
}
