package loader

import (
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/pkg/manifest"
)

func declaresGenerators(doc *types.Kustomization) bool {
	return doc != nil && (len(doc.ConfigMapGenerator) != 0 || len(doc.SecretGenerator) != 0)
}

func (l *Loader) pinnedProductionOwners() map[manifest.NamedResource]bool {
	var pinned map[manifest.NamedResource]bool
	for _, input := range l.scopes.inputs {
		if l.scopes.sources[input.source].pinned {
			if pinned == nil {
				pinned = map[manifest.NamedResource]bool{}
			}
			pinned[input.owner.Named()] = true
		}
	}
	return pinned
}

func (l *Loader) scanRemainingGenerators(b *selfProduceBuilder, remaining map[string]struct{}) {
	//nolint:gocritic // Map iteration supplies value snapshots without an additional lookup.
	for dir, doc := range l.documents.cache {
		b.scanExclusions = b.scanExclusions || doc.scanExcluded
		if !doc.selected && declaresGenerators(doc.body) {
			remaining[dir] = struct{}{}
		}
	}
}
