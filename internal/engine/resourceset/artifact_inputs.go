package resourceset

import (
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// ArtifactInputs must capture membership and revision in the consuming ResourceSet’s read set.
func ArtifactInputs(provider *manifest.ResourceSetInputProvider, reads *store.ReadSet) ([]map[string]any, error) {
	matches, err := matchingArtifacts(provider, reads)
	if err != nil {
		return nil, err
	}
	return provider.ArtifactInputs(matches, func(id manifest.NamedResource) string {
		source, _ := reads.GetArtifact(id, store.ArtifactRevision).(*store.SourceArtifact)
		if source != nil && source.Revision != "" {
			return source.Revision
		}
		_, doc := reads.DeclarationDocument(id)
		revision, _, _ := unstructured.NestedString(doc, "status", "artifact", "revision")
		return revision
	})
}

func matchingArtifacts(
	provider *manifest.ResourceSetInputProvider,
	reads *store.ReadSet,
) (map[manifest.NamedResource]*manifest.ExternalArtifact, error) {
	var selectors providerSelectorCache
	var namespaces map[string]bool
	matches := make(map[manifest.NamedResource]*manifest.ExternalArtifact)
	for ref := range manifest.References(provider, manifest.ReferenceRelations) {
		query := providerQuery{id: ref.NamedResource, selector: ref.Selector}
		if ref.Use == "namespaceSelector" {
			selected, err := selectedObjects[*manifest.RawObject](reads, query, selectors.compile(query))
			if err != nil {
				return nil, fmt.Errorf("selectors[%d].namespaceSelector: %w", ref.Position, err)
			}
			namespaces = make(map[string]bool, len(selected))
			for _, ns := range selected {
				namespaces[ns.Name] = true
			}
			continue
		}
		selected, err := selectedObjects[*manifest.ExternalArtifact](reads, query, selectors.compile(query))
		if err != nil {
			return nil, fmt.Errorf("selectors[%d]: %w", ref.Position, err)
		}
		for _, artifact := range selected {
			if namespaces == nil || namespaces[artifact.Namespace] {
				matches[artifact.Named()] = artifact
			}
		}
		namespaces = nil
	}
	return matches, nil
}
