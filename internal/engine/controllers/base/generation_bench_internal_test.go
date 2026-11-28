package base

import (
	"testing"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

func BenchmarkGenerationDocuments_OriginalPositions(b *testing.B) {
	first := map[string]any{"name": "first"}
	second := map[string]any{"name": "second"}
	retained := map[string]any{"name": "retained"}
	initial := store.Emission{
		Manifests: []manifest.DocOccurrence{
			{Document: first},
			{Document: second, Ordinal: 1},
			{Document: retained, Ordinal: 2},
		},
		Originals: map[int]map[string]any{2: {"name": "original"}},
	}
	children := []store.Child{
		{Doc: first, VisibleGeneration: true},
		{Doc: second, VisibleGeneration: true},
	}
	b.ReportAllocs()
	for b.Loop() {
		emission := initial
		generationDocuments(&emission, children)
	}
}
