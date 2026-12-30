package orchestrator

import (
	"errors"
	"strings"
	"testing"

	fluxmeta "github.com/fluxcd/pkg/apis/meta"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func testSuppliedSourceCycle(t *testing.T) {
	t.Helper()
	t.Parallel()
	root := t.TempDir()
	testutil.WriteManifests(
		t,
		root,
		"consumer.yaml",
		manifesttest.KustomizationFrom(
			"apps",
			"consumer",
			"./app",
			kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.ExternalArtifactKind, Name: "a"},
		),
	)
	var stream strings.Builder
	for _, pair := range [][2]string{{"a", "b"}, {"b", "a"}} {
		stream.WriteString(
			"---\n" + manifesttest.Manifests(
				&sourcev1.ExternalArtifact{
					Name:      pair[0],
					Namespace: "apps",
					Spec: sourcev1.ExternalArtifactSpec{
						SourceRef: &fluxmeta.NamespacedObjectKindReference{
							Kind: sourcev1.ExternalArtifactKind,
							Name: pair[1],
						},
					},
				},
			),
		)
	}
	inputs, err := loader.LoadDocuments(t.Context(), strings.NewReader(stream.String()), "supply.yaml")
	if err != nil {
		t.Fatal(err)
	}
	o, err := newTestOrchestrator(t, Tree{Path: root, RepoRoot: root}, Config{Concurrency: 2, Supply: inputs})
	if err != nil {
		t.Fatal(err)
	}
	defer o.stop()
	if bootstrapErr := o.bootstrap(t.Context()); bootstrapErr != nil {
		t.Fatal(bootstrapErr)
	}
	seen := map[manifest.NamedResource]bool{}
	err = o.visitNodes(inputs[0].Obj, true, func(id manifest.NamedResource, _ bool) {
		if seen[id] {
			t.Fatalf("source visited twice: %s", id)
		}
		seen[id] = true
	})
	if !errors.Is(err, manifest.ErrInput) || !errors.Is(err, manifest.ErrFlux) {
		t.Fatalf("source cycle error: %v", err)
	}
	if err := o.run(
		t.Context(),
	); !errors.Is(err, manifest.ErrInput) ||
		!strings.Contains(err.Error(), "source reference cycle") {
		t.Fatalf("run source cycle: %v", err)
	}
}
