package discovery

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	chartv2 "helm.sh/helm/v4/pkg/chart/v2"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func testEntryCaptureChartDependencies(t *testing.T) {
	t.Helper()
	t.Parallel()
	root := t.TempDir()
	consumer := testutil.HelmRelease(
		"consumer",
		"flux-system",
		"parent",
		manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "input", Namespace: "charts"},
	)
	consumer.Spec.Interval.Duration = 0
	testutil.WriteManifests(t, root, "flux/release.yaml", consumer)
	testutil.WriteFile(
		t,
		root,
		"flux/repository.yaml",
		manifesttest.YAML(
			&sourcev1.HelmRepository{
				Name:      "child",
				Namespace: "charts",
				Spec:      sourcev1.HelmRepositorySpec{URL: "https://example.invalid/charts"},
			},
		),
	)
	testutil.WriteFile(
		t,
		root,
		"parent/Chart.yaml",
		manifesttest.YAML(
			chartv2.Metadata{
				APIVersion: chartv2.APIVersionV2,
				Name:       "parent",
				Version:    "1.0.0",
				Dependencies: []*chartv2.Dependency{
					{Name: "child", Version: "1.0.0", Repository: "https://example.invalid/charts"},
				},
			},
		),
	)
	st := store.New()
	input := &store.SourceArtifact{
		Provider: store.ProviderInput, Kind: manifest.KindGitRepository,
		LocalPath: root, LocalRoot: root, FS: os.DirFS(root),
	}
	source := &manifest.GitRepository{Name: "input", Namespace: "charts"}
	st.AddObject(source)
	st.SetArtifact(manifest.BootstrapSourceID, input)
	st.SetArtifact(source.Named(), input)
	l := loader.New(st)
	t.Cleanup(l.Close)
	l.SourceRoot = root
	_, err := l.Load(t.Context(), filepath.Join(root, "flux"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))

	id := testutil.HelmReleaseID("flux-system", "consumer")
	facts, known := l.Occurrence(id)
	assert.Equal(t, known, true)
	declaration := facts.Object
	assert.FatalIf(t, declaration == nil, "release was not indexed")
	record := l.Index.Records[id]
	record.Declaration, record.Builder = declaration, "kustomization.yaml"
	l.Index.Records[id] = record
	st.AddObject(declaration)
	var reads store.ReadSet
	reads.Init(st, id, nil)
	defer reads.Close()
	assert.Equal(t, reads.GetDeclaration(id), declaration)
	capture := entryCapture{reads: &reads, qualification: &entryQualification{loader: l}}
	capture.collectRelations(id)
	dependency := (&manifest.HelmRepository{Name: "child", Namespace: "charts"}).Named()
	assert.FatalIf(
		t, !slices.Contains(capture.queue, dependency),
		"receipt inputs %v omit %s", capture.queue, dependency,
	)
}
