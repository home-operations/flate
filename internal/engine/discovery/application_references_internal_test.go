package discovery

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func testEntryCaptureChartDependencies(t *testing.T) {
	t.Helper()
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(t, root, "flux/release.yaml", `apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata: {name: consumer, namespace: flux-system}
spec:
  chart:
    spec:
      chart: parent
      sourceRef: {kind: GitRepository, name: input, namespace: charts}
`)
	testutil.WriteFile(t, root, "flux/repository.yaml", `apiVersion: source.toolkit.fluxcd.io/v1
kind: HelmRepository
metadata: {name: child, namespace: charts}
spec: {url: https://example.invalid/charts}
`)
	testutil.WriteFile(t, root, "parent/Chart.yaml", `apiVersion: v2
name: parent
version: 1.0.0
dependencies:
- name: child
  version: 1.0.0
  repository: https://example.invalid/charts
`)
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
