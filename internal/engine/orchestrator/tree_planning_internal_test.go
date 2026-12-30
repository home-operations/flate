package orchestrator

import (
	"context"
	"errors"
	"io/fs"
	"path/filepath"
	"testing"
	"testing/fstest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/discovery"
	"github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type planningCancellationFS struct {
	fs.FS

	armed  bool
	cancel context.CancelFunc
}

func (f *planningCancellationFS) Open(name string) (fs.File, error) {
	if name == "flux/owner.yaml" {
		f.armed = true
	}
	if name == ".sourceignore" && f.armed && f.cancel != nil {
		f.cancel()
		f.cancel = nil
	}
	return f.FS.Open(name)
}

func TestPlanTree_CancellationDuringRound(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	files := &planningCancellationFS{cancel: cancel, FS: fstest.MapFS{
		".sourceignore": {Data: []byte("# source policy\n")},
		"flux/owner.yaml": manifesttest.ManifestFile(
			manifesttest.KustomizationFrom("apps", "owner", "./work", kustomizev1.CrossNamespaceSourceReference{
				Kind: sourcev1.OCIRepositoryKind,
				Name: "missing",
			}),
		),
	}}
	r := Invocation{Config: &Config{Concurrency: 2}, budget: task.NewBounded(2)}
	inputs := source.NewHTTPInputs(nil, nil, r.budget)
	defer inputs.Close()
	entries, err := r.planTree(ctx, &Tree{
		Path: filepath.Join(root, "flux"), RepoRoot: root,
		Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
	}, &inputs, nil)
	assert.Equal(t, files.cancel == nil, true)
	assert.Equal(t, entries == nil, true)
	assert.Equal(t, errors.Is(err, context.Canceled), true)
	assert.Equal(t, err, ctx.Err())
}

func TestPrepareTreeSourceRoots_ComparisonCoordinates(t *testing.T) {
	t.Parallel()
	base, head := t.TempDir(), t.TempDir()
	statement := "sync=" + filepath.Join(head, "apps")
	trees := []Tree{
		{ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeBase}, Input: &store.SourceArtifact{LocalPath: base}},
		{ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}, Input: &store.SourceArtifact{LocalPath: head}},
	}
	prepared, err := prepareTreeSourceRoots(trees, []string{statement})
	assert.NoError(t, err)
	assert.FatalIf(t, prepared[trees[0].ID] == nil, "base lost the prepared coordinates")
	assert.Equal(t, prepared[trees[0].ID], prepared[trees[1].ID])
	entries := [][]discovery.Entry{
		{{ID: "scan", Input: trees[0].Input, Path: filepath.Join(base, "scan")}},
		{{ID: "scan", Input: trees[1].Input, Path: filepath.Join(head, "scan")}},
	}
	r := Invocation{}
	expanded := r.expandTreeEntries(trees, entries, prepared)
	assert.Equal(t, r.sourceRoots[expanded[0].ID], prepared[trees[1].ID])
}
