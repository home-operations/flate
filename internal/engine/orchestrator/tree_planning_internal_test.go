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

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/discovery"
	"github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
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

func TestPrepareTrees_SharedComparison(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, base, head string }{
		{"nested base", "base", "."},
		{"nested head", ".", "head"},
		{"siblings", "base", "head"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := testutil.TempDir(t)
			base, head := filepath.Join(root, tc.base), filepath.Join(root, tc.head)
			testutil.WriteFile(t, base, "value.txt", "old")
			testutil.WriteFile(t, head, "value.txt", "new")

			r := Invocation{Config: &Config{Concurrency: 2}, budget: task.NewBounded(2)}
			inputs := source.NewHTTPInputs(nil, nil, r.budget)
			defer inputs.Close()
			trees, err := r.prepareTrees(t.Context(), []Tree{
				{ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}, RepoRoot: head},
				{ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeBase}, RepoRoot: base},
			}, &inputs)
			assert.NoError(t, err)
			assert.FatalIf(t, len(trees) != 2, "got %d trees, want 2", len(trees))
			assert.Equal(t, trees[0].ExternalChanges, trees[1].ExternalChanges)
			assert.Diff(t, trees[0].ExternalChanges.Paths(), []string{"value.txt"})
			for _, tree := range trees {
				files, err := fs.Glob(tree.BaseInput.FS, "*")
				assert.NoError(t, err)
				assert.Diff(t, files, []string{"value.txt"})
			}
		})
	}
}

func TestPairTreeSides_AddedAndRemovedClusters(t *testing.T) {
	t.Parallel()
	input, changes := &store.SourceArtifact{}, &change.Set{}
	trees := []Tree{
		{ID: manifest.TreeID{Cluster: "added", Side: manifest.TreeHead}},
		{ID: manifest.TreeID{Cluster: "both", Side: manifest.TreeBase}},
		{ID: manifest.TreeID{Cluster: "both", Side: manifest.TreeHead}},
		{ID: manifest.TreeID{Cluster: "removed", Side: manifest.TreeBase}},
	}
	for i := range trees {
		trees[i].Input, trees[i].BaseInput, trees[i].ExternalChanges = input, input, changes
	}
	paired := pairTreeSides(trees)
	assert.FatalIf(t, len(paired) != 6, "got %d trees, want 6", len(paired))
	for i, cluster := range []manifest.ClusterID{"added", "both", "removed"} {
		for side := manifest.TreeBase; side <= manifest.TreeHead; side++ {
			tree := paired[2*i+int(side)]
			assert.Equal(t, tree.ID, manifest.TreeID{Cluster: cluster, Side: side})
			absent := cluster == "added" && side == manifest.TreeBase ||
				cluster == "removed" && side == manifest.TreeHead
			assert.Equal(t, tree.Input == nil, absent)
			assert.Equal(t, tree.BaseInput == input, cluster == "both")
			assert.Equal(t, tree.ExternalChanges == changes, cluster == "both")
		}
	}
}
