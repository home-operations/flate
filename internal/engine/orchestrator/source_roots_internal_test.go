package orchestrator

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_SourceRoots(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, directory, want string
	}{
		{name: "same_name_as_automatic_bootstrap", directory: "nested"},
		{name: "missing", directory: "missing", want: "file does not exist"},
		{name: "file", directory: "nested/payload/cm.yaml", want: "not a directory"},
		{name: "escaping_link", directory: "escape/payload", want: "permission denied"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			writeSourceRootCluster(t, root, "local")
			assert.NoError(t, os.Symlink(t.TempDir(), filepath.Join(root, "escape")))
			runs, err := renderTreesForTest(
				t.Context(),
				t,
				[]Tree{
					{
						ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
						Path:     filepath.Join(root, "scan"),
						RepoRoot: root,
					},
				},
				Config{Concurrency: 2, CacheDir: t.TempDir(), SourceRoots: []string{"flux-system=" + tc.directory}},
			)
			if tc.want == "" {
				assert.NoError(t, err)
				assert.Diff(t, configMapNames(runs[0].Result), map[string]bool{"from-source": true})
				return
			}
			assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "expected input error, got %v", err)
			assert.Equal(
				t,
				strings.Contains(err.Error(), "OCIRepository.source.toolkit.fluxcd.io/flux-system/flux-system"),
				true,
			)
			assert.Equal(t, strings.Contains(err.Error(), tc.want), true)
			assert.Equal(t, strings.Contains(err.Error(), "--source-root"), false)
		})
	}
}

func TestRenderTrees_SourceRootsAbsoluteComparison(t *testing.T) {
	t.Parallel()
	trees := make([]Tree, 2)
	for side, root := range []string{t.TempDir(), t.TempDir()} {
		value := strconv.Itoa(side)
		writeSourceRootCluster(t, root, value)
		writeSourceRootComparisonInputs(t, root, value)
		testutil.WriteFile(t, root, "scan/stable.yaml", testutil.KustomizationYAML(
			"stable", "flux-system",
			"  path: ./stable\n  sourceRef: {kind: OCIRepository, name: flux-system}\n",
		))
		testutil.WriteFile(t, root, "nested/stable/kustomization.yaml", "resources: [cm.yaml]\n")
		testutil.WriteFile(
			t,
			root,
			"nested/stable/cm.yaml",
			"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: stable}\n",
		)
		trees[side] = Tree{
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
			Path:     filepath.Join(root, "scan"),
			RepoRoot: root,
		}
	}
	runs, err := renderTreesForTest(t.Context(), t, trees, Config{
		Concurrency: 2, CacheDir: t.TempDir(),
		SourceRoots: []string{
			"flux-system=" + filepath.Join(trees[1].RepoRoot, "nested"),
			"charts=" + filepath.Join(trees[1].RepoRoot, "chart-root"),
		},
		Selection: selection.Request{Changed: true},
	})
	assert.NoError(t, err)
	for side, run := range runs {
		values := make(map[string]string)
		for _, docs := range outputByParent(run.Result.Manifests) {
			for _, doc := range docs {
				if doc["kind"] == manifest.KindConfigMap {
					data, _ := doc["data"].(map[string]any)
					value, _ := data["value"].(string)
					values[manifest.DocMetadata(doc).Name] = value
				}
			}
		}
		value := strconv.Itoa(side)
		assert.Diff(t, values, map[string]string{"from-source": value, "from-set": value, "from-chart": value})
	}
}

func TestRenderTrees_SourceRootsShallowBase(t *testing.T) {
	t.Parallel()
	before, after := t.TempDir(), t.TempDir()
	testutil.WriteFile(t, before, "scan/placeholder.txt", "")
	repo := testutil.GitInit(t, before)
	commit := testutil.GitCommitAll(t, repo, "base", &git.CommitOptions{
		Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"},
	})
	assert.NoError(t, repo.Storer.SetShallow([]plumbing.Hash{commit}))
	writeSourceRootCluster(t, after, "head")
	runs, err := renderTreesForTest(t.Context(), t, []Tree{
		{
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
			RepoRoot: before,
			Path:     filepath.Join(before, "scan"),
		},
		{
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
			RepoRoot: after,
			Path:     filepath.Join(after, "scan"),
		},
	}, Config{
		Concurrency: 2, CacheDir: t.TempDir(), Selection: selection.Request{Changed: true},
		SourceRoots: []string{"flux-system=" + filepath.Join(after, "nested")},
	})
	assert.NoError(t, err)
	assert.Equal(t, len(runs), 2)
	assert.Diff(t, configMapNames(runs[0].Result), map[string]bool{})
	assert.Diff(t, configMapNames(runs[1].Result), map[string]bool{"from-source": true})
}

func TestRenderTrees_SourceRootsIndependentClusters(t *testing.T) {
	t.Parallel()
	trees := make([]Tree, 0, 2)
	for _, cluster := range []string{"east", "west"} {
		root := t.TempDir()
		writeSourceRootCluster(t, root, cluster)
		testutil.WriteFile(t, root, "nested/orphan.yaml",
			"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: orphan, namespace: default}\n")
		id := manifest.TreeID{Cluster: manifest.ClusterID(cluster), Side: manifest.TreeHead}
		trees = append(trees, Tree{ID: id, RepoRoot: root, Path: root})
	}
	runs, err := renderTreesForTest(t.Context(), t, trees, Config{
		Concurrency: 2, CacheDir: t.TempDir(), SourceRoots: []string{"flux-system/flux-system=nested"},
	})
	assert.NoError(t, err)
	assert.Equal(t, len(runs), len(trees))
	sourceID := manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindOCIRepository, Namespace: "flux-system", Name: "flux-system",
	}
	orphan := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "orphan", Namespace: "default"}
	for i, run := range runs {
		input, ok := run.store.GetArtifact(sourceID, store.ArtifactContent).(*store.SourceArtifact)
		assert.FatalIf(t, !ok || !input.Available(), "source missing for %s", run.ID.Cluster)
		assert.Equal(t, input.OriginPath(input.LocalPath), filepath.Join(trees[i].RepoRoot, "nested"))
		consumer := testutil.KustomizationID("flux-system", "consumer")
		docs := outputByParent(run.Result.Manifests)[consumer]
		assert.Equal(t, len(docs), 1)
		assert.Equal(t, docs[0]["data"].(map[string]any)["value"], any(string(run.ID.Cluster)))
		assert.Equal(t, run.store.Policy(orphan).Root, true)
		assert.Equal(t, run.store.EmissionOwner(orphan), manifest.NamedResource{})
	}
}

func writeSourceRootComparisonInputs(t *testing.T, root, value string) {
	t.Helper()
	testutil.WriteFile(t, root, "scan/charts.yaml", `apiVersion: source.toolkit.fluxcd.io/v1
kind: GitRepository
metadata: {name: charts, namespace: flux-system}
spec: {url: 'https://fixture.invalid/charts'}
`)
	testutil.WriteFile(t, root, "nested/payload/kustomization.yaml", "resources: [cm.yaml, hr.yaml, rs.yaml]\n")
	testutil.WriteFile(t, root, "nested/payload/hr.yaml", `apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata: {name: chart, namespace: flux-system}
spec:
  interval: 1h
  chart:
    spec:
      chart: charts/demo
      sourceRef: {kind: GitRepository, name: charts}
      valuesFiles: [./config/values.yaml]
`)
	testutil.WriteFile(t, root, "nested/payload/rs.yaml", fmt.Sprintf(`apiVersion: fluxcd.controlplane.io/v1
kind: ResourceSet
metadata: {name: set, namespace: flux-system}
spec:
  resources:
    - apiVersion: v1
      kind: ConfigMap
      metadata: {name: from-set}
      data: {value: '%s'}
`, value))
	testutil.WriteFile(t, root, "chart-root/charts/demo/Chart.yaml", "apiVersion: v2\nname: demo\nversion: 1.0.0\n")
	testutil.WriteFile(t, root, "chart-root/charts/demo/templates/cm.yaml", `apiVersion: v1
kind: ConfigMap
metadata: {name: from-chart}
data: {value: {{ .Values.value | quote }}}
`)
	testutil.WriteFile(t, root, "chart-root/config/values.yaml", "value: '"+value+"'\n")
}

func TestRenderTrees_SourceRootsGitTag(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	writeSourceRootCluster(t, root, "tag")
	testutil.WriteFile(t, root, "scan/source.yaml", `apiVersion: source.toolkit.fluxcd.io/v1
kind: GitRepository
metadata: {name: flux-system, namespace: flux-system}
spec:
  url: https://fixture.invalid/source
  ref: {tag: shipped}
  sparseCheckout: [payload]
`)
	testutil.WriteFile(t, root, "scan/consumer.yaml", testutil.KustomizationYAML(
		"consumer", "flux-system",
		"  path: ./payload\n  sourceRef: {kind: GitRepository, name: flux-system}\n",
	))
	testutil.WriteFile(t, root, ".sourceignore", "/nested/payload/cm.yaml\n")
	testutil.WriteFile(t, root, "nested/.sourceignore", "/payload/ignored.yaml\n")
	testutil.WriteFile(t, root, "nested/payload/ignored.yaml", "unused")
	testutil.WriteFile(t, root, "nested/outside-payload.yaml", "outside the sparse checkout")
	repo := testutil.GitInit(t, root)
	hash := testutil.GitCommitAll(t, repo, "tagged", &git.CommitOptions{
		Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"},
	})
	_, err := repo.CreateTag("shipped", hash, nil)
	assert.NoError(t, err)
	testutil.WriteFile(t, root, "nested/payload/cm.yaml", "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: dirty}\n")
	runs, err := renderTreesForTest(
		t.Context(),
		t,
		[]Tree{
			{
				ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
				RepoRoot: root,
				Path:     filepath.Join(root, "scan"),
			},
		},
		Config{Concurrency: 2, CacheDir: t.TempDir(), SourceRoots: []string{"flux-system=nested"}},
	)
	assert.NoError(t, err)
	assert.Diff(t, configMapNames(runs[0].Result), map[string]bool{"from-source": true})
	artifact, ok := runs[0].store.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
	assert.FatalIf(t, !ok, "missing tagged artifact")
	assert.Equal(t, artifact.Provider, store.ProviderCommit)
	assert.Equal(t, artifact.Revision, hash.String())
	assert.Equal(t, artifact.OriginPath(artifact.LocalPath), filepath.Join(root, "nested"))
	_, err = fs.Stat(artifact.FS, "payload/ignored.yaml")
	assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
	_, err = fs.ReadFile(artifact.FS, "outside-payload.yaml")
	assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
}

func writeSourceRootCluster(t *testing.T, root, value string) {
	t.Helper()
	testutil.WriteFile(t, root, "scan/source.yaml", `apiVersion: source.toolkit.fluxcd.io/v1
kind: OCIRepository
metadata: {name: flux-system, namespace: flux-system}
spec: {url: 'oci://!', interval: 1h, ref: {tag: latest}}
`)
	testutil.WriteFile(t, root, "scan/consumer.yaml", testutil.KustomizationYAML(
		"consumer", "flux-system",
		"  path: ./payload\n  sourceRef: {kind: OCIRepository, name: flux-system}\n",
	))
	testutil.WriteFile(t, root, "nested/payload/kustomization.yaml", "resources: [cm.yaml]\n")
	testutil.WriteFile(t, root, "nested/payload/cm.yaml", fmt.Sprintf(
		"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: from-source}\ndata: {value: '%s'}\n", value,
	))
}
