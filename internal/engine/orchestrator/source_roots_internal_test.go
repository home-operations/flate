package orchestrator

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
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
			root := testutil.TempDir(t)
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
	for side, root := range []string{testutil.TempDir(t), testutil.TempDir(t)} {
		value := strconv.Itoa(side)
		writeSourceRootCluster(t, root, value)
		writeSourceRootComparisonInputs(t, root, value)
		testutil.WriteManifests(
			t,
			root,
			"scan/stable.yaml",
			manifesttest.KustomizationFrom(
				"flux-system",
				"stable",
				"./stable",
				kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "flux-system"},
			),
		)
		testutil.WriteFile(t, root, "nested/stable/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(t, root, "nested/stable/cm.yaml", manifesttest.ConfigMap("", "stable", nil))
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
	before, after := testutil.TempDir(t), testutil.TempDir(t)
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
		root := testutil.TempDir(t)
		writeSourceRootCluster(t, root, cluster)
		testutil.WriteManifests(t, root, "nested/orphan.yaml", manifesttest.ConfigMap("default", "orphan", nil))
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
	testutil.WriteFile(
		t,
		root,
		"scan/charts.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository("flux-system", "charts", "https://fixture.invalid/charts"),
		),
	)
	testutil.WriteFile(
		t,
		root,
		"nested/payload/kustomization.yaml",
		manifesttest.Resources("cm.yaml", "hr.yaml", "rs.yaml"),
	)
	release := testutil.HelmRelease(
		"chart",
		"flux-system",
		"charts/demo",
		manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "charts"},
	)
	release.Spec.Interval.Duration = time.Hour
	release.Spec.Chart.Spec.ValuesFiles = []string{"./config/values.yaml"}
	testutil.WriteManifests(t, root, "nested/payload/hr.yaml", release)
	testutil.WriteManifests(
		t,
		root,
		"nested/payload/rs.yaml",
		&fluxopv1.ResourceSet{
			Name:      "set",
			Namespace: "flux-system",
			Spec: fluxopv1.ResourceSetSpec{
				Resources: []*apix.JSON{
					manifesttest.JSON(manifesttest.ConfigMap("", "from-set", map[string]string{"value": value})),
				},
			},
		},
	)
	testutil.WriteFile(t, root, "chart-root/charts/demo/Chart.yaml", manifesttest.ChartMetadata("demo", "1.0.0"))
	testutil.WriteFile(
		t,
		root,
		"chart-root/charts/demo/templates/cm.yaml",
		manifesttest.YAML(manifesttest.ConfigMap("", "from-chart", map[string]string{"value": "{{ .Values.value }}"})),
	)
	testutil.WriteFile(t, root, "chart-root/config/values.yaml", manifesttest.YAML(map[string]string{"value": value}))
}

func TestRenderTrees_SourceRootsGitTag(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	writeSourceRootCluster(t, root, "tag")
	testutil.WriteFile(
		t,
		root,
		"scan/source.yaml",
		manifesttest.YAML(
			&sourcev1.GitRepository{
				Name:      "flux-system",
				Namespace: "flux-system",
				Spec: sourcev1.GitRepositorySpec{
					URL:            "https://fixture.invalid/source",
					Reference:      &sourcev1.GitRepositoryRef{Tag: "shipped"},
					SparseCheckout: []string{"payload"},
				},
			},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"scan/consumer.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"consumer",
			"./payload",
			manifesttest.GitSource("", "flux-system"),
		),
	)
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
	testutil.WriteManifests(t, root, "nested/payload/cm.yaml", manifesttest.ConfigMap("", "dirty", nil))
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
	testutil.WriteFile(
		t,
		root,
		"scan/source.yaml",
		manifesttest.YAML(
			&sourcev1.OCIRepository{
				Name:      "flux-system",
				Namespace: "flux-system",
				Spec: sourcev1.OCIRepositorySpec{
					URL:       "oci://!",
					Interval:  &metav1.Duration{Duration: time.Hour},
					Reference: &sourcev1.OCIRepositoryRef{Tag: "latest"},
				},
			},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"scan/consumer.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"consumer",
			"./payload",
			kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "flux-system"},
		),
	)
	testutil.WriteFile(t, root, "nested/payload/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"nested/payload/cm.yaml",
		manifesttest.ConfigMap("", "from-source", map[string]string{"value": value}),
	)
}
