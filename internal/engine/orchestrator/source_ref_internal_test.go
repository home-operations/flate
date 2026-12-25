package orchestrator

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRun_DefaultGitCache(t *testing.T) {
	t.Parallel()
	t.Run("supplied source references", testSuppliedSourceReferences)
	t.Run("supplied source cycle", testSuppliedSourceCycle)
	t.Run("supplied applier readiness", testSuppliedApplierReadiness)
	for _, mode := range []string{"memory", "disk", "injected"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			testRunDefaultGitCacheCase(t, &mode)
		},
		)
	}
}

func TestBootstrap_LocalSourceUsesSelectedCache(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"configured-directory", "injected-disk", "injected-memory"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			testBootstrapLocalSourceUsesSelectedCacheCase(
				t,
				&kind,
			)
		},
		)
	}
}

func testRunDefaultGitCacheCase(t *testing.T, testCaseInput *string,
) {
	t.Helper()

	remote := t.TempDir()
	repo := testutil.GitInit(t, remote)
	testutil.WriteFile(t, remote, "app/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		t,
		remote,
		"app/cm.yaml",
		manifesttest.ConfigMap("", "remote", map[string]string{"value": "committed"}),
	)
	testutil.GitCommitAll(
		t,
		repo,
		"source",
		&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e", When: time.Unix(0, 0)}},
	)
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"source.yaml",
		manifesttest.YAML(
			&sourcev1.GitRepository{
				Name:      "remote",
				Namespace: "flux-system",
				Spec: sourcev1.GitRepositorySpec{
					URL:      "file://" + filepath.ToSlash(remote),
					Interval: metav1.Duration{Duration: 10 * time.Minute},
				},
			},
		),
	)
	for _, name := range []string{"first", "second"} {
		testutil.WriteManifests(
			t,
			root,
			name+".yaml",
			manifesttest.KustomizationFrom("flux-system", name, "./app", manifesttest.GitSource("", "remote")),
		)
	}
	cfg := treeConfig{Concurrency: 2, Path: root}
	if (*testCaseInput) == "disk" {
		cfg.CacheDir = t.TempDir()
	}
	if (*testCaseInput) == "injected" {
		cfg.Cache = cachetest.New(t, t.TempDir(), sourcecache.New)
	}
	o, err := newTestOrchestrator(t, cfg.Tree, cfg.Config)
	assert.FatalIf(t, err != nil, "%v", err)
	t.Cleanup(func() {
		o.stop()
	})
	{
		err := o.bootstrap(t.Context())
		assert.FatalIf(t, err != nil, "%v", err)
	}
	{
		err := o.run(t.Context())
		assert.FatalIf(t, err != nil, "%v", err)
	}
	for _, name := range []string{"first", "second"} {
		id := testutil.KustomizationID("flux-system", name)
		artifact, ok := o.store.GetArtifact(id, store.ArtifactContent).(*store.Emission)
		assert.FatalIf(t, !ok || len(artifact.Manifests) != 1, "remote render %s = %v", name, artifact)
	}
}

func testBootstrapLocalSourceUsesSelectedCacheCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	root := t.TempDir()
	repo := testutil.GitInit(t, root)
	testutil.WriteFile(
		t,
		root,
		"flux/source.yaml",
		manifesttest.YAML(
			&sourcev1.GitRepository{
				Name:      "cluster",
				Namespace: "flux-system",
				Spec: sourcev1.GitRepositorySpec{
					URL:       "git://fixture.invalid/cluster",
					Reference: &sourcev1.GitRepositoryRef{Tag: "v1.0.0"},
				},
			},
		),
	)
	for i, value := range []string{"A", "B"} {
		testutil.WriteFile(t, root, "value.txt", value)
		hash := testutil.GitCommitAll(
			t,
			repo,
			value,
			&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e", When: time.Unix(0, 0)}},
		)
		if i == 0 {
			{
				err := repo.Storer.SetReference(
					plumbing.NewHashReference(plumbing.NewTagReferenceName("v1.0.0"), hash),
				)
				assert.FatalIf(t, err != nil, "%v", err)
			}
		}
	}
	selectedRoot := t.TempDir()
	cfg := treeConfig{
		CacheDir: selectedRoot, Concurrency: 2, Path: filepath.Join(root, "flux"), RepoRoot: root,
		SelfURLs: []string{"git://fixture.invalid/cluster"},
	}
	if (*testCaseInput) != "configured-directory" {
		ownerRoot := ""
		if (*testCaseInput) == "injected-disk" {
			ownerRoot = t.TempDir()
		}
		cfg.Cache = cachetest.New(t, ownerRoot, sourcecache.New)
	}
	o, err := newTestOrchestrator(t, cfg.Tree, cfg.Config)
	assert.FatalIf(t, err != nil, "%v", err)
	t.Cleanup(func() {
		o.stop()
	})
	{
		err := o.bootstrap(t.Context())
		assert.FatalIf(t, err != nil, "%v", err)
	}
	assert.FatalIf(
		t,
		o.hrc.Helm == nil || o.ksc.Trees == nil || (cfg.Cache != nil && o.cache != cfg.Cache),
		"%v",
		"renderers did not receive the selected cache before discovery",
	)
	if cfg.Cache != nil {
		entries, err := os.ReadDir(selectedRoot)
		assert.FatalIf(
			t,
			err != nil || len(entries) != 0,
			"injected owner created independent cache backing: entries=%v err=%v",
			entries,
			err,
		)
	}
	id := manifest.NamedResource{
		Group:     sourcev1.GroupVersion.Group,
		Kind:      manifest.KindGitRepository,
		Namespace: "flux-system",
		Name:      "cluster",
	}
	{
		err := o.run(t.Context())
		assert.FatalIf(t, err != nil, "%v", err)
	}
	artifact := o.store.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
	assert.FatalIf(
		t,
		artifact.FS == nil || artifact.Key == "",
		"selected cache %s did not reach discovery: %+v",
		selectedRoot,
		artifact,
	)
	{
		content, err := fs.ReadFile(artifact.FS, "value.txt")
		assert.FatalIf(t, err != nil || string(content) != "A", "committed artifact = %q, %v", content, err)
	}
}
