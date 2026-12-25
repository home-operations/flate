package discovery

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/kustomize/api/types"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/baseline"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/gitrepo"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/source/safepath"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/networktest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRun_PinnedArtifactDiscovery(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		revealed, broad bool
	}{{}, {revealed: true}, {broad: true}, {revealed: true, broad: true}} {
		t.Run(fmt.Sprintf("followed_source_%t_broad_%t", tc.revealed, tc.broad), func(t *testing.T) {
			t.Parallel()
			testRunPinnedArtifactDiscoveryCase(t, &tc)
		},
		)
	}
}

func TestPlan_PinnedRootKeepsEntrySource(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	repo := testutil.GitInit(t, root)
	testutil.WriteFile(
		t,
		root,
		"kustomization.yaml",
		manifesttest.Resources("cm.yaml", "flux/entry.yaml", "flux/repo.yaml"),
	)
	testutil.WriteManifests(
		t,
		root,
		"flux/entry.yaml",
		manifesttest.KustomizationFrom("control", "root", "./", manifesttest.GitSource("", "cluster")),
	)
	source := manifesttest.YAML(
		&sourcev1.GitRepository{
			Name:      "cluster",
			Namespace: "control",
			Spec: sourcev1.GitRepositorySpec{
				URL:       "git://fixture.invalid/cluster",
				Reference: &sourcev1.GitRepositoryRef{Tag: "v1"},
			},
		},
	)
	testutil.WriteFile(t, root, "flux/repo.yaml", source)
	for i, tag := range []string{"v1", "v2"} {
		testutil.WriteManifests(t, root, "cm.yaml", manifesttest.ConfigMap("", "same", map[string]string{"value": tag}))
		hash := testutil.GitCommitAll(
			t,
			repo,
			tag,
			&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e", When: time.Unix(int64(i), 0)}},
		)
		assert.NoError(t, repo.Storer.SetReference(plumbing.NewHashReference(plumbing.NewTagReferenceName(tag), hash)))
	}
	testutil.WriteFile(t, root, "flux/repo.yaml", strings.Replace(source, "tag: v1", "tag: v2", 1))
	entries, err := Plan(t.Context(), Config{Path: root, SelfURLs: []string{"git://fixture.invalid/cluster"}})
	assert.NoError(t, err)
	assert.FatalIf(
		t,
		len(entries) != 1 || entries[0].Path != root,
		"root pin replaced the entry's source view: %+v",
		entries,
	)
}

func TestPlan_PinnedPathExcludesWorkingTreePackages(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	repo := testutil.GitInit(t, root)
	testutil.WriteManifests(
		t,
		root,
		"flux/entry.yaml",
		manifesttest.KustomizationFrom("control", "root", "./apps", manifesttest.GitSource("", "cluster")),
	)
	testutil.WriteFile(
		t,
		root,
		"flux/repo.yaml",
		manifesttest.YAML(
			&sourcev1.GitRepository{
				Name:      "cluster",
				Namespace: "control",
				Spec: sourcev1.GitRepositorySpec{
					URL:       "git://fixture.invalid/cluster",
					Reference: &sourcev1.GitRepositoryRef{Tag: "pinned"},
				},
			},
		),
	)
	testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"apps/cm.yaml",
		manifesttest.ConfigMap("", "same", map[string]string{"value": "pinned"}),
	)
	hash := testutil.GitCommitAll(
		t,
		repo,
		"pinned",
		&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e", When: time.Unix(0, 0)}},
	)
	assert.NoError(t, repo.Storer.SetReference(plumbing.NewHashReference(plumbing.NewTagReferenceName("pinned"), hash)))
	testutil.WriteManifests(
		t,
		root,
		"apps/cm.yaml",
		manifesttest.ConfigMap("", "same", map[string]string{"value": "dirty"}),
	)
	testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources("cm.yaml", "added.yaml"))
	testutil.WriteFile(
		t,
		root,
		"apps/added.yaml",
		manifesttest.Manifests(
			manifesttest.KustomizationFrom("control", "phantom", "./phantom", manifesttest.GitSource("", "working")),
			manifesttest.GitRepository("control", "working", "git://fixture.invalid/cluster"),
		),
	)
	testutil.WriteFile(t, root, "phantom/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, root, "phantom/cm.yaml", manifesttest.ConfigMap("", "phantom", nil))
	testutil.GitCommitAll(
		t,
		repo,
		"head",
		&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e", When: time.Unix(1, 0)}},
	)
	entries, err := Plan(t.Context(), Config{Path: root, SelfURLs: []string{"git://fixture.invalid/cluster"}})
	assert.NoError(t, err)
	assert.FatalIf(
		t,
		len(entries) != 1 || entries[0].Path != root,
		"suppressed working-tree package became a cluster: %+v",
		entries,
	)
}

func TestAliasBootstrapSources_AuthoredEntryNames(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"fleet", manifest.BootstrapSourceID.Name} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			root := discoveryRefFixture(t)
			for _, tc := range []struct {
				name, want string
				ref        *sourcev1.GitRepositoryRef
				provider   store.SourceProvider
				override   bool
			}{
				{"named branch", "dirty", &sourcev1.GitRepositoryRef{Name: "refs/heads/master"}, store.ProviderAlias, false},
				{"tag at HEAD", "B", &sourcev1.GitRepositoryRef{Tag: "v2.0.0"}, store.ProviderCommit, false},
				{"preview semver", "dirty", &sourcev1.GitRepositoryRef{SemVer: ">=0.0.0"}, store.ProviderAlias, true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()
					repository := &manifest.GitRepository{Name: name, Namespace: manifest.BootstrapSourceID.Namespace}
					repository.URL = "git://fixture.invalid/cluster"
					repository.Reference = tc.ref
					st := store.New()
					st.AddObject(repository)
					cfg := Config{Path: root, Store: st, SelfURLs: []string{repository.URL}}
					if tc.override {
						statements, err := ParseSourceRoots([]string{repository.Namespace + "/" + name + "=."})
						assert.NoError(t, err)
						cfg.PreparedSourceRoots, err = statements.Prepare(root)
						assert.NoError(t, err)
					}
					d := newDiscoverer(&cfg)
					t.Cleanup(d.Close)
					_, err := d.resolveTestSources(t.Context(), false)
					assert.NoError(t, err)
					artifact, ok := st.GetArtifact(repository.Named(), store.ArtifactContent).(*store.SourceArtifact)
					assert.FatalIf(t, !ok || artifact.FS == nil, "source has no readable material")
					assert.Equal(t, artifact.Provider, tc.provider)
					assert.Equal(t, artifact.LocalRoot, root)
					content, err := fs.ReadFile(artifact.FS, "value.txt")
					assert.NoError(t, err)
					assert.Equal(t, string(content), tc.want)
					assert.Equal(t, d.admission().input.Provider, store.ProviderInput)
				})
			}
		})
	}
}

func TestAliasBootstrapSources_DeclaredRefs(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, base                                        string
		commit                                            bool
		ref                                               *sourcev1.GitRepositoryRef
		head, fallback, fail, noStore, sparse, submodules bool
		lookupErr                                         bool
	}{
		{name: "no-ref", head: true},
		{name: "empty-ref", ref: &sourcev1.GitRepositoryRef{}, head: true},
		{name: "head", ref: &sourcev1.GitRepositoryRef{Tag: "v2.0.0"}},
		{name: "older-base-head-tag", base: "v1.0.0", ref: &sourcev1.GitRepositoryRef{Tag: "v2.0.0"}},
		{name: "older-base-head-commit", base: "v1.0.0", commit: true},
		{name: "matching-base-head", base: "v2.0.0", ref: &sourcev1.GitRepositoryRef{Tag: "v2.0.0"}},
		{name: "older-base-head-sparse", base: "v1.0.0", ref: &sourcev1.GitRepositoryRef{Tag: "v2.0.0"}, sparse: true},
		{name: "older-base-head-submodules", base: "v1.0.0", ref: &sourcev1.GitRepositoryRef{Tag: "v2.0.0"}, submodules: true, fallback: true},
		{name: "non-head", ref: &sourcev1.GitRepositoryRef{Tag: "v1.0.0"}},
		{name: "conflicting", ref: &sourcev1.GitRepositoryRef{Tag: "v1.0.0", Branch: "bad branch"}},
		{name: "missing-tag", ref: &sourcev1.GitRepositoryRef{Tag: "missing"}, fallback: true},
		{name: "missing-name", ref: &sourcev1.GitRepositoryRef{Name: "refs/pull/9/head"}, fallback: true},
		{name: "branch", ref: &sourcev1.GitRepositoryRef{Branch: "master"}, head: true},
		{name: "named-branch", ref: &sourcev1.GitRepositoryRef{Name: "refs/heads/master"}, head: true},
		{name: "missing-branch", ref: &sourcev1.GitRepositoryRef{Branch: "missing"}, head: true},
		{name: "older-base-head-branch-submodules", base: "v1.0.0", ref: &sourcev1.GitRepositoryRef{Branch: "master"}, submodules: true, fallback: true},
		{name: "recursive-missing-branch", ref: &sourcev1.GitRepositoryRef{Branch: "missing"}, submodules: true, fallback: true},
		{name: "invalid-branch", ref: &sourcev1.GitRepositoryRef{Branch: "bad branch"}, fail: true},
		{name: "branch-lookup-error", ref: &sourcev1.GitRepositoryRef{Branch: "main"}, lookupErr: true, head: true},
		{name: "no-store-branch", ref: &sourcev1.GitRepositoryRef{Branch: "main"}, noStore: true, head: true},
		{name: "missing-semver", ref: &sourcev1.GitRepositoryRef{SemVer: ">3.0.0"}, fallback: true},
		{name: "no-store", ref: &sourcev1.GitRepositoryRef{Tag: "v1.0.0"}, noStore: true, fallback: true},
		{name: "no-store-invalid", ref: &sourcev1.GitRepositoryRef{Commit: "abc"}, noStore: true, fail: true},
		{name: "no-store-no-ref", noStore: true, head: true},
		{name: "sparse", ref: &sourcev1.GitRepositoryRef{Tag: "v1.0.0"}, sparse: true},
		{name: "submodules", ref: &sourcev1.GitRepositoryRef{Tag: "v1.0.0"}, submodules: true, fallback: true},
		{name: "head-sparse", ref: &sourcev1.GitRepositoryRef{Tag: "v2.0.0"}, sparse: true},
		{name: "missing-commit", ref: &sourcev1.GitRepositoryRef{Commit: strings.Repeat("f", 40)}, sparse: true, fallback: true},
		{name: "missing-commit-branch", ref: &sourcev1.GitRepositoryRef{Commit: strings.Repeat("f", 40), Branch: "master"}, fallback: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testAliasBootstrapSourcesDeclaredRefsCase(t, &tc)
		},
		)
	}
}

func testRunPinnedArtifactDiscoveryCase(t *testing.T, testCaseInput *struct {
	revealed bool
	broad    bool
},
) {
	t.Helper()

	root := discoveryRefFixture(t)
	repo, err := git.PlainOpen(root)
	assert.FatalIf(t, err != nil, "%v", err)
	entry := "flux"
	if testCaseInput.revealed {
		entry = "sources"
		testutil.WriteManifests(
			t,
			root,
			"flux/entry.yaml",
			manifesttest.KustomizationFrom(
				"flux-system",
				"entry",
				"./sources",
				manifesttest.GitSource("", "flux-system"),
			),
		)
	}
	testutil.WriteFile(
		t,
		root,
		entry+"/pinned.yaml",
		manifesttest.Manifests(
			&sourcev1.GitRepository{
				Name:      "cluster",
				Namespace: "flux-system",
				Spec: sourcev1.GitRepositorySpec{
					URL:       "git://fixture.invalid/cluster",
					Reference: &sourcev1.GitRepositoryRef{Tag: "pinned"},
				},
			},
			manifesttest.KustomizationFrom("flux-system", "parent", "./apps", manifesttest.GitSource("", "cluster")),
		),
	)
	child := manifesttest.YAML(
		manifesttest.KustomizationFrom(
			"flux-system",
			"child",
			"./leaf",
			manifesttest.GitSource("flux-system", "cluster"),
		),
	)
	testutil.WriteFile(t, root, "apps/child.yaml", child)
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Resources: []string{"child.yaml", "cm.yaml", "generator.yaml"},
				ConfigMapGenerator: []types.ConfigMapArgs{
					{Name: "generated", LiteralSources: []string{"value=pinned"}},
					{Name: "file-generated", FileSources: []string{"value=input.txt"}},
				},
			},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"apps/generator.yaml",
		&watcherv1.ArtifactGenerator{
			Name:      "generator",
			Namespace: "apps",
			UID:       "pinned",
			Spec: watcherv1.ArtifactGeneratorSpec{
				Sources: []watcherv1.SourceReference{
					{Alias: "repo", Kind: sourcev1.GitRepositoryKind, Name: "cluster", Namespace: "flux-system"},
				},
				OutputArtifacts: []watcherv1.OutputArtifact{{Name: "pinned-output"}},
			},
		},
	)
	testutil.WriteFile(t, root, "apps/input.txt", "pinned")
	testutil.WriteManifests(
		t,
		root,
		"apps/cm.yaml",
		manifesttest.ConfigMap("flux-system", "settings", map[string]string{"value": "pinned"}),
	)
	hash := testutil.GitCommitAll(
		t,
		repo,
		"pinned",
		&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e", When: time.Unix(1, 0)}},
	)
	{
		localErr := repo.Storer.SetReference(
			plumbing.NewHashReference(plumbing.NewTagReferenceName("pinned"), hash),
		)
		assert.FatalIf(t, localErr != nil, "%v", localErr)
	}
	{
		innerLocalErr := os.Remove(filepath.Join(root, "apps", "child.yaml"))
		assert.FatalIf(t, innerLocalErr != nil, "%v", innerLocalErr)
	}
	{
		innerInnerLocalErr := os.Remove(filepath.Join(root, "apps", "cm.yaml"))
		assert.FatalIf(t, innerInnerLocalErr != nil, "%v", innerInnerLocalErr)
	}
	{
		innerInnerInnerLocalErr := os.Remove(filepath.Join(root, "apps", "generator.yaml"))
		assert.FatalIf(t, innerInnerInnerLocalErr != nil, "%v", innerInnerInnerLocalErr)
	}
	testutil.WriteFile(
		t,
		root,
		"apps/child.yaml",
		strings.Replace(child, manifest.FluxKustomizeDomain, "foreign.example", 1),
	)
	testutil.WriteFile(t, root, "apps/phantom.yaml", strings.Replace(child, "name: child", "name: phantom", 1))
	testutil.WriteFile(t, root, "apps/input.txt", "dirty")
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Resources: []string{"phantom.yaml", "child.yaml"},
				ConfigMapGenerator: []types.ConfigMapArgs{
					{Name: "generated", LiteralSources: []string{"value=dirty"}},
					{Name: "phantom-generated", LiteralSources: []string{"value=dirty"}},
				},
			},
		),
	)
	testutil.GitCommitAll(
		t,
		repo,
		"head",
		&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e", When: time.Unix(2, 0)}},
	)
	st := store.New()
	foreignSource := &manifest.RawObject{
		APIVersion: "foreign.example/v1",
		Kind:       manifest.KindGitRepository,
		Namespace:  "flux-system",
		Name:       "cluster",
	}
	st.AddObject(foreignSource)
	foreignArtifact := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: os.DirFS(root)}
	st.SetArtifact(foreignSource.Named(), foreignArtifact)
	scan := filepath.Join(root, "flux")
	if testCaseInput.broad {
		scan = root
	}
	entries, err := Plan(
		t.Context(),
		Config{Path: scan, RepoRoot: root, SelfURLs: []string{"git://fixture.invalid/cluster"}},
	)
	assert.FatalIf(
		t,
		err != nil || len(entries) != 1 || entries[0].Path != scan,
		"committed ownership partitioned working-tree declarations: %+v, %v",
		entries,
		err,
	)
	result, err := Run(t.Context(), Config{
		Path: scan, RepoRoot: root, Store: st, SelfURLs: []string{"git://fixture.invalid/cluster"},
	})
	assert.FatalIf(t, err != nil, "%v", err)
	assert.FatalIf(
		t,
		st.GetArtifact(foreignSource.Named(), store.ArtifactContent) != foreignArtifact,
		"%v",
		"pinned source replaced a foreign artifact",
	)
	parent := testutil.KustomizationID("flux-system", "parent")
	childID := testutil.KustomizationID("flux-system", "child")
	phantom := testutil.KustomizationID("flux-system", "phantom")
	cm := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "settings"}
	artifact, available := st.GetArtifact(manifest.NamedResource{Group: sourcev1.GroupVersion.Group, Kind: manifest.KindGitRepository, Namespace: "flux-system", Name: "cluster"}, store.ArtifactContent).(*store.SourceArtifact)
	assert.FatalIf(t, !available,

		"pinned artifact missing: records=%+v objects=%v",
		result.Index.Records,
		st.ListObjects(manifest.FluxKustomizeDomain, manifest.KindKustomization))

	generator := manifest.NamedResource{
		Group:     watcherv1.GroupVersion.Group,
		Kind:      watcherv1.ArtifactGeneratorKind,
		Namespace: "apps",
		Name:      "generator",
	}
	generatorObj := st.GetObject(generator)
	_, generatorDoc, attempt := st.GetEmission(generator)
	attempt.Finish()
	assert.FatalIf(t, generatorObj == nil || generatorDoc == nil ||
		generatorDoc["metadata"].(map[string]any)["uid"] != "pinned", "pinned generator document = %#v", generatorDoc)
	generatorRecord, _ := result.Index.Lookup(generator)
	input := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "flux-system",
		Name:      "cluster",
	}
	assert.FatalIf(
		t,
		!slices.Equal(generatorRecord.Refs, []manifest.NamedResource{input}),
		"pinned generator inputs = %v",
		generatorRecord.Refs,
	)
	output := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindExternalArtifact,
		Namespace: "apps",
		Name:      "pinned-output",
	}
	productions := st.Productions(output, result.Index)
	assert.FatalIf(
		t,
		len(productions) != 1 || productions[0].Owner != parent || productions[0].Declaration != generator ||
			productions[0].Source != input ||
			productions[0].File != generatorRecord.File,
		"pinned generator productions = %+v",
		productions,
	)
	assert.FatalIf(t, st.GetObject(phantom) != nil || st.GetObject(childID) == nil ||
		parentsForTest(result.Index)[childID] != parent,

		"pinned children: phantom=%v child=%v parent=%v",
		st.GetObject(phantom),
		st.GetObject(childID),
		parentsForTest(result.Index)[childID])

	generated := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "generated"}
	generatedCM, ok := values.NewStoreProvider(st, manifest.NamedResource{}).Lookup(generated).Data.(*manifest.ConfigMap)
	assert.FatalIf(
		t,
		st.GetObject(generated) != nil,
		"%v",
		"pinned generator lookup entered canonical inventory",
	)
	assert.FatalIf(t, !ok || generatedCM.Data["value"] != "pinned" ||
		values.NewStoreProvider(st, manifest.NamedResource{}).
			Lookup(manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "phantom-generated"}).Data !=
			nil, "pinned generators = %v", generatedCM)
	fileGenerated, ok := values.NewStoreProvider(st, manifest.NamedResource{}).Lookup(manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "file-generated"}).Data.(*manifest.ConfigMap)
	assert.FatalIf(
		t,
		!ok || fileGenerated.Data["value"] != "pinned",
		"committed generator file = %v",
		fileGenerated,
	)
	for _, id := range []manifest.NamedResource{childID, cm, generated, generator} {
		file := filepath.Join(root, filepath.FromSlash(filesForTest(result.Index)[id]))
		assert.FatalIf(t, !safepath.Contains(artifact.LocalPath, file),
			"source file for %s = %s, want under %s", id, file, artifact.LocalPath)
	}
	{
		got := renderersForTest(result.Index, cm)
		assert.FatalIf(
			t,
			!slices.Equal(got, []manifest.NamedResource{parent}),
			"self-produce = %v, want [%s]",
			got,
			parent,
		)
	}
	{
		got := testutil.Owners(
			st.Productions(cm, result.Index),
		)
		assert.FatalIf(t, !slices.Equal(
			got,
			[]manifest.NamedResource{parent},
		), "producers = %v, want [%s]", got, parent)
	}
}

func testAliasBootstrapSourcesDeclaredRefsCase(
	t *testing.T,
	testCaseInput *struct {
		name string

		base       string
		commit     bool
		ref        *sourcev1.GitRepositoryRef
		head       bool
		fallback   bool
		fail       bool
		noStore    bool
		sparse     bool
		submodules bool
		lookupErr  bool
	},
) {
	t.Helper()

	root := discoveryRefFixture(t)
	if testCaseInput.noStore {
		{
			err := os.RemoveAll(filepath.Join(root, ".git"))
			assert.FatalIf(t, err != nil, "%v", err)
		}
	}
	st := store.New()
	repository := &manifest.GitRepository{Name: "cluster", Namespace: "flux-system"}
	repository.URL, repository.Reference = "git://fixture.invalid/cluster", testCaseInput.ref
	var revision string
	if testCaseInput.base != "" {
		repo, err := git.PlainOpen(root)
		assert.FatalIf(t, err != nil, "%v", err)
		head, err := repo.Head()
		assert.FatalIf(t, err != nil, "%v", err)
		revision = head.Hash().String()
		if testCaseInput.commit {
			repository.Reference = &sourcev1.GitRepositoryRef{Commit: revision}
		}
		ignore := "apps/excluded.txt\n"
		repository.Ignore = &ignore
		owner := cachetest.New(t, "", sourcecache.New)
		result, err := baseline.AutoResolve(
			t.Context(),
			baseline.Config{Network: networktest.New(t), Path: root, Base: testCaseInput.base, Cache: owner},
		)
		assert.FatalIf(t, err != nil, "%v", err)
		st.SetArtifact(manifest.BootstrapSourceID, result.BaseInput)
	}
	repository.RecurseSubmodules = testCaseInput.submodules
	if testCaseInput.sparse {
		repository.SparseCheckout = []string{"./apps"}
	}
	d := Session{cfg: Config{Path: root, RepoRoot: root, Store: st, SelfURLs: []string{repository.URL}}}
	{
		_, err := d.resolveTestSources(t.Context(), false)
		assert.FatalIf(t, err != nil, "%v", err)
	}
	if testCaseInput.lookupErr {
		inputDirectory, err := gittree.OpenDirectory(t.Context(), &gitrepo.Location{
			ContentRoot: root, LookupErr: errors.New("repository lookup failed"),
		})
		assert.NoError(t, err)
		input := inputDirectory.Artifact()
		assert.NoError(t, inputDirectory.Close())
		st.SetArtifact(manifest.BootstrapSourceID, input)
	}
	st.AddObject(repository)
	bootstrap := st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
	side := bootstrap.LocalPath
	d.cfg.Path = side
	aliased, err := d.resolveTestSources(t.Context(), false)
	selected := st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
	assert.FatalIf(t, selected.LocalPath != bootstrap.LocalPath ||
		st.GetObject(
			repository.Named(),
		) != repository, "discovery replaced the bootstrap coordinate or authored source")
	bootstrap = d.bootstrapInput
	if testCaseInput.base != "" {
		want := "A"
		if testCaseInput.base == "v2.0.0" {
			want = "B"
		}
		content, innerInnerInnerInnerLocalErr := fs.ReadFile(bootstrap.FS, "value.txt")
		assert.FatalIf(
			t,
			innerInnerInnerInnerLocalErr != nil || string(content) != want || bootstrap.Key == "" ||
				bootstrap.LocalRoot != root,
			"baseline content = %q, %v; want %s with immutable checkout identity: %+v",
			content,
			innerInnerInnerInnerLocalErr,
			want,
			bootstrap,
		)
	}
	if testCaseInput.fail {
		assert.FatalIf(t, !errors.Is(err, manifest.ErrFlux) ||
			st.GetArtifact(repository.Named(), store.ArtifactContent) != nil,
			"invalid source = %v, %v", err, st.GetArtifact(repository.Named(), store.ArtifactContent))

		return
	}
	assert.FatalIf(t, err != nil, "%v", err)
	if testCaseInput.fallback {
		assert.FatalIf(
			t,
			st.GetArtifact(repository.Named(), store.ArtifactContent) != nil,
			"%v",
			"fallback installed a HEAD artifact",
		)
		{
			status, ok := st.GetStatus(repository.Named())
			assert.FatalIf(
				t,
				ok && status.Status == store.StatusReady,
				"%v",
				"fallback marked source ready",
			)
		}
		warnings := st.Warnings()
		detail := []string{
			(*manifest.GitRepositoryRef)(repository.Reference).String(),
			"ref unavailable in this tree's repository or checkout options require fetching",
		}
		assert.FatalIf(t, len(warnings) != 1 || warnings[0].Category != manifest.WarnSourceRefUnavailable ||
			warnings[0].Resource != repository.Named() ||
			warnings[0].Count != 1 ||
			!slices.Equal(warnings[0].Detail, detail), "fallback warning = %+v", warnings)
		return
	}
	shouldReturn := testAliasBootstrapSourcesDeclaredRefsCaseTail(
		t,
		&testAliasBootstrapSourcesDeclaredRefsCaseTailInputs{
			st:            &st,
			repository:    &repository,
			testCaseInput: &testCaseInput,
			revision:      &revision,
			side:          &side,
			d:             &d,
			aliased:       &aliased,
			bootstrap:     &bootstrap,
			root:          &root,
		},
	)
	if shouldReturn {
		return
	}
}
