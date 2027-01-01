package discovery_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	k8stypes "k8s.io/apimachinery/pkg/types"

	fluxmeta "github.com/fluxcd/pkg/apis/meta"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/discovery"
	"github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRun_CrossTreeBaseEmissionGate(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	testutil.WriteManifests(
		t,
		dir,
		"cluster/cluster-apps.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"cluster-apps",
			"./apps/test",
			manifesttest.GitSource("", "flux-system"),
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"cluster/kustomization.yaml",
		manifesttest.Resources("cluster-apps.yaml", "../self/ks.yaml"),
	)
	testutil.WriteFile(t, dir, "apps/test/kustomization.yaml", manifesttest.Resources("./app-a"))
	testutil.WriteFile(t, dir, "apps/test/app-a/kustomization.yaml", manifesttest.Resources("../../base/app-a"))
	testutil.WriteFile(t, dir, "apps/base/app-a/kustomization.yaml", manifesttest.Resources("ks.yaml"))
	// ${VAR} path — unresolvable at discovery, so app-a's own walk can't follow
	// it; only cluster-apps emits its file, giving an unambiguous gate.
	testutil.WriteManifests(
		t,
		dir,
		"apps/base/app-a/ks.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"app-a",
			"./apps/${CLUSTER_ENV}/app-a",
			manifesttest.GitSource("", "flux-system"),
		),
	)

	// A self-emitting KS: its spec.path (./self) holds its own ks.yaml.
	testutil.WriteFile(t, dir, "self/kustomization.yaml", manifesttest.Resources("ks.yaml"))
	testutil.WriteManifests(
		t,
		dir,
		"self/ks.yaml",
		manifesttest.KustomizationFrom("flux-system", "selfish", "./self", manifesttest.GitSource("", "flux-system")),
	)

	st := store.New()
	res, err := discovery.Run(
		context.Background(),
		testConfig(t, discovery.Config{
			Path:     filepath.Join(dir, "cluster"),
			RepoRoot: dir,
			Store:    st,
		}),
	)
	assert.FatalIf(t, err != nil, "Run: %v", err)

	appA := testutil.KustomizationID("flux-system", "app-a")
	clusterApps := testutil.KustomizationID("flux-system", "cluster-apps")
	{
		got := parentsForTest(res.Index)[appA]
		assert.ErrorIf(t, got != clusterApps, "ParentOf[app-a] = %v, want cluster-apps (cross-tree emission gate)", got)
	}

	selfish := testutil.KustomizationID("flux-system", "selfish")
	{
		got := parentsForTest(res.Index)[selfish]
		assert.ErrorIf(t, got != res.Binding.Producer,
			"ParentOf[selfish] = %v, want entry %v",
			got,
			res.Binding.Producer)
	}
}

func TestRun_SymlinkEntryResolved(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	target := filepath.Join(dir, "real")
	{
		err := os.MkdirAll(target, 0o750)
		assert.FatalIf(t, err != nil, "%v", err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	got, err := discovery.Run(t.Context(), testConfig(t, discovery.Config{Path: link, Store: store.New()}))
	assert.FatalIf(t, err != nil, "%v", err)
	want, _ := filepath.EvalSymlinks(target)
	assert.ErrorIf(t, got.RepoRoot != want,
		"RepoRoot = %q, want %q", got.RepoRoot, want)

	entries, err := discovery.Plan(t.Context(), discovery.Config{Path: link})
	assert.FatalIf(t, err != nil, "%v", err)
	assert.FatalIf(
		t,
		len(entries) != 1 || entries[0].Path != want || entries[0].Input.LocalPath != want,
		"entry plan changed resolved source/scan bounds: %+v",
		entries,
	)
}

func TestRun_NoRepositoryUsesScanRoot(t *testing.T) {
	t.Parallel()
	for _, layout := range []string{"absent", "empty git directory"} {
		t.Run(layout, func(t *testing.T) {
			t.Parallel()
			dir := testutil.TempDir(t)
			if layout == "empty git directory" {
				{
					err := os.Mkdir(filepath.Join(dir, ".git"), 0o750)
					assert.FatalIf(t, err != nil, "%v", err)
				}
			}
			st := store.New()
			result, err := discovery.Run(t.Context(), testConfig(t, discovery.Config{Path: dir, Store: st}))
			assert.FatalIf(t, err != nil, "%v", err)
			artifact := st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
			assert.ErrorIf(t, result.RepoRoot != dir || artifact.LocalPath != dir,
				"no-repository roots = %q, %q; want %q",
				result.RepoRoot,
				artifact.LocalPath,
				dir)
		})
	}
}

// TestRun_AliasesURLMatchedInTreeGitRepository pins the Zariel/
// home-ops pattern: a GitRepository CR defined IN the tree
// whose spec.url points at the same remote the working tree
// itself clones from. Real Flux uses these with SOPS-decrypted
// SSH deploy keys; flate runs offline and can't materialize the
// key, so the fetch fails on a placeholder credential.
//
// Entry resolution detects that
// the URL matches the working tree's .git/config remote and
// overrides the artifact with a working-tree alias so the
// dependent KSes proceed against local files rather than the
// failed-fetch source.
func TestRun_AliasesURLMatchedInTreeGitRepository(t *testing.T) {
	t.Parallel()

	dir := testutil.TempDir(t)

	repo := testutil.GitInit(t, dir)
	testutil.WriteFile(t, dir, ".git/config", `[core]
	repositoryformatversion = 0
[commit]
 gpgSign = false
[remote "origin"]
	url = git@github.com:Example/home-ops.git
`)
	{
		err := repo.Storer.SetReference(
			plumbing.NewSymbolicReference(plumbing.HEAD, plumbing.NewBranchReferenceName("main")),
		)
		assert.FatalIf(t, err != nil, "%v", err)
	}

	cluster := manifesttest.KustomizationFrom(
		"flux-system",
		"cluster",
		"./k8s/apps",
		manifesttest.GitSource("", "home-kubernetes"),
	)
	cluster.Spec.Interval.Duration = time.Hour
	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "k8s", "flux", "cluster.yaml"),
		"---\n"+manifesttest.Manifests(
			&sourcev1.GitRepository{
				Name:      "home-kubernetes",
				Namespace: "flux-system",
				Spec: sourcev1.GitRepositorySpec{
					URL:       "ssh://git@github.com/example/home-ops.git",
					Reference: &sourcev1.GitRepositoryRef{Branch: "main"},
					SecretRef: &fluxmeta.LocalObjectReference{Name: "github-deploy-key"},
				},
			},
			cluster,
		),
	)
	testutil.WriteFileAt(t, filepath.Join(dir, "k8s", "apps", "kustomization.yaml"), manifesttest.Resources())

	committed := testutil.GitCommitAll(
		t,
		repo,
		"fixture",
		&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e", When: time.Unix(0, 0)}},
	)

	testutil.WriteFile(
		t,
		dir,
		"k8s/apps/kustomization.yaml",
		manifesttest.Resources()+manifesttest.YAML(types.Kustomization{NamePrefix: "current-"}),
	)
	testutil.GitCommitAll(
		t,
		repo,
		"current",
		&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e", When: time.Unix(1, 0)}},
	)
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprintf("reverse_%t", reverse), func(t *testing.T) {
			t.Parallel()
			testRunAliasesURLMatchedInTreeGitRepositoryCase(
				t,
				testRunAliasesURLMatchedInTreeGitRepositoryCaseInputs{
					dir:       &dir,
					committed: &committed,
					reverse:   &reverse,
				},
			)
		},
		)
	}
}

// TestRun_LeavesUnmatchedInTreeGitRepository covers the
// negative case: an in-tree GitRepository whose URL points at a
// different remote (a real shared-infra source) must NOT get
// aliased to the working tree — that would silently render the
// wrong files. The store should still have the GitRepository
// from file-load, but without an aliased SourceArtifact.
func TestRun_LeavesUnmatchedInTreeGitRepository(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	repo := testutil.GitInit(t, dir)
	{
		_, err := repo.CreateRemote(
			&config.RemoteConfig{Name: "origin", URLs: []string{"git@github.com:Example/home-ops.git"}},
		)
		assert.FatalIf(t, err != nil, "%v", err)
	}

	cluster := manifesttest.KustomizationFrom(
		"flux-system",
		"cluster",
		"./k8s/apps",
		manifesttest.GitSource("", "shared-infra"),
	)
	cluster.Spec.Interval.Duration = time.Hour
	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "k8s", "flux", "shared-infra.yaml"),
		"---\n"+manifesttest.Manifests(
			&sourcev1.GitRepository{
				Name:      "shared-infra",
				Namespace: "flux-system",
				Spec: sourcev1.GitRepositorySpec{
					URL:       "https://github.com/upstream/shared-infra.git",
					Reference: &sourcev1.GitRepositoryRef{Branch: "main"},
				},
			},
			cluster,
		),
	)
	testutil.WriteFileAt(t, filepath.Join(dir, "k8s", "apps", "kustomization.yaml"), manifesttest.Resources())

	st := store.New()
	{
		_, err := discovery.Run(context.Background(), testConfig(t, discovery.Config{
			Path: dir, Store: st,
		}))
		assert.FatalIf(t, err != nil, "Run: %v", err)
	}

	id := manifest.NamedResource{
		Group: sourcev1.GroupVersion.Group,
		Kind:  manifest.KindGitRepository, Namespace: "flux-system", Name: "shared-infra",
	}
	assert.ErrorIf(
		t,
		st.GetArtifact(id, store.ArtifactContent) != nil,
		"non-matching upstream GitRepository must NOT receive a working-tree alias artifact",
	)
}

// Generated data MUST use the render namespace, independent of the owning
// Kustomization's metadata.namespace, so dependency lookups address its output.
func TestRun_ComponentGeneratorLookupData(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	owner := manifesttest.KustomizationFrom(
		"flux-system",
		"cluster-config",
		"./cluster",
		manifesttest.GitSource("", "flux-system"),
	)
	owner.Spec.Interval.Duration = 10 * time.Minute
	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "flux", "ks.yaml"),
		manifesttest.YAML(owner),
	)
	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "cluster", "kustomization.yaml"),
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: strings.Split(types.KustomizationVersion, "/")[0] + "/v1",
				Kind:       types.KustomizationKind,
				Components: []string{"../components/cluster-settings"},
			},
		),
	)
	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "components", "cluster-settings", "kustomization.yaml"),
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				ConfigMapGenerator: []types.ConfigMapArgs{
					{Name: "cluster-settings", LiteralSources: []string{"DOMAIN=example.com", "TIMEZONE=UTC"}},
				},
			},
		),
	)

	network := new(source.Network)
	defer network.Close()
	inputs := source.NewHTTPInputs(cachetest.New(t, "", cache.New), network, task.NewBounded(2))
	inputs.Close()
	st := store.New()
	{
		_, err := discovery.Run(t.Context(), testConfig(t, discovery.Config{
			Path: dir, Store: st, RemoteInputs: &inputs,
		}))
		assert.FatalIf(t, err != nil, "Run: %v", err)
	}

	cmID := manifest.NamedResource{
		Kind: manifest.KindConfigMap, Name: "cluster-settings",
	}
	cm, _ := values.NewStoreProvider(st, manifest.NamedResource{}).Lookup(cmID).Data.(*manifest.ConfigMap)
	assert.FatalIf(t, st.GetObject(cmID) != nil, "%v", "generator lookup entered canonical inventory")
	assert.FatalIf(t, cm == nil, "ConfigMap %s unavailable through generator lookup", cmID)
	{
		got, _ := cm.Data["DOMAIN"].(string)
		assert.ErrorIf(t, got != "example.com", "DOMAIN = %q, want example.com", got)
	}
	{
		got, _ := cm.Data["TIMEZONE"].(string)
		assert.ErrorIf(t, got != "UTC", "TIMEZONE = %q, want UTC", got)
	}
}

// TestRun_KRMIgnoreFileScopesInitialScanOnly pins the override's reach:
// Config.KRMIgnoreFile filters the --path scan, while spec.path targets
// followed afterwards still honor their own .krmignore rather than the
// override (whose patterns are anchored at the scan root).
func TestRun_KRMIgnoreFileScopesInitialScanOnly(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ks := func(name, path string) string {
		owner := manifesttest.KustomizationFrom("flux-system", name, path, manifesttest.GitSource("", "flux-system"))
		owner.Spec.Interval.Duration = 10 * time.Minute
		return manifesttest.Manifests(
			owner,
			&watcherv1.ArtifactGenerator{
				Name:      name,
				Namespace: "flux-system",
				UID:       k8stypes.UID(name),
				Spec: watcherv1.ArtifactGeneratorSpec{
					Sources: []watcherv1.SourceReference{
						{Alias: "repo", Kind: sourcev1.GitRepositoryKind, Name: "flux-system"},
					},
					OutputArtifacts: []watcherv1.OutputArtifact{{Name: name + "-output"}},
				},
			},
		)
	}
	testutil.WriteFileAt(t, filepath.Join(dir, "cluster", "keep.yaml"), ks("keep", "./apps"))
	testutil.WriteFileAt(t, filepath.Join(dir, "cluster", "drop.yaml"), ks("drop", "./apps"))
	testutil.WriteFileAt(t, filepath.Join(dir, "cluster", ".krmignore"), "keep.yaml\n")
	testutil.WriteFileAt(t, filepath.Join(dir, "override.krmignore"), "drop.yaml\n")
	testutil.WriteFileAt(t, filepath.Join(dir, "apps", "leaf.yaml"), ks("leaf", "./apps/leaf"))
	testutil.WriteFileAt(t, filepath.Join(dir, "apps", "hidden.yaml"), ks("hidden", "./apps/leaf"))
	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "apps", "hidden-nested", "hidden.yaml"),
		ks("nested-hidden", "./apps/leaf"),
	)
	testutil.WriteFileAt(t, filepath.Join(dir, "apps", ".krmignore"), "hidden.yaml\nhidden-nested/\n")
	testutil.WriteFileAt(t, filepath.Join(dir, "apps", "leaf", "kustomization.yaml"), manifesttest.Resources())

	testutil.WriteFile(t, dir, "cluster/kustomization.yaml", manifesttest.Resources("keep.yaml"))
	st := store.New()
	result, err := discovery.Run(t.Context(), testConfig(t, discovery.Config{
		Path: filepath.Join(
			dir,
			"cluster",
		),
		RepoRoot:      dir,
		Store:         st,
		KRMIgnoreFile: filepath.Join(dir, "override.krmignore"),
	}))
	assert.FatalIf(t, err != nil, "Run: %v", err)
	id := func(name string) manifest.NamedResource {
		return testutil.KustomizationID("flux-system", name)
	}
	for name, want := range map[string]bool{"keep": true, "drop": false, "leaf": true, "hidden": false, "nested-hidden": false} {
		{
			_, got := result.Index.Lookup(id(name))
			assert.ErrorIf(t, got != want, "index has Kustomization %s = %v, want %v", name, got, want)
		}
		generator := manifest.NamedResource{
			Group:     watcherv1.GroupVersion.Group,
			Kind:      watcherv1.ArtifactGeneratorKind,
			Namespace: "flux-system",
			Name:      name,
		}
		_, present := result.Index.Lookup(generator)
		assert.ErrorIf(t, present != want, "index has ArtifactGenerator %s = %v, want %v", name, present, want)
		if want {
			record, _ := result.Index.Lookup(generator)
			assert.Diff(
				t,
				record.Refs,
				[]manifest.NamedResource{
					{
						Group:     manifest.SourceDomain,
						Kind:      manifest.KindGitRepository,
						Namespace: "flux-system",
						Name:      "flux-system",
					},
				},
			)
		}
		output := manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindExternalArtifact,
			Namespace: "flux-system",
			Name:      name + "-output",
		}
		productions := st.Productions(output, result.Index)
		{
			got := slices.ContainsFunc(
				productions,
				func(p manifest.Production) bool { return p.Declaration == generator },
			)
			assert.ErrorIf(
				t,
				got != want,
				"ArtifactGenerator %s output productions = %+v, want declaration %t",
				name,
				productions,
				want,
			)
		}
	}
}

func TestRun_GraphOwnedOrphans(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, resource, namespace string }{
		{"sibling", "../shared/demo", ""},
		{"direct", "../shared/demo/bundle.yaml", ""},
		{"explicit", "../shared/demo", "demo"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			testutil.WriteManifests(
				t,
				dir,
				"flux/ks.yaml",
				manifesttest.KustomizationFrom(
					"flux-system",
					"owner",
					"./cluster/per-cluster",
					manifesttest.GitSource("", "flux-system"),
				),
			)
			testutil.WriteFile(
				t,
				dir,
				"cluster/per-cluster/kustomization.yaml",
				manifesttest.YAML(types.Kustomization{Namespace: "demo", Resources: []string{tc.resource}}),
			)
			testutil.WriteFile(
				t,
				dir,
				"cluster/shared/demo/kustomization.yaml",
				manifesttest.YAML(types.Kustomization{Namespace: "demo", Resources: []string{"bundle.yaml"}}),
			)
			demo := testutil.HelmRelease(
				"demo",
				tc.namespace,
				"demo",
				manifest.NamedResource{Kind: sourcev1.HelmRepositoryKind, Name: "demo"},
			)
			demo.Spec.Interval.Duration = 0
			testutil.WriteFile(
				t,
				dir,
				"cluster/shared/demo/bundle.yaml",
				manifesttest.Manifests(
					demo,
					&sourcev1.HelmRepository{
						Name:      "demo",
						Namespace: tc.namespace,
						Spec: sourcev1.HelmRepositorySpec{
							URL:      "https://charts.example.invalid",
							Interval: metav1.Duration{Duration: time.Hour},
						},
					},
				),
			)
			testutil.WriteManifests(
				t,
				dir,
				"standalone.yaml",
				manifesttest.ConfigMap("demo", "standalone", map[string]string{"value": "fixture"}),
			)
			st := store.New()
			res, err := discovery.Run(
				t.Context(),
				testConfig(t, discovery.Config{Path: dir, RepoRoot: dir, Store: st}),
			)
			assert.FatalIf(t, err != nil, "%v", err)
			raw := testutil.HelmReleaseID("demo", "demo")
			{
				_, ok := res.Index.Lookup(raw)
				assert.ErrorIf(t, !ok, "%v", "projected release must remain indexed")
			}
			assert.ErrorIf(t, st.GetObject(raw) != nil, "graph-owned release promoted: %s", raw)
			repos := st.ListAs[*manifest.HelmRepository](manifest.SourceDomain, manifest.KindHelmRepository)
			assert.ErrorIf(
				t,
				len(repos) != 1 || repos[0].Name != "demo" || repos[0].Namespace != "demo",
				"repositories = %+v, want only demo/demo",
				repos,
			)
			standalone := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "demo", Name: "standalone"}
			record, indexed := res.Index.Lookup(standalone)
			assert.FatalIf(t, !indexed || st.GetObject(standalone) == nil || res.Binding != (discovery.Binding{}),
				"standalone ConfigMap ownership = %+v, published=%v", record, st.GetObject(standalone))

			assert.Equal(t, len(testutil.Owners(st.Productions(standalone, res.Index))), 0)
		})
	}
}

func TestRun_SecretPreparationPreservesPrecedence(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"entry-owned", "preexisting", "graph-owned"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			testRunSecretPreparationPreservesPrecedenceCase1(t, &scenario)
		})
	}
}

func testRunSecretPreparationPreservesPrecedenceCase1(t *testing.T, scenario *string) {
	t.Helper()

	dir := t.TempDir()
	testutil.WriteManifests(
		t,
		dir,
		"flux/ks.yaml",
		manifesttest.KustomizationFrom("flux-system", "owner", "./apps", manifesttest.GitSource("", "flux-system")),
	)
	resources := []string{"producer.yaml"}
	if (*scenario) == "graph-owned" {
		resources = append(resources, "../secret.yaml")
	}
	entry := []string{"flux/ks.yaml"}
	if (*scenario) == "entry-owned" {
		entry = append(entry, "secret.yaml")
	}
	testutil.WriteFile(t, dir, "kustomization.yaml", manifesttest.Resources(entry...))
	testutil.WriteFile(
		t,
		dir,
		"apps/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "secure", Resources: resources}),
	)
	producer2 := manifesttest.ExternalSecret("secure", "producer", "app-secret")
	assert.NoError(
		t,
		unstructured.SetNestedSlice(
			producer2.Object,
			[]any{map[string]any{"secretKey": "HOST", "remoteRef": map[string]any{"key": "fixture"}}},
			"spec",
			"data",
		),
	)
	testutil.WriteFile(t, dir, "apps/producer.yaml", manifesttest.YAML(producer2))
	authored := manifesttest.YAML(
		&corev1.Secret{Name: "app-secret", Namespace: "secure", StringData: map[string]string{"HOST": "fixture-value"}},
	)
	testutil.WriteFile(t, dir, "secret.yaml", authored)
	st := store.New()
	id := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "secure", Name: "app-secret"}
	preexisting := &manifest.Secret{
		Name:       id.Name,
		Namespace:  id.Namespace,
		StringData: map[string]any{"HOST": "preexisting-value"},
	}
	if (*scenario) == "preexisting" {
		st.AddObject(preexisting)
	}
	result, err := discovery.Run(
		t.Context(),
		testConfig(t, discovery.Config{Path: dir, RepoRoot: dir, Store: st}),
	)
	assert.FatalIf(t, err != nil, "%s", err)

	secret, ok := st.GetObject(id).(*manifest.Secret)
	if (*scenario) != "preexisting" {
		assert.FatalIf(t, st.GetObject(id) != nil,
			"%s Secret published before rendering: %+v", (*scenario), secret)
	} else if !ok || secret != preexisting || secret.StringData["HOST"] != "preexisting-value" {
		t.Fatalf("preexisting Secret replaced: %+v", secret)
	}
	assert.FatalIf(
		t,
		(*scenario) == "graph-owned" && values.NewStoreProvider(st, manifest.NamedResource{}).Lookup(id).Data != nil,
		"%s",
		"remote declaration fabricated data",
	)

	if (*scenario) == "entry-owned" {
		declared, ok := result.Index.Records[id].Declaration.(*manifest.Secret)
		assert.FatalIf(t, !ok || declared.StringData["HOST"] != "fixture-value" || declared == secret,
			"prepared Secret = %+v, published=%+v", declared, secret)

		if _, indexed := result.Index.Lookup(
			id,
		); !indexed ||
			!slices.Contains(testutil.Owners(st.Productions(id, result.Index)), result.Binding.Producer) {
			t.Fatalf("prepared Secret lost entry ownership: %+v", result.Index.Records[id])
		}
	}
	data, err := os.ReadFile(filepath.Join(dir, "secret.yaml"))
	assert.NoError(t, err)
	assert.Equal(t, string(data), authored)
	assert.Diff(t, preexisting.StringData, map[string]any{"HOST": "preexisting-value"})
	declarations := testutil.Declarations(st.Productions(id, nil))
	assert.FatalIf(t, !slices.Equal(
		declarations,
		[]manifest.NamedResource{
			{Group: "external-secrets.io", Kind: "ExternalSecret", Namespace: "secure", Name: "producer"},
		},
	),
		"declarations=%v", declarations)
}

type testRunAliasesURLMatchedInTreeGitRepositoryCaseInputs struct {
	dir       *string
	committed *plumbing.Hash
	reverse   *bool
}

func testRunAliasesURLMatchedInTreeGitRepositoryCase(
	t *testing.T,
	testCaseInput testRunAliasesURLMatchedInTreeGitRepositoryCaseInputs,
) {
	t.Helper()

	st := store.New()
	pinned := &manifest.GitRepository{
		Name:      "committed",
		Namespace: "flux-system",
		URL:       "https://github.com/example/home-ops.git",
		Reference: &sourcev1.GitRepositoryRef{Commit: testCaseInput.committed.String()},
	}
	st.AddObject(pinned)
	objects := make([]manifest.BaseManifest, 0, 6)
	want := make([]string, 0, 5)
	want = append(
		want,
		(manifest.NamedResource{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "flux-system", Name: "home-kubernetes"}).String(),
	)
	for _, kind := range []string{manifest.KindGitRepository, manifest.KindOCIRepository, manifest.KindBucket} {
		sourceID := manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      kind,
			Namespace: "other",
			Name:      "missing",
		}
		want = append(want, sourceID.String())
		for _, name := range []string{"one", "two"} {
			objects = append(
				objects,
				&manifest.Kustomization{
					Name:      kind + name,
					Namespace: "other",
					Path:      "./k8s/apps",
					SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: kind, Name: sourceID.Name},
				},
			)
		}
	}
	if *testCaseInput.reverse {
		slices.Reverse(objects)
	}
	for _, object := range objects {
		st.AddObject(object)
	}
	{
		_, err := discovery.Run(
			t.Context(),
			testConfig(t, discovery.Config{Path: (*testCaseInput.dir), Store: st}),
		)
		assert.FatalIf(t, err != nil, "%v", err)
	}
	id := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "flux-system",
		Name:      "home-kubernetes",
	}
	artifact, ok := st.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
	assert.FatalIf(
		t,
		!ok || (artifact.Provider != store.ProviderAlias) || !strings.HasPrefix(artifact.URL, "file://"),
		"matched source artifact = %+v",
		artifact,
	)
	{
		info, ok := st.GetStatus(id)
		assert.FatalIf(t, !ok || info.Status != store.StatusReady, "matched source status = %+v, %t", info, ok)
	}
	{
		artifact, ok := st.GetArtifact(pinned.Named(), store.ArtifactContent).(*store.SourceArtifact)
		assert.FatalIf(t, !ok ||
			(artifact.Provider == store.ProviderAlias) ||
			artifact.Key == "" ||
			st.GetObject(pinned.Named()) != pinned, "committed source artifact = %+v", artifact)
	}
	slices.Sort(want)
	want = append(want, (*testCaseInput.dir))
	warnings := st.Warnings()
	assert.FatalIf(
		t,
		len(warnings) != 1 || warnings[0].Category != manifest.WarnBootstrapAliases || warnings[0].Count != 1 ||
			!slices.Equal(warnings[0].Detail, want),
		"combined alias warning = %+v, want %v",
		warnings,
		want,
	)
}
