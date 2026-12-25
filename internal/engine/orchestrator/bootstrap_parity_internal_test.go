package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strconv"
	"testing"

	"sigs.k8s.io/kustomize/api/types"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/go-git/go-git/v6"
	gitconfig "github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"
	"github.com/go-git/go-git/v6/plumbing/protocol"
	"github.com/go-git/go-git/v6/plumbing/transport"
	"github.com/go-git/go-git/v6/plumbing/transport/file"

	sourcegit "github.com/home-operations/flate/internal/engine/source/git"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_BootstrapDeclaredSelfSource(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	testutil.WriteFile(t, root, "flux/kustomization.yaml", manifesttest.Resources("source.yaml", "consumer.yaml"))
	testutil.WriteFile(
		t,
		root,
		"flux/source.yaml",
		manifesttest.YAML(
			&sourcev1.GitRepository{
				Name:      "theshire",
				Namespace: "flux-system",
				Spec: sourcev1.GitRepositorySpec{
					URL:       "https://fixture.invalid/theshire.git",
					Reference: &sourcev1.GitRepositoryRef{Branch: "main"},
					Ignore:    new("/*\n!/flux\n!/apps\n"),
				},
			},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"flux/consumer.yaml",
		manifesttest.KustomizationFrom("flux-system", "cluster-apps", "./apps", manifesttest.GitSource("", "theshire")),
	)
	testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources("hello.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"apps/hello.yaml",
		manifesttest.ConfigMap("", "hello", map[string]string{"value": "committed"}),
	)
	repository := testutil.GitInit(t, root)
	testutil.GitCommitAll(
		t,
		repository,
		"source",
		&git.CommitOptions{Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"}},
	)
	testutil.WriteManifests(
		t,
		root,
		"apps/hello.yaml",
		manifesttest.ConfigMap("", "hello", map[string]string{"value": "dirty"}),
	)
	o, err := newTestOrchestrator(t, Tree{
		Path: filepath.Join(root, "flux"), RepoRoot: root, SelfURLs: []string{"https://fixture.invalid/theshire"},
	}, Config{Concurrency: 2, CacheDir: t.TempDir()})
	assert.NoError(t, err)
	fetcher := &generatedOCIFetcher{err: errors.New("declared self source attempted remote acquisition")}
	o.src.Fetchers[manifest.KindGitRepository] = fetcher
	assert.NoError(t, o.bootstrap(t.Context()))
	result, err := o.collectResult(t.Context(), o.run(t.Context()))
	t.Cleanup(result.Close)
	assert.Equal(t, fetcher.calls.Load(), int64(0))
	assert.NoError(t, err)
	owner := testutil.KustomizationID("flux-system", "cluster-apps")
	assert.Diff(
		t,
		outputByParent(result.Manifests)[owner],
		[]map[string]any{
			manifesttest.Document(
				&corev1.ConfigMap{
					Data: map[string]string{"value": "dirty"},
					Labels: map[string]string{
						"kustomize.toolkit.fluxcd.io/name":      "cluster-apps",
						"kustomize.toolkit.fluxcd.io/namespace": "flux-system",
					},
					Name: "hello",
				},
			),
		},
	)
}

func TestRenderTrees_ChangedOnlyAndDiff_BootstrapPinnedIgnore(t *testing.T) {
	t.Parallel()
	roots := [2]string{testutil.TempDir(t), testutil.TempDir(t)}
	trees := make([]Tree, len(roots))
	for side, root := range roots {
		testutil.WriteFile(
			t,
			root,
			"flux/config/kustomization.yaml",
			manifesttest.Resources("source.yaml", "consumer.yaml"),
		)
		testutil.WriteFile(
			t,
			root,
			"flux/config/source.yaml",
			manifesttest.YAML(
				&fluxopv1.FluxInstance{
					Name:      "flux",
					Namespace: "flux-system",
					Spec: fluxopv1.FluxInstanceSpec{
						Sync: &fluxopv1.Sync{
							Name: "cluster-repository",
							Kind: sourcev1.GitRepositoryKind,
							URL:  "https://fixture.invalid/cluster.git",
							Ref:  "refs/tags/production",
							Path: "flux/config",
						},
					},
				},
			),
		)
		testutil.WriteManifests(
			t,
			root,
			"flux/config/consumer.yaml",
			manifesttest.KustomizationFrom(
				"flux-system",
				"cluster-apps",
				"./apps",
				manifesttest.GitSource("", "cluster-repository"),
			),
		)
		testutil.WriteFile(t, root, "apps/.krmignore", "ignored.yaml\n")
		testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources("hello.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"apps/hello.yaml",
			manifesttest.ConfigMap("", "hello", map[string]string{"value": strconv.Itoa(side)}),
		)
		repository := testutil.GitInit(t, root)
		hash := testutil.GitCommitAll(
			t,
			repository,
			"pinned source",
			&git.CommitOptions{Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"}},
		)
		assert.NoError(
			t,
			repository.Storer.SetReference(plumbing.NewHashReference(plumbing.NewTagReferenceName("production"), hash)),
		)
		_, err := repository.CreateRemote(
			&gitconfig.RemoteConfig{Name: "origin", URLs: []string{"https://fixture.invalid/cluster.git"}},
		)
		assert.NoError(t, err)
		trees[side] = Tree{
			Path: filepath.Join(root, "flux"), RepoRoot: root,
			ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
		}
	}
	full := make([]Rendered, len(trees))
	for side := range trees {
		runs, err := renderTreesForTest(
			t.Context(),
			t,
			trees[side:side+1],
			Config{Concurrency: 2, CacheDir: t.TempDir()},
		)
		assert.NoError(t, err)
		full[side] = runs[0]
	}
	for _, reverse := range []bool{false, true} {
		ordered, oracles := trees, full
		if reverse {
			ordered = []Tree{trees[1], trees[0]}
			ordered[0].ID.Side, ordered[1].ID.Side = manifest.TreeBase, manifest.TreeHead
			oracles = []Rendered{full[1], full[0]}
		}
		var first []byte
		for run := range 2 {
			paired, err := renderTreesForTest(t.Context(), t, ordered, Config{Concurrency: 2, CacheDir: t.TempDir()})
			assert.NoError(t, err)
			for side, rendered := range paired {
				owner := testutil.KustomizationID("flux-system", "cluster-apps")
				assert.Diff(
					t,
					outputByParent(rendered.Result.Manifests)[owner],
					outputByParent(oracles[side].Result.Manifests)[owner],
				)
			}
			body, _ := implicitSourceDiff(t, paired)
			want, _ := implicitSourceDiff(t, oracles)
			assert.Equal(t, string(body), string(want))
			if run == 0 {
				first = body
			} else {
				assert.Equal(t, string(body), string(first))
			}
		}
	}
}

func TestRenderTrees_BootstrapAliasEntryFailure(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	testutil.WriteFile(
		t,
		root,
		"entry/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Resources: []string{"consumer.yaml", "platform.yaml", "independent.yaml"},
				ConfigMapGenerator: []types.ConfigMapArgs{
					{Name: "cluster-vars", EnvSources: []string{".cluster-vars.env"}},
				},
			},
		),
	)
	owner := manifesttest.KustomizationFrom(
		"flux-system",
		"cluster-config",
		"./payload",
		kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "flux-system"},
	)
	owner.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "cluster-vars")
	testutil.WriteManifests(t, root, "entry/consumer.yaml", owner)
	platformOwner := manifesttest.KustomizationFrom(
		"flux-system",
		"platform",
		"./payload",
		kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "flux-system"},
	)
	platformOwner.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "cluster-vars")
	testutil.WriteManifests(t, root, "entry/platform.yaml", platformOwner)
	testutil.WriteManifests(
		t,
		root,
		"entry/independent.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"velero-restore",
			"./empty",
			kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "flux-system"},
		),
	)
	testutil.WriteFile(t, root, "empty/kustomization.yaml", manifesttest.Resources())
	testutil.WriteFile(t, root, "payload/kustomization.yaml", manifesttest.Resources("hello.yaml"))
	testutil.WriteManifests(t, root, "payload/hello.yaml", manifesttest.ConfigMap("", "hello", nil))
	runs, err := renderTreesForTest(
		t.Context(),
		t,
		[]Tree{
			{
				Path:     filepath.Join(root, "entry"),
				RepoRoot: root,
				ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
			},
		},
		Config{Concurrency: 2, CacheDir: t.TempDir()},
	)
	assert.Equal(t, err != nil, true)
	assert.FatalIf(t, len(runs) != 1, "entry failure lost result: %v", err)
	sourceID := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindOCIRepository,
		Namespace: "flux-system",
		Name:      "flux-system",
	}
	status, found := runs[0].store.GetStatus(sourceID)
	assert.Equal(t, found, true)
	assert.Equal(t, status.Status, store.StatusReady)
	artifact, ok := runs[0].store.GetArtifact(sourceID, store.ArtifactContent).(*store.SourceArtifact)
	assert.FatalIf(t, !ok || artifact.FS == nil, "ready alias has no published content")
	assert.Equal(t, (artifact.Provider == store.ProviderAlias), true)
	assert.Equal(t, artifact.Reads.Valid(), true)
	payload, readErr := fs.ReadFile(artifact.FS, "payload/hello.yaml")
	assert.NoError(t, readErr)
	assert.Equal(t, string(payload), manifesttest.YAML(manifesttest.ConfigMap("", "hello", nil)))
	assert.FatalIf(t, runs[0].entryBinding.Failure == nil, "entry lost the missing generator input failure")
	assert.Equal(
		t,
		runs[0].entryBinding.Failure.Error(),
		"kustomize build entry: loading KV pairs: env source files: [.cluster-vars.env]: resolve entry/.cluster-vars.env: stat entry/.cluster-vars.env: file does not exist",
	)
	consumer := testutil.KustomizationID("flux-system", "cluster-config")
	status, found = runs[0].store.GetStatus(consumer)
	assert.Equal(t, found, true)
	assert.Equal(t, status.Outcome(), store.OutcomeBlocked)
	assert.Equal(
		t,
		status.Message,
		"dependencies failed: ConfigMap/flux-system/cluster-vars: not found; supply a readable document",
	)
	platform := testutil.KustomizationID("flux-system", "platform")
	platformStatus, found := runs[0].store.GetStatus(platform)
	assert.Equal(t, found, true)
	assert.Equal(t, platformStatus.Outcome(), store.OutcomeBlocked)
	assert.Equal(t, platformStatus.Message, status.Message)
	missing := manifest.NamedResource{Kind: "ConfigMap", Namespace: "flux-system", Name: "cluster-vars"}
	assert.Diff(t, runs[0].Result.Blocked[consumer], []manifest.NamedResource{missing})
	assert.Diff(t, runs[0].Result.Blocked[platform], []manifest.NamedResource{missing})
	independentStatus, found := runs[0].store.GetStatus(testutil.KustomizationID("flux-system", "velero-restore"))
	assert.Equal(t, found, true)
	assert.Equal(t, independentStatus.Status, store.StatusReady)
}

func TestRenderTrees_BootstrapInferredRemote(t *testing.T) {
	t.Parallel()
	root, remote := testutil.TempDir(t), t.TempDir()
	remoteURL := "https://fixture.invalid/theshire.git"
	for _, path := range []string{root, remote} {
		testutil.WriteFile(t, path, "flux/kustomization.yaml", manifesttest.Resources("source.yaml", "consumer.yaml"))
		theshire := manifesttest.GitRepository("flux-system", "theshire", remoteURL)
		theshire.Spec.Reference = &sourcev1.GitRepositoryRef{Branch: "main"}
		testutil.WriteManifests(t, path, "flux/source.yaml", theshire)
		testutil.WriteManifests(
			t,
			path,
			"flux/consumer.yaml",
			manifesttest.KustomizationFrom(
				"flux-system",
				"cluster-apps",
				"./apps",
				manifesttest.GitSource("", "theshire"),
			),
		)
		testutil.WriteFile(t, path, "apps/kustomization.yaml", manifesttest.Resources("hello.yaml"))
		testutil.WriteManifests(
			t,
			path,
			"apps/hello.yaml",
			manifesttest.ConfigMap("", "hello", map[string]string{"value": "remote"}),
		)
		repository := testutil.GitInit(t, path)
		hash := testutil.GitCommitAll(
			t,
			repository,
			"source",
			&git.CommitOptions{Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"}},
		)
		assert.NoError(
			t,
			repository.Storer.SetReference(plumbing.NewHashReference(plumbing.NewBranchReferenceName("main"), hash)),
		)
		if path == root {
			_, err := repository.CreateRemote(&gitconfig.RemoteConfig{Name: "origin", URLs: []string{remoteURL}})
			assert.NoError(t, err)
		}
	}
	testutil.WriteManifests(
		t,
		root,
		"apps/hello.yaml",
		manifesttest.ConfigMap("", "hello", map[string]string{"value": "dirty"}),
	)
	runs, err := renderTreesForTest(
		t.Context(),
		t,
		[]Tree{
			{
				Path:     filepath.Join(root, "flux"),
				RepoRoot: root,
				ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
			},
		},
		Config{Concurrency: 2, CacheDir: t.TempDir()},
	)
	assert.NoError(t, err)
	assert.FatalIf(t, len(runs) != 1, "self source lost result: %v", err)
	owner := testutil.KustomizationID("flux-system", "cluster-apps")
	docs := outputByParent(runs[0].Result.Manifests)[owner]
	assert.FatalIf(t, len(docs) != 1, "self source lost output: %+v", runs[0].Result)
	assert.Equal(t, docs[0]["data"].(map[string]any)["value"], any("dirty"))
}

func TestRenderTrees_BootstrapDeclaredSourceChartAuthority(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, version string
		ref           sourcev1.GitRepositoryRef
		inputAlias    bool
	}{
		{name: "branch", ref: sourcev1.GitRepositoryRef{Branch: "main"}, version: "5.2.1", inputAlias: true},
		{name: "tag", ref: sourcev1.GitRepositoryRef{Tag: "production"}, version: "5.3.0"},
		{name: "tag before semver", ref: sourcev1.GitRepositoryRef{Tag: "production", SemVer: ">=6.0.0"}, version: "5.3.0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := testutil.TempDir(t)
			const remoteURL = "https://fixture.invalid/theshire.git"
			testutil.WriteFile(
				t,
				root,
				"flux/kustomization.yaml",
				manifesttest.Resources("source.yaml", "consumer.yaml"),
			)
			source := manifesttest.GitRepository("flux-system", "cluster-repository", remoteURL)
			source.Spec.Reference = &tc.ref
			testutil.WriteManifests(t, root, "flux/source.yaml", source)
			testutil.WriteManifests(
				t,
				root,
				"flux/consumer.yaml",
				manifesttest.KustomizationFrom(
					"flux-system",
					"cluster-apps",
					"./apps",
					manifesttest.GitSource("", "cluster-repository"),
				),
			)
			testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources("helmrelease.yaml"))

			repository := testutil.GitInit(t, root)
			options := &git.CommitOptions{Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"}}
			testutil.WriteFile(t, root, "apps/helmrelease.yaml", manifesttest.YAML(bootstrapRelease("5.3.0")))
			tag := testutil.GitCommitAll(t, repository, "production tag", options)
			assert.NoError(
				t,
				repository.Storer.SetReference(
					plumbing.NewHashReference(plumbing.NewTagReferenceName("production"), tag),
				),
			)
			testutil.WriteFile(t, root, "apps/helmrelease.yaml", manifesttest.YAML(bootstrapRelease("6.0.0")))
			semver := testutil.GitCommitAll(t, repository, "semver match", options)
			assert.NoError(
				t,
				repository.Storer.SetReference(
					plumbing.NewHashReference(plumbing.NewTagReferenceName("v6.0.0"), semver),
				),
			)
			assert.NoError(
				t,
				repository.Storer.SetReference(
					plumbing.NewHashReference(plumbing.NewBranchReferenceName("main"), semver),
				),
			)
			_, err := repository.CreateRemote(&gitconfig.RemoteConfig{Name: "origin", URLs: []string{remoteURL}})
			assert.NoError(t, err)
			testutil.WriteFile(t, root, "apps/helmrelease.yaml", manifesttest.YAML(bootstrapRelease("5.2.1")))
			runs, err := renderTreesForTest(t.Context(), t, []Tree{{
				Path: filepath.Join(root, "flux"), RepoRoot: root,
				ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
			}}, Config{Concurrency: 2, CacheDir: t.TempDir()})
			assert.NoError(t, err)
			assert.FatalIf(t, len(runs) != 1, "chart authority lost result: %v", err)
			sourceID := (&manifest.GitRepository{Namespace: "flux-system", Name: "cluster-repository"}).Named()
			material, ok := runs[0].store.GetArtifact(sourceID, store.ArtifactContent).(*store.SourceArtifact)
			assert.FatalIf(t, !ok || material.FS == nil, "entry source content is unpublished")
			assert.Equal(t, material.Provider == store.ProviderAlias, tc.inputAlias)
			owner := testutil.KustomizationID("flux-system", "cluster-apps")
			assert.Diff(t, outputByParent(runs[0].Result.Manifests)[owner], []map[string]any{
				manifesttest.Document(
					&helmv2.HelmRelease{
						Labels: map[string]string{
							"kustomize.toolkit.fluxcd.io/name":      "cluster-apps",
							"kustomize.toolkit.fluxcd.io/namespace": "flux-system",
						},
						Name:      "apache-musicindex",
						Namespace: "apache-musicindex",
						Spec: helmv2.HelmReleaseSpec{
							Chart: &helmv2.HelmChartTemplate{
								Spec: helmv2.HelmChartTemplateSpec{
									Chart: "app-template",
									SourceRef: &helmv2.CrossNamespaceObjectReference{
										Kind:      sourcev1.HelmRepositoryKind,
										Name:      "bjw-s",
										Namespace: "flux-system",
									},
									Version: tc.version,
								},
							},
							Suspend: true,
						},
					},
				),
			})
		})
	}
}

func bootstrapRelease(version string) *helmv2.HelmRelease {
	return &helmv2.HelmRelease{
		Name:      "apache-musicindex",
		Namespace: "apache-musicindex",
		Spec: helmv2.HelmReleaseSpec{
			Suspend: true,
			Chart: &helmv2.HelmChartTemplate{
				Spec: helmv2.HelmChartTemplateSpec{
					Chart:   "app-template",
					Version: version,
					SourceRef: &helmv2.CrossNamespaceObjectReference{
						Kind:      sourcev1.HelmRepositoryKind,
						Name:      "bjw-s",
						Namespace: "flux-system",
					},
				},
			},
		},
	}
}

func TestRenderTrees_BootstrapSyncChartAuthority(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		ref, version string
		inputAlias   bool
	}{
		{ref: "refs/tags/production", version: "5.3.0", inputAlias: false},
		{ref: "refs/heads/main", version: "5.2.1", inputAlias: true},
	} {
		t.Run(tc.ref, func(t *testing.T) {
			t.Parallel()
			root := testutil.TempDir(t)
			testutil.WriteFile(
				t,
				root,
				"flux/config/kustomization.yaml",
				manifesttest.Resources("sync.yaml", "consumer.yaml"),
			)
			testutil.WriteFile(
				t,
				root,
				"flux/config/sync.yaml",
				manifesttest.YAML(
					&fluxopv1.FluxInstance{
						Name:      "flux",
						Namespace: "flux-system",
						Spec: fluxopv1.FluxInstanceSpec{
							Sync: &fluxopv1.Sync{
								Name: "cluster-repository",
								Kind: sourcev1.GitRepositoryKind,
								URL:  "https://fixture.invalid/cluster.git",
								Ref:  tc.ref,
								Path: "flux/config",
							},
						},
					},
				),
			)
			testutil.WriteManifests(
				t,
				root,
				"flux/config/consumer.yaml",
				manifesttest.KustomizationFrom(
					"flux-system",
					"cluster-apps",
					"./apps",
					manifesttest.GitSource("", "cluster-repository"),
				),
			)
			testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources("helmrelease.yaml"))

			testutil.WriteFile(t, root, "apps/helmrelease.yaml", manifesttest.YAML(bootstrapRelease("5.2.1")))
			repository := testutil.GitInit(t, root)
			options := &git.CommitOptions{Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"}}
			checkout := testutil.GitCommitAll(t, repository, "checkout", options)
			testutil.WriteFile(t, root, "apps/helmrelease.yaml", manifesttest.YAML(bootstrapRelease("5.3.0")))
			selected := testutil.GitCommitAll(t, repository, "authored reference", options)
			assert.NoError(
				t,
				repository.Storer.SetReference(plumbing.NewHashReference(plumbing.ReferenceName(tc.ref), selected)),
			)
			assert.NoError(t, repository.Storer.SetReference(plumbing.NewHashReference(plumbing.HEAD, checkout)))
			testutil.WriteFile(t, root, "apps/helmrelease.yaml", manifesttest.YAML(bootstrapRelease("5.2.1")))
			_, err := repository.CreateRemote(
				&gitconfig.RemoteConfig{Name: "origin", URLs: []string{"https://fixture.invalid/cluster.git"}},
			)
			assert.NoError(t, err)
			for range 2 {
				runs, err := renderTreesForTest(t.Context(), t, []Tree{{
					Path: filepath.Join(root, "flux"), RepoRoot: root,
					ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
				}}, Config{Concurrency: 2, CacheDir: t.TempDir()})
				assert.NoError(t, err)
				assert.FatalIf(t, len(runs) != 1, "sync source lost result: %v", err)
				sourceID := manifest.NamedResource{
					Group: manifest.SourceDomain, Kind: manifest.KindGitRepository,
					Namespace: "flux-system", Name: "cluster-repository",
				}
				material, ok := runs[0].store.GetArtifact(sourceID, store.ArtifactContent).(*store.SourceArtifact)
				assert.FatalIf(t, !ok || material.FS == nil, "entry source content is unpublished")
				assert.Equal(t, (material.Provider == store.ProviderAlias), tc.inputAlias)
				body, err := fs.ReadFile(material.FS, "apps/helmrelease.yaml")
				assert.NoError(t, err)
				assert.Equal(t, string(body), manifesttest.YAML(bootstrapRelease(tc.version)))
				owner := testutil.KustomizationID("flux-system", "cluster-apps")
				assert.Diff(t, outputByParent(runs[0].Result.Manifests)[owner], []map[string]any{
					manifesttest.Document(
						&helmv2.HelmRelease{
							Labels: map[string]string{
								"kustomize.toolkit.fluxcd.io/name":      "cluster-apps",
								"kustomize.toolkit.fluxcd.io/namespace": "flux-system",
							},
							Name:      "apache-musicindex",
							Namespace: "apache-musicindex",
							Spec: helmv2.HelmReleaseSpec{
								Chart: &helmv2.HelmChartTemplate{
									Spec: helmv2.HelmChartTemplateSpec{
										Chart: "app-template",
										SourceRef: &helmv2.CrossNamespaceObjectReference{
											Kind:      sourcev1.HelmRepositoryKind,
											Name:      "bjw-s",
											Namespace: "flux-system",
										},
										Version: tc.version,
									},
								},
								Suspend: true,
							},
						},
					),
				})
			}
		})
	}
}

func TestRenderTrees_BootstrapAliasesExcludeUnrelatedGit(t *testing.T) {
	t.Parallel()
	root, remote := testutil.TempDir(t), t.TempDir()
	const remoteURL = "https://github.com/alex1989hu/kubelet-serving-cert-approver"
	options := &git.CommitOptions{Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"}}
	testutil.WriteFile(t, remote, "apps/kustomization.yaml", manifesttest.Resources("config.yaml"))
	testutil.WriteManifests(
		t,
		remote,
		"apps/config.yaml",
		manifesttest.ConfigMap("", "witness", map[string]string{"value": "upstream"}),
	)
	remoteRepo := testutil.GitInit(t, remote)
	testutil.GitCommitAll(t, remoteRepo, "upstream", options)
	server := file.NewTransport(file.Options{Loader: &includeRepository{repository: remoteRepo}})
	testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources("config.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"apps/config.yaml",
		manifesttest.ConfigMap("", "witness", map[string]string{"value": "checkout"}),
	)
	testutil.WriteFile(
		t,
		root,
		"flux/kustomization.yaml",
		manifesttest.Resources("remote.yaml", "upstream.yaml", "first.yaml", "second.yaml"),
	)
	testutil.WriteFile(
		t,
		root,
		"flux/remote.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository(
				"flux-system",
				"kubelet-serving-cert-approver",
				"https://github.com/alex1989hu/kubelet-serving-cert-approver",
			),
		),
	)
	for _, consumer := range []struct{ name, source string }{
		{"upstream", "kubelet-serving-cert-approver"},
		{"first", "alpha"},
		{"second", "beta"},
	} {
		testutil.WriteManifests(
			t,
			root,
			"flux/"+consumer.name+".yaml",
			manifesttest.KustomizationFrom(
				"flux-system",
				consumer.name,
				"./apps",
				manifesttest.GitSource("", consumer.source),
			),
		)
	}
	repository := testutil.GitInit(t, root)
	testutil.GitCommitAll(t, repository, "checkout", options)
	_, err := repository.CreateRemote(&gitconfig.RemoteConfig{
		Name: "origin", URLs: []string{"https://fixture.invalid/cluster.git"},
	})
	assert.NoError(t, err)
	runs, err := renderTreesForTest(t.Context(), t, []Tree{{
		Path: filepath.Join(root, "flux"), RepoRoot: root,
		ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
	}}, Config{Concurrency: 2, CacheDir: t.TempDir(), GitTransports: sourcegit.Transports{
		"https": func(ctx context.Context, req sourcegit.TransportRequest) (sourcegit.Connection, error) {
			if req.URL.String() != remoteURL {
				return nil, fmt.Errorf("unexpected git URL %q", req.URL)
			}
			return server.Connect(ctx, &transport.Request{
				URL: req.URL, Command: req.Command, Protocol: protocol.Version(req.Protocol),
			})
		},
	}})
	assert.NoError(t, err)
	assert.FatalIf(t, len(runs) != 1, "remote source lost result: %v", err)
	owner := testutil.KustomizationID("flux-system", "upstream")
	docs := outputByParent(runs[0].Result.Manifests)[owner]
	assert.FatalIf(t, len(docs) != 1, "remote source lost output: %v", docs)
	assert.Equal(t, docs[0]["data"].(map[string]any)["value"], any("upstream"))
	var warnings []manifest.Warning
	for i := range runs[0].Result.Warnings {
		warning := &runs[0].Result.Warnings[i]
		if warning.Category == manifest.WarnBootstrapAliases {
			warnings = append(warnings, *warning)
		}
	}
	assert.Diff(t, warnings, []manifest.Warning{
		{
			Category: manifest.WarnBootstrapAliases,
			Message:  "aliased multiple bootstrap sources to the working tree; cross-repo refs render against the wrong tree",
			Detail: []string{
				(&manifest.GitRepository{Namespace: "flux-system", Name: "alpha"}).Named().String(),
				(&manifest.GitRepository{Namespace: "flux-system", Name: "beta"}).Named().String(),
				root,
			},
			Count: 1,
		},
	})
}
