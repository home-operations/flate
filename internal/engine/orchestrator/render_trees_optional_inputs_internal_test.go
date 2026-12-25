package orchestrator

import (
	"encoding/json"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/baseline"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/networktest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_OptionalInputRoutes(t *testing.T) {
	t.Parallel()
	for _, route := range []string{"directory_0300", "committed_0301"} {
		t.Run(route, func(t *testing.T) {
			t.Parallel()
			testRenderTreesOptionalInputRoutesCase(t, &route)
		},
		)
	}
}

func testRenderTreesOptionalInputRoutesCase(t *testing.T, testCaseInput *string,
) {
	t.Helper()

	before, after := t.TempDir(), t.TempDir()
	for _, root := range []string{before, after} {
		testutil.WriteFile(
			t,
			root,
			"flux/cluster.yaml",
			manifesttest.YAML(
				manifesttest.GitRepository("flux-system", "cluster", "https://example.test/cluster.git"),
			),
		)
		appOwner := manifesttest.KustomizationFrom(
			"flux-system",
			"app",
			"./apps/app",
			manifesttest.GitSource("", "cluster"),
		)
		appOwner.Spec.PostBuild = &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "ConfigMap", Name: "optional", Optional: true}},
		}
		testutil.WriteManifests(t, root, "flux/app.yaml", appOwner)
		stableOwner := manifesttest.KustomizationFrom(
			"flux-system",
			"stable",
			"./apps/stable",
			manifesttest.GitSource("", "cluster"),
		)
		stableOwner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "app"}}
		testutil.WriteManifests(t, root, "flux/stable.yaml", stableOwner)
		for _, name := range []string{"app", "stable"} {
			testutil.WriteFile(t, root, "apps/"+name+"/kustomization.yaml", manifesttest.Resources("output.yaml"))
			testutil.WriteManifests(
				t,
				root,
				"apps/"+name+"/output.yaml",
				manifesttest.ConfigMap("flux-system", name, map[string]string{"value": "${VALUE:=old}"}),
			)
		}
	}
	owner := cachetest.New(t, "", sourcecache.New)
	var base string
	var repo *git.Repository
	options := &git.CommitOptions{
		Author: &object.Signature{Name: "test", Email: "test@example.test", When: time.Unix(0, 0)},
	}
	if (*testCaseInput) == "committed_0301" {
		repo = testutil.GitInit(t, after)
		base = testutil.GitCommitAll(t, repo, "base", options).String()
	}
	testutil.WriteManifests(
		t,
		after,
		"flux/optional.yaml",
		manifesttest.ConfigMap("flux-system", "optional", map[string]string{"VALUE": "new"}),
	)
	var inputs *baseline.Result
	var err error
	if repo != nil {
		testutil.GitCommitAll(t, repo, "optional input appears", options)
		inputs, err = baseline.AutoResolve(
			t.Context(),
			baseline.Config{Network: networktest.New(t), Path: after, Base: base, Cache: owner},
		)
	} else {
		inputs, err = baseline.ResolvePaths(t.Context(), after, before)
	}
	assert.NoError(t, err)
	assert.FatalIf(
		t,
		repo != nil && inputs.Changes == nil,
		"%v",
		"committed resolver returned no change set",
	)
	app := testutil.KustomizationID("flux-system", "app")
	stable := testutil.KustomizationID("flux-system", "stable")
	cluster := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "flux-system",
		Name:      "cluster",
	}
	fullApp := make([][]map[string]any, 2)
	for side, input := range []*store.SourceArtifact{inputs.BaseInput, inputs.Source} {
		renderedSingleton1, err := renderTreesForTest(t.Context(), t,
			[]Tree{
				{
					Path:     input.LocalPath,
					RepoRoot: input.LocalPath,
					Input:    input,
					SelfURLs: []string{"https://example.test/cluster.git"},
					ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
				},
			},
			Config{Cache: owner, Concurrency: 2},
		)
		assert.FatalIf(t, len(renderedSingleton1) != 1, "missing render: %v", err)
		result := renderedSingleton1[0].Result
		assert.NoError(t, err)
		fullApp[side] = outputByParent(result.Manifests)[app]
		assert.FatalIf(t, len(fullApp[side]) != 1,
			"side %d full app documents = %d", side, len(fullApp[side]))

		want := "${VALUE:=old}"
		if side == 1 {
			want = "new"
		}
		assert.Diff(t, fullApp[side][0]["data"], map[string]any{"value": want})
	}
	testRenderTreesOptionalInputRoutesCaseTail(
		t,
		&testRenderTreesOptionalInputRoutesCaseTailInputs{
			owner:   &owner,
			inputs:  &inputs,
			app:     &app,
			cluster: &cluster,
			stable:  &stable,
			fullApp: &fullApp,
		},
	)
}

func testRenderTreesOptionalInputRoutesCaseTail(
	t *testing.T,
	tailCaseInput *testRenderTreesOptionalInputRoutesCaseTailInputs,
) {
	t.Helper()
	cfg := treeConfig{
		Cache:           (*tailCaseInput.owner),
		Concurrency:     2,
		BaseInput:       (*tailCaseInput.inputs).BaseInput,
		Input:           (*tailCaseInput.inputs).Source,
		ExternalChanges: (*tailCaseInput.inputs).Changes,
	}
	baseTree := Tree{
		RepoRoot: (*tailCaseInput.inputs).BaseInput.LocalPath,
		Path:     (*tailCaseInput.inputs).BaseScanPath,
		SelfURLs: []string{"https://example.test/cluster.git"},
	}
	headTree := Tree{
		RepoRoot: (*tailCaseInput.inputs).Source.LocalPath,
		Path:     (*tailCaseInput.inputs).ScanPath,
		SelfURLs: []string{"https://example.test/cluster.git"},
	}
	var first [2][]byte
	for run := range 2 {
		renderedTrees2, err := renderTreesForTest(t.Context(), t,
			[]Tree{
				{
					RepoRoot:        baseTree.RepoRoot,
					Path:            baseTree.Path,
					SelfURLs:        baseTree.SelfURLs,
					ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
					Input:           cfg.BaseInput,
					BaseInput:       cfg.Input,
					ExternalChanges: cfg.ExternalChanges,
				},
				{
					RepoRoot:        headTree.RepoRoot,
					Path:            headTree.Path,
					SelfURLs:        headTree.SelfURLs,
					ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
					Input:           cfg.Input,
					BaseInput:       cfg.BaseInput,
					ExternalChanges: cfg.ExternalChanges,
				},
			},
			cfg.Config,
		)
		base, head := renderedTrees2[0], renderedTrees2[1]
		assert.NoError(t, err)
		for side, rendered := range []Rendered{base, head} {
			assert.FatalIf(
				t,
				rendered.Result == nil || rendered.Orchestrator == nil,
				"side %d missing render result",
				side,
			)
			for _, id := range []manifest.NamedResource{(*tailCaseInput.app), (*tailCaseInput.cluster)} {
				info, _ := rendered.store.GetStatus(id)
				assert.ErrorIf(
					t,
					info.Outcome() != store.OutcomePassed,
					"side %d required %s was not reconciled: %+v",
					side,
					id,
					info,
				)
			}
			ordering, dispatched := rendered.store.GetStatus((*tailCaseInput.stable))
			assert.Equal(t, dispatched, true)
			assert.Equal(t, ordering.Outcome(), store.OutcomePassed)
			byParent := outputByParent(rendered.Result.Manifests)
			assert.Equal(t, len(byParent[(*tailCaseInput.stable)]), 0)
			assert.Diff(t, byParent[(*tailCaseInput.app)], (*tailCaseInput.fullApp)[side])
			type producerBatch struct {
				Parent    manifest.NamedResource `json:"Parent"`
				Documents []map[string]any       `json:"Documents"`
			}
			var batches []producerBatch
			for _, batch := range rendered.Result.Manifests {
				var parent manifest.NamedResource
				if batch.Parent != nil {
					parent = batch.Parent.Named()
				}
				batches = append(batches, producerBatch{parent, batch.Documents})
			}
			body, err := json.Marshal(batches)
			assert.NoError(t, err)
			if run == 0 {
				first[side] = body
			} else {
				assert.Equal(t, string(body), string(first[side]))
			}
		}
	}
}

type testRenderTreesOptionalInputRoutesCaseTailInputs struct {
	owner **sourcecache.
		Cache

	inputs **baseline.
		Result

	app *manifest.
		NamedResource

	cluster *manifest.
		NamedResource

	stable *manifest.
		NamedResource

	fullApp *[][]map[string]any
}
