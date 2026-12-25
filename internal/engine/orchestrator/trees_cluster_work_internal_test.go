package orchestrator

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func clusterSourceQualifiedTrees(t *testing.T) []Tree {
	t.Helper()
	trees := make([]Tree, 0, 2)
	for _, cluster := range []manifest.ClusterID{"alpha", "omega"} {
		root := t.TempDir()
		for side := manifest.TreeBase; side <= manifest.TreeHead; side++ {
			name := string(cluster)
			if cluster == "alpha" {
				name += []string{"-old", "-new"}[side]
			}
			url := "https://fixture.invalid/" + string(cluster)
			owner := manifesttest.KustomizationFrom("apps", "owner", "./app", manifesttest.GitSource("", "self"))
			owner.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "settings")
			input := fstest.MapFS{
				"entry/kustomization.yaml": {
					Data: []byte(manifesttest.Resources("source.yaml", "owner.yaml", "settings.yaml")),
				},
				"entry/source.yaml": manifesttest.ManifestFile(manifesttest.GitRepository("apps", "self", url)),
				"entry/owner.yaml":  manifesttest.ManifestFile(owner),
				"entry/settings.yaml": manifesttest.ManifestFile(
					manifesttest.ConfigMap("apps", "settings", map[string]string{"NAME": name}),
				),
				"app/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
				"app/cm.yaml":            manifesttest.ManifestFile(manifesttest.ConfigMap("apps", "${NAME}", nil)),
			}
			trees = append(trees, Tree{
				ID:       manifest.TreeID{Cluster: cluster, Side: side},
				RepoRoot: root,
				Path:     filepath.Join(root, "entry"),
				SelfURLs: []string{url},
				Input: &store.SourceArtifact{
					Provider:  store.ProviderInput,
					LocalPath: root,
					LocalRoot: root,
					FS:        input,
				},
			})
		}
	}
	return trees
}

func fluxInstanceSyncTrees(t *testing.T) []Tree {
	t.Helper()
	const url = "https://fixture.invalid/entry"
	trees := make([]Tree, 0, 2)
	for side := manifest.TreeBase; side <= manifest.TreeHead; side++ {
		root := t.TempDir()
		testutil.WriteFile(
			t,
			root,
			"entry/source.yaml",
			manifesttest.YAML(
				manifesttest.GitRepository("apps", "self", "https://fixture.invalid/entry"),
			),
		)
		generator := testutil.HelmRelease(
			"generator",
			"apps",
			"charts/bootstrap",
			manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "self", Namespace: "apps"},
		)
		generator.Spec.Interval.Duration = 0
		testutil.WriteManifests(t, root, "entry/generator.yaml", generator)
		testutil.WriteFile(t, root, "charts/bootstrap/Chart.yaml", manifesttest.ChartMetadata("bootstrap", "1.0.0"))
		application := manifesttest.YAML(
			&fluxopv1.FluxInstance{
				Name:      "flux",
				Namespace: "apps",
				Spec: fluxopv1.FluxInstanceSpec{
					Sync: &fluxopv1.Sync{
						Name: "self",
						Kind: sourcev1.GitRepositoryKind,
						URL:  "https://fixture.invalid/entry",
						Ref:  "refs/heads/main",
						Path: "./entry",
					},
				},
			},
		)
		testutil.WriteFile(
			t,
			root,
			"charts/bootstrap/templates/application.yaml",
			"{{ print "+fmt.Sprintf("%q", application)+" }}",
		)
		workload := manifesttest.KustomizationFrom("apps", "workload", "./workload", manifesttest.GitSource("", "self"))
		workload.Spec.Interval.Duration = time.Duration(side+1) * time.Hour
		testutil.WriteManifests(t, root, "entry/workload.yaml", workload)
		testutil.WriteFile(t, root, "workload/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(t, root, "workload/cm.yaml", manifesttest.ConfigMap("apps", "unchanged", nil))
		trees = append(trees, Tree{
			ID:       manifest.TreeID{Cluster: ".", Side: side},
			RepoRoot: root,
			Path:     filepath.Join(root, "entry"),
			SelfURLs: []string{url},
		})
	}
	return trees
}

func clusterDiffForTest(t *testing.T, pair []Rendered) []byte {
	t.Helper()
	projectedResults0, projectionErrors0 := Select(
		pair,
		errors.Join(pair[0].Err, pair[1].Err),
		[]manifest.NamedResource{testutil.KustomizationID("", "")},
		nil,
	)
	selected, err, _ := projectedResults0, projectionErrors0.Selected, projectionErrors0.Remaining
	assert.NoError(t, err)
	comparison1, preparationErr1 := diff.Compare([]diff.Group{{Orig: diff.Snapshot{
		Subjects: selected[0].Subjects, Manifests: selected[0].Manifests,
		Unavailable: selected[0].Unavailable, Bindings: selected[0].Bindings,
	}, Current: diff.Snapshot{
		Subjects: selected[1].Subjects, Manifests: selected[1].Manifests,
		Unavailable: selected[1].Unavailable, Bindings: selected[1].Bindings,
	}, SelectedErr: nil}}, diff.Options{Format: diff.FormatJSON})
	var comparisonOutput1 bytes.Buffer
	writeErr1 := comparison1.Write(&comparisonOutput1, nil)
	body, warnings, suppressed, err := comparisonOutput1.Bytes(), comparison1.Groups[0].Warnings, comparison1.Groups[0].Suppressed, errors.Join(
		preparationErr1,
		writeErr1,
	)
	assert.NoError(t, err)
	assert.Equal(t, len(warnings), 0)
	assert.Equal(t, len(suppressed), 0)
	return body
}

func TestRenderTrees_ClusterSourceQualifiedChanges(t *testing.T) {
	t.Parallel()
	trees := clusterSourceQualifiedTrees(t)
	slices.Reverse(trees)
	runs, err := renderTreesForTest(t.Context(), t, trees, Config{RecordWork: true, Concurrency: 2})
	assert.NoError(t, err)
	assert.Equal(t, len(runs), 4)
	owner := testutil.KustomizationID("apps", "owner")
	source := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "self",
	}
	var unchangedBuilds manifest.WorkCounts
	for _, run := range runs {
		assert.NoError(t, run.Err)
		declaration, ok := run.store.Get[*manifest.GitRepository](source)
		if !ok {
			t.Fatalf("cluster %s lost its source", run.ID.Cluster)
		}
		assert.Equal(t, declaration.URL, "https://fixture.invalid/"+string(run.ID.Cluster))
		if run.ID.Cluster == "alpha" {
			documents := outputByParent(run.Result.Manifests)[owner]
			assert.Equal(t, len(documents), 1)
			assert.Equal(
				t,
				documents[0]["metadata"].(map[string]any)["name"],
				any([]string{"alpha-old", "alpha-new"}[run.ID.Side]),
			)
			assert.Equal(
				t,
				workCounts(run.Result.Work, owner, manifest.WorkSubstitution),
				manifest.WorkCounts{Attempts: 1, Completed: 1},
			)
		} else {
			assert.Equal(t, len(outputByParent(run.Result.Manifests)[owner]), 0)
			assert.Equal(t, workCounts(run.Result.Work, owner, manifest.WorkKustomize), manifest.WorkCounts{})
			unchangedBuilds.Add(new(workCounts(run.Result.Work, manifest.NamedResource{}, manifest.WorkKustomize)))
			assert.Equal(
				t,
				workCounts(run.Result.Work, manifest.NamedResource{}, manifest.WorkSubstitution),
				manifest.WorkCounts{},
			)
			assert.Equal(
				t,
				workCounts(run.Result.Work, manifest.NamedResource{}, manifest.WorkHelm),
				manifest.WorkCounts{},
			)
		}
		for recordIndex := range run.Result.Work {
			record := run.Result.Work[recordIndex]
			assert.Equal(t, record.Key.Tree, run.ID)
			if record.Key.Owner == owner && record.Key.Phase == manifest.WorkKustomize {
				assert.Equal(t, record.Key.Source, source)
			}
		}
	}
	assert.Equal(t, unchangedBuilds, manifest.WorkCounts{})
	for i := 0; i < len(runs); i += 2 {
		pair := runs[i : i+2]
		full := make([]Rendered, 2)
		for side := range full {
			tree := trees[slices.IndexFunc(trees, func(tree Tree) bool { return tree.ID == pair[side].ID })]
			isolated, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{RecordWork: true, Concurrency: 2})
			assert.NoError(t, err)
			assert.Equal(t, len(isolated), 1)
			full[side] = isolated[0]
		}
		assert.Equal(t, string(clusterDiffForTest(t, pair)), string(clusterDiffForTest(t, full)))
	}
}

func TestRenderTrees_ChangedOnlyEffectiveChartReach(t *testing.T) {
	t.Parallel()
	const (
		url         = "https://fixture.invalid/repo"
		releasePath = "app/release.yaml"
		prodCluster = "clusters/prod"
		testCluster = "clusters/test"
	)
	chartFixture := newGeneratedChartFixture(t)
	chartURL := chartFixture.server(t).server.URL
	apps := manifesttest.KustomizationFrom("flux-system", "apps", "./apps", manifesttest.GitSource("", "cluster"))
	apps.Spec.Patches = []fluxpatch.Patch{
		{
			Target: &fluxpatch.Selector{Kind: kustomizev1.KustomizationKind, Name: "app"},
			Patch: manifesttest.YAML(
				[]fluxpatch.JSON6902{
					{
						Op:   "add",
						Path: "/spec/postBuild",
						Value: manifesttest.JSON(
							kustomizev1.PostBuild{Substitute: map[string]string{"SUFFIX": "effective"}},
						),
					},
				},
			),
		},
	}
	owner := manifesttest.KustomizationFrom("flux-system", "app", "./app", manifesttest.GitSource("", "cluster"))
	owner.Spec.TargetNamespace = "apps"
	release := testutil.HelmRelease(
		"app",
		"",
		"demo",
		manifest.NamedResource{Kind: sourcev1.HelmRepositoryKind, Name: "charts", Namespace: "flux-system"},
	)
	release.Spec.Interval.Duration = time.Hour
	release.Spec.Values = manifesttest.JSON(map[string]string{"payload": "before-${SUFFIX}"})
	unrelatedRelease := testutil.HelmRelease(
		"unrelated",
		"apps",
		"demo",
		manifest.NamedResource{Kind: sourcev1.HelmRepositoryKind, Name: "charts", Namespace: "flux-system"},
	)
	unrelatedRelease.Spec.Interval.Duration = time.Hour
	unrelatedRelease.Spec.Values = manifesttest.JSON(map[string]string{"payload": "same"})
	files := map[string]string{
		"clusters/test/kustomization.yaml": manifesttest.Resources("source.yaml", "charts.yaml", "apps.yaml"),
		"clusters/test/apps.yaml":          manifesttest.YAML(apps),
		"apps/kustomization.yaml":          manifesttest.Resources("app.yaml", "unrelated.yaml"),
		"clusters/test/source.yaml": manifesttest.YAML(
			&fluxopv1.FluxInstance{
				Name:      "flux",
				Namespace: "flux-system",
				Spec: fluxopv1.FluxInstanceSpec{
					Sync: &fluxopv1.Sync{
						Name: "cluster",
						Kind: sourcev1.GitRepositoryKind,
						URL:  "https://fixture.invalid/repo",
						Ref:  "refs/heads/main",
						Path: "./clusters/test",
					},
				},
			},
		),
		"apps/app.yaml": manifesttest.YAML(owner),
		"apps/unrelated.yaml": manifesttest.YAML(
			manifesttest.KustomizationFrom(
				"flux-system",
				"unrelated",
				"./unrelated",
				manifesttest.GitSource("", "cluster"),
			),
		),
		"clusters/prod/kustomization.yaml": manifesttest.Resources("source.yaml"),
		releasePath:                        manifesttest.YAML(release),
		"clusters/test/charts.yaml": manifesttest.YAML(
			&sourcev1.HelmRepository{
				Name:      "charts",
				Namespace: "flux-system",
				Spec:      sourcev1.HelmRepositorySpec{URL: chartURL, Interval: metav1.Duration{Duration: time.Hour}},
			},
		),
		"unrelated/release.yaml": manifesttest.YAML(unrelatedRelease),
	}
	files["clusters/prod/source.yaml"] = strings.Replace(
		files["clusters/test/source.yaml"], "./clusters/test", "./clusters/prod", 1,
	)
	roots := [2]string{testutil.WriteTree(t, files), ""}
	changed := []string{releasePath}
	files[releasePath] = strings.Replace(files[releasePath], "before-", "after-", 1)
	roots[1] = testutil.WriteTree(t, files)
	inputs := [2]*store.SourceArtifact{testDirectoryInput(t, roots[0]), testDirectoryInput(t, roots[1])}
	changes := detectChanges(t, changed, changed)
	trees := make([]Tree, 2)
	for side, root := range roots {
		trees[side] = Tree{
			ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)}, RepoRoot: root,
			Path: root, SelfURLs: []string{url},
			Input: inputs[side], BaseInput: inputs[1-side], ExternalChanges: changes,
		}
	}
	runs, err := renderTreesForTest(t.Context(), t, trees, Config{
		CacheDir: t.TempDir(), RecordWork: true, Concurrency: 2, Selection: selection.Request{Changed: true},
	})
	assert.NoError(t, err)
	assert.FatalIf(t, len(runs) != 4, "got %d runs, want two sides per cluster", len(runs))
	app := testutil.HelmReleaseID("apps", "app")
	unrelated := testutil.HelmReleaseID("apps", "unrelated")
	unrelatedOwner := testutil.KustomizationID("flux-system", "unrelated")
	for _, run := range runs {
		t.Run(fmt.Sprintf("%s/%d", run.ID.Cluster, run.ID.Side), func(t *testing.T) {
			t.Parallel()
			assert.NoError(t, run.Err)
			admissions := witnessWork(run.Result.Work, manifest.WorkAdmission)
			helm := witnessWork(run.Result.Work, manifest.WorkHelm)
			kustomize := witnessWork(run.Result.Work, manifest.WorkKustomize)
			assert.Equal(t, admissions[unrelated], uint64(0))
			assert.Equal(t, workCounts(run.Result.Work, unrelated, manifest.WorkPreparation).Attempts, uint64(0))
			assert.Equal(t, workCounts(run.Result.Work, unrelatedOwner, manifest.WorkPreparation).Attempts, uint64(0))
			assert.ErrorIf(t, len(run.Result.Warnings) != 0, "unexpected warnings: %+v", run.Result.Warnings)
			if run.ID.Cluster == prodCluster {
				assert.Equal(t, len(helm), 0)
				assert.Equal(t, len(kustomize), 0)
				return
			}
			assert.Equal(t, run.ID.Cluster, manifest.ClusterID(testCluster))
			assert.Equal(t, admissions[app], uint64(1))
			assert.Diff(t, helm, map[manifest.NamedResource]uint64{app: 1})
			assert.Diff(t, kustomize, map[manifest.NamedResource]uint64{
				testutil.KustomizationID("flux-system", "app"):  1,
				testutil.KustomizationID("flux-system", "apps"): 1,
			})
			docs := outputByParent(run.Result.Manifests)[app]
			assert.FatalIf(t, len(docs) != 1, "got %d app documents, want 1", len(docs))
			payload := []string{"before-effective", "after-effective"}[run.ID.Side]
			assert.Diff(t, docs[0]["data"], map[string]any{"payload": payload})
		})
	}
}

func clusterUnavailableTrees(t *testing.T, failedSide manifest.TreeSide) []Tree {
	t.Helper()
	trees := make([]Tree, 0, 6)
	for _, cluster := range []manifest.ClusterID{"broken", "empty", "healthy"} {
		for side := manifest.TreeBase; side <= manifest.TreeHead; side++ {
			root := t.TempDir()
			testutil.WriteFile(t, root, "entry/kustomization.yaml", manifesttest.Resources("owner.yaml"))
			testutil.WriteManifests(t, root, "entry/owner.yaml", manifesttest.Kustomization("apps", "owner", "./app"))
			builder := manifesttest.Resources("cm.yaml")
			if cluster == "broken" && side == failedSide {
				builder = manifesttest.Resources("missing.yaml")
			}
			if cluster == "empty" && side == failedSide {
				builder = manifesttest.Resources()
			}
			testutil.WriteFile(t, root, "app/kustomization.yaml", builder)
			testutil.WriteManifests(
				t,
				root,
				"app/cm.yaml",
				manifesttest.ConfigMap("apps", "output", map[string]string{"value": fmt.Sprintf("%d", side)}),
			)
			trees = append(trees, Tree{
				ID:       manifest.TreeID{Cluster: cluster, Side: side},
				RepoRoot: root,
				Path:     filepath.Join(root, "entry"),
			})
		}
	}
	return trees
}

func TestRenderTrees_ClusterUnavailableAndEmpty(t *testing.T) {
	t.Parallel()
	for _, failedSide := range []manifest.TreeSide{manifest.TreeBase, manifest.TreeHead} {
		t.Run(fmt.Sprintf("failed_side_%d", failedSide), func(t *testing.T) {
			t.Parallel()
			trees := clusterUnavailableTrees(t, failedSide)
			runs, err := renderTreesForTest(t.Context(), t, trees, Config{RecordWork: true, Concurrency: 2})
			if !errors.Is(err, manifest.ErrFlux) || len(runs) != 6 {
				t.Fatalf("lost failed cluster: runs=%+v error=%v", runs, err)
			}
			for i := 0; i < len(runs); i += 2 {
				assertClusterUnavailablePair(t, runs[i:i+2], failedSide)
			}
		})
	}
}

func TestRenderTrees_FluxInstanceSyncOnlyChange(t *testing.T) {
	t.Parallel()
	trees := fluxInstanceSyncTrees(t)
	producer := testutil.HelmReleaseID("apps", "generator")
	instance := manifest.NamedResource{
		Group:     manifest.FluxOperatorDomain,
		Kind:      fluxopv1.FluxInstanceKind,
		Namespace: "apps",
		Name:      "flux",
	}
	full := make([]Rendered, 2)
	for side, tree := range trees {
		isolated, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{RecordWork: true, Concurrency: 2})
		assert.NoError(t, err)
		assert.Equal(t, len(isolated), 1)
		full[side] = isolated[0]
	}
	var first []byte
	for repeat := range 2 {
		runs, err := renderTreesForTest(t.Context(), t, trees, Config{RecordWork: true, Concurrency: 2})
		assert.NoError(t, err)
		assert.Equal(t, len(runs), 2)
		var templates manifest.WorkCounts
		for side, run := range runs {
			assert.NoError(t, run.Err)
			assert.Equal(t, run.entryBinding.Producer, testutil.KustomizationID("apps", "self"))
			assert.Equal(t, slices.ContainsFunc(run.store.Productions(run.entryBinding.Producer, run.index),
				func(production manifest.Production) bool { return production.Declaration == instance }), true)
			assert.Equal(t, run.store.EmissionOwner(instance), producer)
			documents := outputByParent(run.Result.Manifests)[run.entryBinding.Producer]
			found := false
			for _, document := range documents {
				if document["kind"] == "Kustomization" && document["metadata"].(map[string]any)["name"] == "workload" {
					found = true
					assert.Equal(
						t,
						document["spec"].(map[string]any)["interval"],
						any((time.Duration(side+1) * time.Hour).String()),
					)
				}
			}
			assert.Equal(t, found, true)
			templates.Add(new(workCounts(run.Result.Work, producer, manifest.WorkHelm)))
			for recordIndex := range run.Result.Work {
				record := run.Result.Work[recordIndex]
				assert.Equal(t, record.Key.Tree, run.ID)
			}
		}
		assert.Equal(t, templates, manifest.WorkCounts{Attempts: 1, Completed: 1})
		body := clusterDiffForTest(t, runs)
		assert.Equal(t, string(body), string(clusterDiffForTest(t, full)))
		if repeat == 0 {
			first = body
		} else {
			assert.Equal(t, string(body), string(first))
		}
	}
}

func sharedClusterTrees(t *testing.T) []Tree {
	t.Helper()
	const selfURL = "https://fixture.invalid/three-clusters"
	app, other := testutil.KustomizationID("apps", "app"), testutil.KustomizationID("apps", "other")
	trees := make([]Tree, 0, 6)
	for side := manifest.TreeBase; side <= manifest.TreeHead; side++ {
		root := t.TempDir()
		testutil.WriteFile(
			t,
			root,
			"source.yaml",
			manifesttest.YAML(
				manifesttest.GitRepository("apps", "cluster", "https://fixture.invalid/three-clusters"),
			),
		)
		testutil.WriteFile(t, root, "shared/app/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"shared/app/cm.yaml",
			manifesttest.ConfigMap(
				"apps",
				"app-output",
				map[string]string{"cluster": "${CLUSTER}", "value": []string{"before", "after"}[side]},
			),
		)
		testutil.WriteFile(t, root, "private/app/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"private/app/cm.yaml",
			manifesttest.ConfigMap("apps", "other-output", map[string]string{"value": "unchanged"}),
		)
		for _, cluster := range []manifest.ClusterID{"alpha", "omega", "third"} {
			name, path := app.Name, "shared/app"
			if cluster == "third" {
				name, path = other.Name, "private/app"
			}
			testutil.WriteFile(
				t,
				root,
				string(cluster)+"/kustomization.yaml",
				manifesttest.Resources("app.yaml", "../source.yaml"),
			)
			owner := manifesttest.KustomizationFrom("apps", name, "./"+path, manifesttest.GitSource("", "cluster"))
			owner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"CLUSTER": string(cluster)}}
			testutil.WriteManifests(t, root, string(cluster)+"/app.yaml", owner)
			trees = append(trees, Tree{
				ID:       manifest.TreeID{Cluster: cluster, Side: side},
				RepoRoot: root,
				Path:     filepath.Join(root, string(cluster)),
				SelfURLs: []string{selfURL},
			})
		}
	}
	return trees
}

func assertClusterUnavailablePair(t *testing.T, pair []Rendered, failedSide manifest.TreeSide) {
	t.Helper()
	owner := testutil.KustomizationID("apps", "owner")
	projectedResults1, projectionErrors1 := Select(
		pair,
		errors.Join(pair[0].Err, pair[1].Err),
		[]manifest.NamedResource{owner},
		nil,
	)
	selected, selectErr, _ := projectedResults1, projectionErrors1.Selected, projectionErrors1.Remaining
	for side, run := range pair {
		assert.Equal(t, run.Absent, false)
		if run.Orchestrator == nil || run.Result == nil {
			t.Fatalf("present side lost its execution: %+v", run)
		}
		failed := run.ID.Cluster == "broken" && run.ID.Side == failedSide
		assert.Equal(t, run.Err != nil, failed)
		assert.Equal(t, len(selected[side].Unavailable) != 0, failed)
		want := manifest.WorkCounts{Attempts: 1, Completed: 1}
		if failed {
			want.Completed, want.Failures = 0, 1
		}
		assert.Equal(t, workCounts(run.Result.Work, owner, manifest.WorkKustomize), want)
		if run.ID.Cluster == "empty" && run.ID.Side == failedSide {
			assert.Equal(t, len(outputByParent(run.Result.Manifests)[owner]), 0)
		}
		for recordIndex := range run.Result.Work {
			record := run.Result.Work[recordIndex]
			assert.Equal(t, record.Key.Tree, run.ID)
		}
	}
	assert.Equal(t, selectErr != nil, pair[0].ID.Cluster == "broken")
	comparison2, preparationErr2 := diff.Compare([]diff.Group{{Orig: diff.Snapshot{
		Subjects: selected[0].Subjects, Manifests: selected[0].Manifests,
		Unavailable: selected[0].Unavailable, Bindings: selected[0].Bindings,
	}, Current: diff.Snapshot{
		Subjects: selected[1].Subjects, Manifests: selected[1].Manifests,
		Unavailable: selected[1].Unavailable, Bindings: selected[1].Bindings,
	}, SelectedErr: nil}}, diff.Options{Format: diff.FormatJSON})
	var comparisonOutput2 bytes.Buffer
	writeErr2 := comparison2.Write(&comparisonOutput2, nil)
	body, warnings, suppressed, compareErr := comparisonOutput2.Bytes(), comparison2.Groups[0].Warnings, comparison2.Groups[0].Suppressed, errors.Join(
		preparationErr2,
		writeErr2,
	)
	assert.NoError(t, compareErr)
	assert.Equal(t, len(warnings), 0)
	var report struct {
		Changes []diff.Change `json:"changes"`
	}
	assert.NoError(t, json.Unmarshal(body, &report))
	if pair[0].ID.Cluster == "broken" {
		assert.Equal(t, len(report.Changes), 0)
		assert.Equal(t, len(suppressed) > 0, true)
		return
	}
	assert.Equal(t, len(report.Changes), 1)
	assert.Equal(t, len(suppressed), 0)
	if pair[0].ID.Cluster == "empty" {
		status := "removed"
		if failedSide == manifest.TreeBase {
			status = "added"
		}
		assert.Equal(t, strings.Contains(string(body), `"status": "`+status+`"`), true)
	}
}

func assertSharedClusterWork(t *testing.T, run Rendered, raw map[string]manifest.WorkCounts) {
	t.Helper()
	app, other := testutil.KustomizationID("apps", "app"), testutil.KustomizationID("apps", "other")
	source := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "cluster",
	}
	assert.Equal(t, len(run.Result.Warnings), 0)
	var support manifest.WorkCounts
	for recordIndex := range run.Result.Work {
		record := run.Result.Work[recordIndex]
		assert.Equal(t, record.Key.Tree, run.ID)
		assert.Equal(t, record.Counts.RemoteTransfers, uint64(0))
		if record.Key.Phase != manifest.WorkKustomize {
			continue
		}
		if record.Key.Owner == (manifest.NamedResource{}) || record.Key.Owner.ReportHidden() {
			support.Add(&record.Counts)
		}
		if record.Key.Owner == app {
			assert.Equal(t, record.Key.Source, source)
			assert.Equal(t, record.Key.Input != "", true)
			counts := raw[record.Key.Input]
			counts.Add(&record.Counts)
			raw[record.Key.Input] = counts
		}
	}
	assert.Equal(t, support, manifest.WorkCounts{})
	assert.Equal(t, workCounts(run.Result.Work, other, manifest.WorkKustomize), manifest.WorkCounts{})
	assert.Equal(t, workCounts(run.Result.Work, manifest.NamedResource{}, manifest.WorkHelm), manifest.WorkCounts{})
	assert.Equal(
		t,
		workCounts(run.Result.Work, manifest.NamedResource{}, manifest.WorkEvaluation),
		manifest.WorkCounts{},
	)
	if run.ID.Cluster == "third" {
		assert.Equal(t, workCounts(run.Result.Work, app, manifest.WorkKustomize), manifest.WorkCounts{})
		assert.Equal(
			t,
			workCounts(run.Result.Work, manifest.NamedResource{}, manifest.WorkSubstitution),
			manifest.WorkCounts{},
		)
		return
	}
	docs := visibleWitnessOutput(run.Result)[app]
	assert.Equal(t, len(docs), 1)
	assert.Diff(t, docs[0]["data"], map[string]any{
		"cluster": string(run.ID.Cluster),
		"value":   []string{"before", "after"}[run.ID.Side],
	})
	assert.Equal(
		t,
		workCounts(run.Result.Work, app, manifest.WorkSubstitution),
		manifest.WorkCounts{Attempts: 1, Completed: 1},
	)
}
