package orchestrator

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/kustomize/api/types"

	corev1 "k8s.io/api/core/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/selection"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_FrameHistoryDiffSides(t *testing.T) {
	t.Parallel()
	roots := frameHistoryDiffRoots(t)
	testFrameHistoryDiffSides(t, roots)
}

func testFrameHistoryDiffSides(t *testing.T, roots [2]string) {
	t.Helper()
	for _, direction := range []struct {
		name   string
		roots  [2]string
		status diff.ChangeStatus
	}{
		{"forward", roots, diff.StatusRemoved},
		{"reverse", [2]string{roots[1], roots[0]}, diff.ChangeStatus("added")},
	} {
		t.Run(direction.name, func(t *testing.T) {
			t.Parallel()
			trees := make([]Tree, 2)
			for side, root := range direction.roots {
				trees[side] = Tree{
					RepoRoot: root, Path: filepath.Join(root, "entry"),
					ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
				}
			}
			var fullDiff []byte
			for _, changed := range []bool{false, true} {
				name := "full"
				if changed {
					name = "changed-only"
				}
				t.Run(name, func(t *testing.T) {
					body := assertFrameHistoryDiff(t, trees, changed, direction.status)
					if changed {
						assert.Equal(t, string(body), string(fullDiff))
					} else {
						fullDiff = body
					}
				})
			}
		})
	}
}

func assertFrameHistoryDiff(t *testing.T, trees []Tree, changed bool, status diff.ChangeStatus) []byte {
	t.Helper()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	cacheDirs := [2]string{t.TempDir(), t.TempDir()}
	var cold frameHistoryDiffResult
	for repeat, cacheDir := range cacheDirs {
		got := observeFrameHistoryDiff(t, trees, cacheDir, changed, false, persistent)
		if repeat == 0 {
			cold = got
		} else {
			assert.Diff(t, got, cold)
		}
	}
	var output struct {
		Changes []diff.Change `json:"changes"`
	}
	assert.NoError(t, json.Unmarshal(cold.Diff, &output))
	assert.Equal(t, len(output.Changes), 1)
	if len(output.Changes) == 1 {
		assert.Equal(t, output.Changes[0].Name, "render-values")
		assert.Equal(t, output.Changes[0].Kind, manifest.KindConfigMap)
		assert.Equal(t, output.Changes[0].Status, status)
	}
	t.Run("reused", func(t *testing.T) {
		t.Parallel()
		got := observeFrameHistoryDiff(t, trees, cacheDirs[0], changed, true, persistent)
		assert.Diff(t, got, cold)
	})
	return cold.Diff
}

func frameHistoryDiffRoots(t *testing.T) [2]string {
	t.Helper()
	roots := [2]string{testutil.TempDir(t), testutil.TempDir(t)}
	for side, root := range roots {
		writeCluster(t, root, "unchanged", "same")
		testutil.WriteManifests(
			t,
			root,
			"ks-b.yaml",
			manifesttest.KustomizationFrom(
				"flux-system",
				"sibling-parent",
				"./parents/sibling",
				manifesttest.GitSource("", "flux-system"),
			),
		)
		testutil.WriteFile(t, root, "parents/sibling/kustomization.yaml", manifesttest.Resources("child.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"parents/sibling/child.yaml",
			manifesttest.KustomizationFrom(
				"flux-system",
				"app-b",
				"./apps/app-b",
				manifesttest.GitSource("", "flux-system"),
			),
		)
		testutil.WriteFile(
			t,
			root,
			"entry/kustomization.yaml",
			manifesttest.Resources("../ks-a.yaml", "../ks-b.yaml", "../inputs"),
		)
		owner := manifesttest.KustomizationFrom(
			"flux-system",
			"app-a",
			"./apps/app-a",
			manifesttest.GitSource("", "flux-system"),
		)
		owner.Spec.TargetNamespace = "flux-system"
		testutil.WriteManifests(t, root, "ks-a.yaml", owner)
		ownerOwner := manifesttest.KustomizationFrom(
			"",
			"consumer-a",
			"./consumer",
			manifesttest.GitSource("", "flux-system"),
		)
		ownerOwner.Spec.PostBuild = &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{
				{Kind: "ConfigMap", Name: "render-values"},
				{Kind: "Secret", Name: "vars"},
			},
		}
		testutil.WriteFile(
			t,
			root,
			"apps/app-a/cm.yaml",
			manifesttest.YAML(ownerOwner)+fmt.Sprintf(
				"# snapshot %d\n",
				side,
			),
		)
		resources := manifesttest.Resources("vars.yaml")
		if side == 0 {
			resources = manifesttest.Resources("vars.yaml", "values.yaml")
			testutil.WriteManifests(
				t,
				root,
				"inputs/values.yaml",
				manifesttest.ConfigMap("flux-system", "render-values", map[string]string{"VALUE": "before"}),
			)
		}
		testutil.WriteFile(t, root, "inputs/kustomization.yaml", resources)
		testutil.WriteManifests(
			t,
			root,
			"inputs/vars.yaml",
			manifesttest.WithSOPS(
				&corev1.Secret{
					Name:       "vars",
					Namespace:  "flux-system",
					StringData: map[string]string{"TOKEN": "ENC[AES256_GCM,data:x,iv:y,tag:z,type:str]"},
				},
				map[string]any{"mac": "encrypted"},
			),
		)
		testutil.WriteFile(t, root, "consumer/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"consumer/cm.yaml",
			manifesttest.ConfigMap("", "cfg-a", map[string]string{"value": "${VALUE}-${TOKEN}"}),
		)
	}
	return roots
}

type frameHistoryDiffSide struct {
	Output                    []byte
	Warnings, ClusterWarnings []manifest.Warning
	Failures                  []frameHistoryDiffFailure
	Blocked                   map[manifest.NamedResource][]manifest.NamedResource
	Orphans                   map[manifest.NamedResource]string
	Error                     string
}

type frameHistoryDiffFailure struct {
	ID         manifest.NamedResource
	Status     store.Status
	Reason     store.StatusReason
	Message    string
	Diagnostic manifest.DiagnosticReason
}

type frameHistoryDiffResult struct {
	Sides                      []frameHistoryDiffSide
	Diff                       []byte
	Warnings                   []manifest.Warning
	Suppressions               []diff.Suppression
	Error, Selected, Remaining string
	DiffError                  string
}

//nolint:revive // Changed selection and reused storage are independent witness axes.
func observeFrameHistoryDiff(
	t *testing.T,
	trees []Tree,
	directory string,
	changed, reused, persistent bool,
) frameHistoryDiffResult {
	t.Helper()
	cache, err := sourcecache.New(t.Context(), directory)
	assert.NoError(t, err)
	defer func() { assert.NoError(t, cache.Close()) }()
	app := testutil.KustomizationID("flux-system", "app-a")
	if reused {
		for _, tree := range trees {
			owners, historyErr := cache.ProducersForPaths(t.Context(), []manifest.SourceEvidence{{
				Source: manifest.SourceIdentity{Root: tree.RepoRoot}, Path: "apps/app-a/cm.yaml",
			}})
			assert.NoError(t, historyErr)
			assert.Equal(t, len(owners[app]) != 0, persistent)
		}
	}
	cfg := Config{Cache: cache, Concurrency: 2, RecordWork: true, Selection: selection.Request{Changed: changed}}
	var runs []Rendered
	if changed {
		runs, err = renderTreesForTest(t.Context(), t, trees, cfg)
	} else {
		for _, tree := range trees {
			full, failure := renderTreesForTest(t.Context(), t, []Tree{tree}, cfg)
			runs = append(runs, full...)
			err = errors.Join(err, failure)
		}
	}
	assert.Equal(t, errors.Is(err, manifest.ErrFlux), true)
	assert.Equal(t, len(runs), 2)
	observed := frameHistoryDiffResult{Error: fmt.Sprint(err)}
	for i := range runs {
		run := &runs[i]
		if reused {
			history := run.controllers.PreviousRender(t.Context(), run.store.GetObject(app), schedule.Result{})
			if history.Assessment != nil {
				history.Assessment.Close()
			}
			assert.Equal(t, history.Complete, persistent)
			assert.Equal(t, history.Records != nil, persistent)
			if persistent {
				_, accepted := maps.Collect(history.Records)[testutil.KustomizationID("flux-system", "consumer-a")]
				assert.Equal(t, accepted, true)
			}
		}
		observed.Sides = append(observed.Sides, observeFrameHistoryDiffSide(t, run, changed, reused && persistent))
	}
	selected, failures := Select(runs, err, []manifest.NamedResource{testutil.KustomizationID("", "")}, nil)
	observed.Selected, observed.Remaining = fmt.Sprint(failures.Selected), fmt.Sprint(failures.Remaining)
	comparison1, preparationErr1 := diff.Compare([]diff.Group{{Orig: diff.Snapshot{
		Subjects: selected[0].Subjects, Manifests: selected[0].Manifests,
		Bindings: selected[0].Bindings, Unavailable: selected[0].Unavailable,
	}, Current: diff.Snapshot{
		Subjects: selected[1].Subjects, Manifests: selected[1].Manifests,
		Bindings: selected[1].Bindings, Unavailable: selected[1].Unavailable,
	}, SelectedErr: failures.Selected}}, diff.Options{Format: diff.FormatJSON})
	var comparisonOutput1 bytes.Buffer
	writeErr1 := comparison1.Write(&comparisonOutput1, nil)
	body, warnings, suppressed, failure := comparisonOutput1.Bytes(), comparison1.Groups[0].Warnings, comparison1.Groups[0].Suppressed, errors.Join(
		preparationErr1,
		writeErr1,
	)
	assert.Equal(t, errors.Is(failure, manifest.ErrFlux), true)
	observed.Diff, observed.Warnings, observed.Suppressions, observed.DiffError = body, warnings, suppressed, fmt.Sprint(
		failure,
	)
	return observed
}

func observeFrameHistoryDiffSide(t *testing.T, run *Rendered, changed, reused bool) frameHistoryDiffSide {
	t.Helper()
	app := testutil.KustomizationID("flux-system", "app-a")
	sibling := testutil.KustomizationID("flux-system", "app-b")
	consumer := testutil.KustomizationID("flux-system", "consumer-a")
	assert.FatalIf(t, run.Result == nil || run.Orchestrator == nil, "missing completed tree: %+v", run)
	_, indexed := run.index.Lookup(sibling)
	assert.FatalIf(t, !indexed, "unchanged producer is absent from the discovery index")
	assert.Equal(t, run.store.GetObject(sibling) == nil, changed)
	assert.Equal(t, len(outputByParent(run.Result.Manifests)[sibling]) == 0, changed)
	assert.Equal(t, run.selection != nil, true)
	assert.Equal(t, run.selection.Snapshot().Output(manifest.NamedResource{}), !changed)
	if changed {
		assert.ErrorIf(
			t,
			!slices.Contains(run.cfg.ExternalChanges.Paths(), "inputs/values.yaml"),
			"changed input is absent from the diff",
		)
	}
	assert.Equal(t, configMapNames(run.Result)["cfg-b"], !changed)
	assert.Diff(t, run.Result.Warnings, []manifest.Warning{{
		Category: manifest.WarnUnresolvedSubstitution,
		Message:  "substituteFrom Secret/flux-system/vars has unreadable variables: TOKEN; supply a readable document",
		Count:    1,
	}})
	if reused {
		assert.Equal(t, workCounts(run.Result.Work, app, manifest.WorkKustomize).Attempts, uint64(0))
		assert.ErrorIf(
			t,
			workCounts(run.Result.Work, app, manifest.WorkCache).CacheService == 0,
			"reused app has no cache service work",
		)
	} else {
		assert.Equal(t, workCounts(run.Result.Work, app, manifest.WorkKustomize).Attempts > 0, true)
	}
	output, marshalErr := json.Marshal(run.Result.Manifests)
	assert.NoError(t, marshalErr)
	side := frameHistoryDiffSide{
		Output: output, Warnings: run.Result.Warnings, ClusterWarnings: run.Result.ClusterWarnings,
		Blocked: run.Result.Blocked, Orphans: run.Result.Orphans, Error: fmt.Sprint(run.Err),
	}
	for _, id := range slices.SortedFunc(maps.Keys(run.Result.Failed), manifest.NamedResource.Compare) {
		failure := run.Result.Failed[id]
		side.Failures = append(side.Failures, frameHistoryDiffFailure{
			ID: id, Status: failure.Status, Reason: failure.Reason, Message: failure.Message,
			Diagnostic: failure.DependencyReason(run.diagnostic(id)),
		})
	}
	if run.Err == nil {
		assert.Equal(t, configMapNames(run.Result)["cfg-a"], true)
	} else {
		assert.ErrorIf(t, len(side.Failures) == 0, "failed render has no diagnostic failures")
		assert.ErrorIf(t, len(side.Blocked[consumer]) == 0, "failed render has no blocked consumer")
		assert.Equal(t, configMapNames(run.Result)["cfg-a"], false)
	}
	return side
}

//nolint:tparallel // Source replacement follows the completed parallel comparisons.
func TestRenderTrees_IndexedFrameHistoryDiffSides(t *testing.T) {
	t.Parallel()
	roots := frameHistoryDiffRoots(t)
	replacements := make([]func(), 0, len(roots))
	for _, root := range roots {
		file := filepath.Join(root, "apps", "app-a", "cm.yaml")
		body, err := os.ReadFile(file)
		assert.NoError(t, err)
		testutil.WriteFile(
			t,
			root,
			"apps/app-a/cm.yaml",
			strings.ReplaceAll(string(body), "./consumer", "./must-not-render"),
		)
		testutil.WriteFile(
			t,
			root,
			"apps/app-a/kustomization.yaml",
			manifesttest.YAML(
				types.Kustomization{
					Resources: []string{"cm.yaml"},
					Patches: []types.Patch{
						{
							Target: &types.Selector{Kind: kustomizev1.KustomizationKind},
							Patch:  manifesttest.JSONPatch("replace", "/spec/path", "./consumer"),
						},
					},
				},
			),
		)
		st := store.New()
		input := &store.SourceArtifact{
			Provider:  store.ProviderInput,
			LocalPath: root,
			Content:   "transformed",
			FS:        os.DirFS(root),
		}
		st.SetArtifact(manifest.BootstrapSourceID, input)
		l := loader.New(st)
		l.SourceRoot = root
		l.Options.Session, err = selection.New(st, l, selection.Request{Changed: true})
		assert.NoError(t, err)
		_, err = l.Load(t.Context(), filepath.Join(root, "apps", "app-a"), manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		assert.NoError(t, l.Admit(t.Context(), root))
		id := testutil.KustomizationID("", "consumer-a")
		occurrence, known := l.Occurrence(id)
		assert.Equal(t, known, true)
		assert.Equal(t, occurrence.RequiresBuild, true)
		assert.Equal(t, st.GetDeclaration(id) == nil, true)
		assert.NoError(t, l.Admit(t.Context(), root))
		again, known := l.Occurrence(id)
		assert.Equal(t, known, true)
		assert.Equal(t, again.RequiresBuild, true)
		assert.Equal(t, st.GetDeclaration(id) == nil, true)
		replacements = append(replacements, func() {
			testutil.WriteFile(t, root, "apps/app-a/cm.yaml", string(body))
			testutil.WriteFile(t, root, "apps/app-a/kustomization.yaml", manifesttest.Resources("cm.yaml"))
			replacement := *input
			replacement.Content = "untransformed"
			st.SetArtifact(manifest.BootstrapSourceID, &replacement)
			_, loadErr := l.Load(t.Context(), filepath.Join(root, "apps", "app-a"), manifest.NamedResource{}, nil)
			assert.NoError(t, loadErr)
			assert.NoError(t, l.Admit(t.Context(), root))
			current, exists := l.Occurrence(id)
			assert.Equal(t, exists, true)
			assert.Equal(t, current.RequiresBuild, false)
			l.Retire()
		})
	}
	t.Run("comparison", func(t *testing.T) { testFrameHistoryDiffSides(t, roots) })
	for _, replace := range replacements {
		replace()
	}
}
