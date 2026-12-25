package orchestrator

import (
	"encoding/json"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func assertEntrySelfApplierWork(t *testing.T, result *Result, tree manifest.TreeID) {
	t.Helper()
	sync := testutil.KustomizationID("apps", "sync")
	a, b := testutil.KustomizationID("apps", "volsync-a"), testutil.KustomizationID("apps", "volsync-b")
	typed := testutil.HelmReleaseID("apps", "typed")
	source := (&manifest.GitRepository{Name: "self", Namespace: "apps"}).Named()
	assert.Diff(
		t,
		witnessWork(result.Work, manifest.WorkKustomize),
		map[manifest.NamedResource]uint64{sync: 1, a: 1, b: 1},
	)
	assert.Diff(t, witnessWork(result.Work, manifest.WorkHelm), map[manifest.NamedResource]uint64{typed: 1})
	assert.Diff(
		t,
		witnessWork(result.Work, manifest.WorkSubstitution),
		map[manifest.NamedResource]uint64{sync: 1, a: 1, b: 1},
	)
	for _, owner := range []manifest.NamedResource{sync, a, b, typed} {
		assert.Equal(t, workCounts(result.Work, owner, manifest.WorkAdmission).Attempts, uint64(1))
	}
	keys := map[manifest.NamedResource]string{}
	for recordIndex := range result.Work {
		record := &result.Work[recordIndex]
		assert.Equal(t, record.Counts.RemoteTransfers, uint64(0))
		if record.Key.Phase != manifest.WorkKustomize && record.Key.Phase != manifest.WorkHelm &&
			record.Key.Phase != manifest.WorkSubstitution {
			continue
		}
		assert.Equal(t, record.Key.Tree, tree)
		expectedSource := source
		if record.Key.Phase == manifest.WorkHelm {
			expectedSource = manifest.NamedResource{
				Group: manifest.SourceDomain, Kind: manifest.KindHelmChart, Namespace: "apps", Name: "apps-typed",
			}
		}
		assert.Equal(t, record.Key.Source, expectedSource)
		assert.Equal(t, record.Counts.Attempts, uint64(1))
		assert.Equal(t, record.Counts.Completed, uint64(1))
		assert.Equal(t, record.Counts.Failures, uint64(0))
		if record.Key.Phase == manifest.WorkSubstitution {
			continue
		}
		assert.ErrorIf(t, record.Key.Input == "", "accepted engine work has no content identity")
		assert.ErrorIf(t, keys[record.Key.Owner] != "", "accepted owner executed a second content identity")
		keys[record.Key.Owner] = record.Key.Input
	}
	assert.ErrorIf(t, keys[a] == keys[b], "distinct substitution applications share an input key")
}

func testColdSelfApplierSubstituteFrom(t *testing.T) {
	t.Helper()
	owners := []manifest.NamedResource{
		testutil.HelmReleaseID("apps", "typed"),
		testutil.KustomizationID("apps", "volsync-a"),
		testutil.KustomizationID("apps", "volsync-b"),
	}
	var full [2]Rendered
	var measured [2][2]Rendered
	var finalErrors [2][2]error
	for side, reference := range selfApplierTrees(t) {
		reference.BaseInput, reference.ExternalChanges = nil, nil
		runs, err := renderTreesForTest(
			t.Context(),
			t,
			[]Tree{reference},
			Config{CacheDir: t.TempDir(), Concurrency: 2},
		)
		assert.NoError(t, err)
		assert.Equal(t, len(runs), 1)
		full[side] = runs[0]
	}
	for repeat := range measured {
		for side, tree := range selfApplierTrees(t) {
			runs, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{
				CacheDir: t.TempDir(), Concurrency: 2, RecordWork: true,
				Selection: selection.Request{Changed: true},
			})
			assert.Equal(t, len(runs), 1)
			assert.Equal(t, runs[0].ID, tree.ID)
			measured[repeat][side], finalErrors[repeat][side] = runs[0], err
		}
	}
	t.Run("output", func(t *testing.T) {
		for repeat := range measured {
			for side, run := range measured[repeat] {
				t.Run(fmt.Sprintf("run-%d/%s", repeat, []string{"base", "head"}[run.ID.Side]), func(t *testing.T) {
					assert.Diff(t, visibleWitnessOutput(run.Result), visibleWitnessOutput(full[side].Result))
					assertSelfApplierOutput(t, run, owners, []string{"before", "after"}[side])
				})
			}
		}
	})
	t.Run("final-failures", func(t *testing.T) {
		for repeat := range measured {
			for side, run := range measured[repeat] {
				t.Run(fmt.Sprintf("run-%d/%s", repeat, []string{"base", "head"}[run.ID.Side]), func(t *testing.T) {
					assert.NoError(t, finalErrors[repeat][side])
					assert.NoError(t, run.Err)
					assert.NoError(t, full[side].Err)
					assert.Diff(t, run.Result.Failed, full[side].Result.Failed)
					assert.Diff(t, run.Result.Blocked, full[side].Result.Blocked)
					assert.Equal(t, len(run.Result.Failed), 0)
				})
			}
		}
	})
	t.Run("determinism", func(t *testing.T) {
		for side := range full {
			t.Run([]string{"base", "head"}[side], func(t *testing.T) {
				before, err := json.Marshal(measured[0][side].Result.Manifests)
				assert.NoError(t, err)
				after, err := json.Marshal(measured[1][side].Result.Manifests)
				assert.NoError(t, err)
				expected, err := json.Marshal(full[side].Result.Manifests)
				assert.NoError(t, err)
				assert.Equal(t, string(before), string(expected))
				assert.Equal(t, string(after), string(before))
				assert.Diff(t, measured[1][side].Result.Failed, measured[0][side].Result.Failed)
			})
		}
	})
	for repeat := range measured {
		for _, run := range measured[repeat] {
			t.Run(fmt.Sprintf("run-%d/%s", repeat, []string{"base", "head"}[run.ID.Side]), func(t *testing.T) {
				assertEntrySelfApplierWork(t, run.Result, run.ID)
				assertSelfApplierWork(t, run, owners)
			})
		}
	}
}

func selfApplierTrees(t *testing.T) [2]Tree {
	t.Helper()
	const url = "https://example.test/self-applier/repo"
	sync := manifesttest.KustomizationFrom("apps", "sync", "./entry", manifesttest.GitSource("", "self"))
	sync.Spec.Decryption = &kustomizev1.Decryption{Provider: "sops"}
	sync.Spec.Interval.Duration = time.Hour
	sync.Spec.Patches = []fluxpatch.Patch{
		{
			Target: &fluxpatch.Selector{Kind: helmv2.HelmReleaseKind, Name: "typed"},
			Patch:  manifesttest.JSONPatch("replace", "/spec/values/marker", "accepted"),
		},
	}
	sync.Spec.PostBuild = &kustomizev1.PostBuild{
		Substitute:     map[string]string{"COUNT": "7"},
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "Secret", Name: "vars", Optional: false}},
	}
	release := testutil.HelmRelease(
		"typed",
		"apps",
		"charts/typed",
		manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "self"},
	)
	release.Spec.Interval.Duration = time.Hour
	release.Spec.Values = manifesttest.JSON(map[string]string{"count": "${COUNT}", "marker": "raw"})
	files := map[string]string{
		"entry/kustomization.yaml": manifesttest.Resources(
			"application.yaml",
			"source.yaml",
			"vars.yaml",
			"typed.yaml",
			"volsync-a.yaml",
			"volsync-b.yaml",
		),
		"entry/source.yaml": manifesttest.YAML(
			&sourcev1.GitRepository{
				Name:      "self",
				Namespace: "apps",
				Spec: sourcev1.GitRepositorySpec{
					URL:    "https://example.test/self-applier/repo",
					Ignore: new("/*\n!/entry\n!/charts\n!/shared\n"),
				},
			},
		),
		"entry/application.yaml": manifesttest.YAML(sync),
		"entry/vars.yaml": manifesttest.YAML(
			manifesttest.WithSOPS(
				&corev1.Secret{
					Name:       "vars",
					Namespace:  "apps",
					StringData: map[string]string{"TOKEN": "ENC[AES256_GCM,data:x,iv:y,tag:z,type:str]"},
				},
				map[string]any{"mac": "encrypted"},
			),
		),
		"entry/typed.yaml":        manifesttest.YAML(release),
		"charts/typed/Chart.yaml": manifesttest.ChartMetadata("typed", "1.0.0"),
		"charts/typed/values.schema.json": string(manifesttest.JSON(apix.JSONSchemaProps{
			Type:       "object",
			Required:   []string{"count"},
			Properties: map[string]apix.JSONSchemaProps{"count": {Type: "integer"}},
		}).Raw),
		"charts/typed/templates/cm.yaml": manifesttest.YAML(
			manifesttest.ConfigMap(
				"apps",
				"typed-output",
				map[string]string{
					"count":    "{{ .Values.count }}",
					"marker":   "{{ .Values.marker }}",
					"revision": "before",
				},
			),
		),
		"shared/kustomization.yaml": manifesttest.Resources("cm.yaml"),
		"shared/cm.yaml": manifesttest.YAML(
			manifesttest.ConfigMap(
				"apps",
				"${WORKLOAD_NAME}",
				map[string]string{"workload": "${WORKLOAD_NAME}", "revision": "before"},
			),
		),
	}
	for _, name := range []string{"a", "b"} {
		files["entry/volsync-"+name+".yaml"] = manifesttest.YAML(
			&kustomizev1.Kustomization{
				Name:      "volsync-" + name,
				Namespace: "apps",
				Spec: kustomizev1.KustomizationSpec{
					Interval:  metav1.Duration{Duration: time.Hour},
					Path:      "./shared",
					SourceRef: manifesttest.GitSource("", "self"),
					PostBuild: &kustomizev1.PostBuild{
						Substitute: map[string]string{"WORKLOAD_NAME": "volsync-" + name},
					},
				},
			},
		)
	}
	roots := [2]string{testutil.TempDir(t), testutil.TempDir(t)}
	for side, root := range roots {
		for _, name := range slices.Sorted(maps.Keys(files)) {
			body := files[name]
			if side == 1 && (name == "charts/typed/templates/cm.yaml" || name == "shared/cm.yaml") {
				body = strings.ReplaceAll(body, "revision: before", "revision: after")
			}
			if side == 1 && name == "entry/volsync-a.yaml" {
				body = strings.ReplaceAll(body, "interval: 1h", "interval: 2h")
			}
			testutil.WriteFile(t, root, name, body)
		}
	}
	inputs := [2]*store.SourceArtifact{testDirectoryInput(t, roots[0]), testDirectoryInput(t, roots[1])}
	inputs[0].LocalPath, inputs[0].LocalRoot, inputs[0].URL = roots[1], roots[1], "file://"+roots[1]
	var trees [2]Tree
	for side := range trees {
		trees[side] = Tree{
			ID: manifest.TreeID{
				Cluster: ".",
				Side:    []manifest.TreeSide{manifest.TreeBase, manifest.TreeHead}[side],
			},
			Path:      filepath.Join(roots[1], "entry"),
			RepoRoot:  roots[1],
			SelfURLs:  []string{url},
			Input:     inputs[side],
			BaseInput: inputs[1-side],
			ExternalChanges: detectChanges(
				t,
				[]string{"charts/typed/templates/cm.yaml", "shared/cm.yaml", "entry/volsync-a.yaml"},
				[]string{"charts/typed/templates/cm.yaml", "shared/cm.yaml", "entry/volsync-a.yaml"},
			),
		}
	}
	return trees
}

func assertSelfApplierOutput(t *testing.T, run Rendered, owners []manifest.NamedResource, revision string) {
	t.Helper()
	output := visibleWitnessOutput(run.Result)
	assert.Equal(t, len(output), len(owners)+1)
	for index, owner := range owners {
		docs := output[owner]
		assert.Equal(t, len(docs), 1)
		if len(docs) != 1 {
			continue
		}
		metadata, _ := docs[0]["metadata"].(map[string]any)
		name := "typed-output"
		data := map[string]any{"count": "7", "marker": "accepted", "revision": revision}
		if index != 0 {
			name = owner.Name
			data = map[string]any{"workload": name, "revision": revision}
		}
		assert.Equal(t, metadata["name"], any(name))
		assert.Equal(t, metadata["namespace"], any("apps"))
		assert.Diff(t, docs[0]["data"], data)
	}
	entry := output[testutil.KustomizationID("apps", "sync")]
	assert.Equal(t, len(entry), 6)
	for _, doc := range entry {
		metadata, _ := doc["metadata"].(map[string]any)
		if doc["kind"] != "HelmRelease" || metadata["name"] != "typed" {
			continue
		}
		spec, _ := doc["spec"].(map[string]any)
		values, err := json.Marshal(spec["values"])
		assert.NoError(t, err)
		assert.Equal(t, string(values), string(manifesttest.JSON(map[string]any{"count": 7, "marker": "accepted"}).Raw))
	}
}

func assertSelfApplierWork(t *testing.T, run Rendered, owners []manifest.NamedResource) {
	t.Helper()
	engines := make(map[manifest.NamedResource]manifest.WorkSummary)
	t.Logf("side=%d binding=%+v kustomize=%+v helm=%+v", run.ID.Side, run.entryBinding,
		workCounts(run.Result.Work, manifest.NamedResource{}, manifest.WorkKustomize),
		workCounts(run.Result.Work, manifest.NamedResource{}, manifest.WorkHelm))
	for index := range run.Result.Work {
		record := &run.Result.Work[index]
		assert.Equal(t, record.Key.Tree, run.ID)
		assert.Equal(t, record.Counts.RemoteTransfers, uint64(0))
		if record.Key.Phase == manifest.WorkHelm || record.Key.Phase == manifest.WorkKustomize {
			assert.Equal(t, record.Key.Input != "", true)
			engines[record.Key.Owner] = append(engines[record.Key.Owner], *record)
			t.Logf("engine: %+v", record)
		}
	}
	t.Run("provisional-work", func(t *testing.T) {
		for _, owner := range owners {
			for index := range engines[owner] {
				record := &engines[owner][index]
				assert.Equal(t, record.Counts.Failures, uint64(0))
				assert.Equal(t, record.Counts.Attempts, uint64(1))
			}
			assert.Equal(t, len(engines[owner]), 1)
		}
	})
	t.Run("entry-application", func(t *testing.T) {
		assert.Equal(t, workCounts(run.Result.Work, manifest.NamedResource{}, manifest.WorkKustomize),
			manifest.WorkCounts{Attempts: 3, Completed: 3})
		assert.Equal(t, workCounts(run.Result.Work, manifest.NamedResource{}, manifest.WorkHelm),
			manifest.WorkCounts{Attempts: 1, Completed: 1})
		applier := testutil.KustomizationID("apps", "sync")
		synthetic := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", applier).Named()
		assert.Equal(t, run.entryBinding.Producer, applier)
		assert.Equal(t, len(engines[synthetic]), 0)
		assert.Equal(t, len(engines[applier]), 1)
		for index := range engines[applier] {
			record := &engines[applier][index]
			assert.Equal(t, record.Counts, manifest.WorkCounts{Attempts: 1, Completed: 1})
		}
		assert.Equal(
			t,
			workCounts(run.Result.Work, applier, manifest.WorkAdmission),
			manifest.WorkCounts{Attempts: 1, Completed: 1},
		)
	})
	t.Run("final-child-identities", func(t *testing.T) {
		assertSelfApplierChildWork(t, run, owners, engines)
	})
}

func assertSelfApplierChildWork(
	t *testing.T,
	run Rendered,
	owners []manifest.NamedResource,
	engines map[manifest.NamedResource]manifest.WorkSummary,
) {
	t.Helper()
	var rawInputs [2]string
	for index, owner := range owners {
		phase := manifest.WorkKustomize
		source := manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindGitRepository,
			Namespace: "apps",
			Name:      "self",
		}
		if index == 0 {
			phase = manifest.WorkHelm
			source.Kind, source.Name = manifest.KindHelmChart, "apps-typed"
		}
		assert.Equal(t, len(engines[owner]), 1)
		for index := range engines[owner] {
			record := &engines[owner][index]
			assert.Equal(t, record.Key.Source, source)
			assert.Equal(t, record.Key.Phase, phase)
			assert.Equal(t, record.Counts, manifest.WorkCounts{Attempts: 1, Completed: 1})
		}
		if index == 0 {
			continue
		}
		if len(engines[owner]) == 1 {
			rawInputs[index-1] = engines[owner][0].Key.Input
		}
		assert.Equal(
			t,
			workCounts(run.Result.Work, owner, manifest.WorkSubstitution),
			manifest.WorkCounts{Attempts: 1, Completed: 1},
		)
	}
	assert.Equal(t, rawInputs[0] != rawInputs[1], true)
}
