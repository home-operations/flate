package orchestrator

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type generatedInputWorkObservedResult struct {
	work     map[manifest.NamedResource]map[manifest.WorkPhase]manifest.WorkCounts
	admitted map[manifest.NamedResource]manifest.WorkCounts
}

func generatedInputWorkObserved(
	t *testing.T,
	rendered *Rendered,
	root string,
) generatedInputWorkObservedResult {
	t.Helper()
	gotWork := map[manifest.NamedResource]map[manifest.WorkPhase]manifest.WorkCounts{}
	admitted := map[manifest.NamedResource]manifest.WorkCounts{}
	for recordIndex := range rendered.Result.Work {
		record := &rendered.Result.Work[recordIndex]
		assert.Equal(t, record.Key.Tree, rendered.ID)
		assert.Equal(t, record.Key.Source, manifest.BootstrapSourceID)
		switch record.Key.Phase {
		case manifest.WorkAdmission:
			counts := admitted[record.Key.Owner]
			counts.Add(&record.Counts)
			admitted[record.Key.Owner] = counts
		case manifest.WorkKustomize,
			manifest.WorkSubstitution,
			manifest.WorkAcquisition,
			manifest.WorkCache,
			manifest.WorkEvaluation,
			manifest.WorkHelm,
			manifest.WorkPostRender:
			id := record.Key.Owner
			if gotWork[id] == nil {
				gotWork[id] = make(map[manifest.WorkPhase]manifest.WorkCounts)
			}
			counts := gotWork[id][record.Key.Phase]
			counts.Add(&record.Counts)
			gotWork[id][record.Key.Phase] = counts
			if record.Key.Phase == manifest.WorkKustomize ||
				record.Key.Phase == manifest.WorkCache {
				assert.Equal(t, record.Key.Input != "", true)
			}
			if record.Key.Phase == manifest.WorkAcquisition {
				assert.Equal(t, record.Key.Input, root)
			}

		case manifest.WorkPreparation, manifest.WorkValidation, manifest.WorkIndexDecode, manifest.WorkChartDecode:
		}
	}

	return generatedInputWorkObservedResult{work: gotWork, admitted: admitted}
}

func testRenderTreesFluxInstanceSyncUnchangedRoot(t *testing.T) {
	t.Helper()
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	roots := [2]string{testutil.TempDir(t), testutil.TempDir(t)}
	var inputs [2]*store.SourceArtifact
	const url = "https://example.test/sync/repo"
	for side, root := range roots {
		testutil.GitInit(t, root)
		testutil.WriteManifests(
			t,
			root,
			"entry/generator.yaml",
			manifesttest.KustomizationFrom(
				"apps",
				"generator",
				"./entry/bootstrap",
				manifesttest.GitSource("", "self"),
			),
		)
		testutil.WriteFile(
			t,
			root,
			"entry/bootstrap/kustomization.yaml",
			manifesttest.YAML(types.Kustomization{Namespace: "apps", Resources: []string{"release.yaml"}}),
		)
		generator := testutil.HelmRelease(
			"generator",
			"",
			"charts/bootstrap",
			manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "self", Namespace: "apps"},
		)
		generator.Spec.Interval.Duration = 0
		testutil.WriteManifests(t, root, "entry/bootstrap/release.yaml", generator)
		testutil.WriteFile(t, root, "charts/bootstrap/Chart.yaml", manifesttest.ChartMetadata("bootstrap", "1.0.0"))
		testutil.WriteFile(
			t,
			root,
			"charts/bootstrap/templates/application.yaml",
			manifesttest.YAML(
				&fluxopv1.FluxInstance{
					Name:      "flux",
					Namespace: "apps",
					Spec: fluxopv1.FluxInstanceSpec{
						Sync: &fluxopv1.Sync{
							Name: "self",
							Kind: sourcev1.GitRepositoryKind,
							URL:  "https://example.test/sync/repo",
							Ref:  "refs/heads/main",
							Path: "./entry",
						},
					},
				},
			),
		)
		testutil.WriteManifests(
			t,
			root,
			"entry/child.yaml",
			manifesttest.KustomizationFrom("apps", "child", "./workload", manifesttest.GitSource("", "self")),
		)
		testutil.WriteFile(t, root, "workload/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"workload/cm.yaml",
			manifesttest.ConfigMap("", "selected", map[string]string{"value": []string{"before", "after"}[side]}),
		)
		testutil.WriteManifests(
			t,
			root,
			"outside/cm.yaml",
			manifesttest.ConfigMap("", "outside", map[string]string{"value": []string{"before", "after"}[side]}),
		)
		inputs[side] = &store.SourceArtifact{LocalPath: root, LocalRoot: root, FS: os.DirFS(root)}
	}
	results, err := renderTreesForTest(t.Context(), t,
		[]Tree{
			{
				ID:        manifest.TreeID{Cluster: "entry", Side: manifest.TreeBase},
				Path:      filepath.Join(roots[0], "entry"),
				RepoRoot:  roots[0],
				SelfURLs:  []string{url},
				Input:     inputs[0],
				BaseInput: inputs[1],
				ExternalChanges: detectChanges(
					t,
					[]string{"workload/cm.yaml", "outside/cm.yaml"},
					[]string{"workload/cm.yaml", "outside/cm.yaml"},
				),
			},
			{
				ID:        manifest.TreeID{Cluster: "entry", Side: manifest.TreeHead},
				Path:      filepath.Join(roots[1], "entry"),
				RepoRoot:  roots[1],
				SelfURLs:  []string{url},
				Input:     inputs[1],
				BaseInput: inputs[0],
				ExternalChanges: detectChanges(
					t,
					[]string{"workload/cm.yaml", "outside/cm.yaml"},
					[]string{"workload/cm.yaml", "outside/cm.yaml"},
				),
			},
		},
		Config{Concurrency: 2, Selection: selection.Request{Changed: true}},
	)
	assert.NoError(t, err)
	for line := range strings.SplitSeq(logs.String(), "\n") {
		var event struct {
			Msg  string `json:"msg"`
			Path string `json:"path"`
		}
		if json.Unmarshal([]byte(line), &event) == nil && event.Msg == "kustomize: build" &&
			manifest.NormalizeClaimBase(event.Path) == "entry" {
			t.Error("unchanged FluxInstance sync root was constructed")
		}
	}
	for side, result := range results {
		assert.Equal(t, result.entryBinding.Producer == (manifest.NamedResource{}), false)
		assert.Diff(t, configMapNames(result.Result), map[string]bool{"selected": true})
		for _, batch := range result.Result.Manifests {
			for _, doc := range batch.Documents {
				if doc["kind"] == "ConfigMap" {
					assert.Diff(t, doc["data"], any(map[string]any{"value": []string{"before", "after"}[side]}))
				}
			}
		}
	}
}

func generatedInputExpectedOwners(
	scenario string,
	owners []manifest.NamedResource,
	entry manifest.NamedResource,
) []manifest.NamedResource {
	if scenario == "target" {
		return append(owners, entry)
	}
	if scenario == "unrelated" {
		return nil
	}
	return owners
}
