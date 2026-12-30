package orchestrator

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_ChangedLiteralEntryQualifiesOpaqueApplier(t *testing.T) {
	t.Parallel()
	for _, depth := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("depth-%d", depth), func(t *testing.T) {
			t.Parallel()
			trees := changedLiteralEntryTrees(t, depth)
			delta := func(runs []Rendered) []byte {
				t.Helper()
				projectedResults0, projectionErrors0 := Select(
					runs,
					nil,
					[]manifest.NamedResource{testutil.KustomizationID("", ""), testutil.HelmReleaseID("", "")},
					nil,
				)
				selected, selectedErr, err := projectedResults0, projectionErrors0.Selected, projectionErrors0.Remaining
				assert.NoError(t, err)
				comparison1, preparationErr1 := diff.Compare([]diff.Group{{Orig: diff.Snapshot{
					Subjects:    selected[0].Subjects,
					Manifests:   selected[0].Manifests,
					Bindings:    selected[0].Bindings,
					Unavailable: selected[0].Unavailable,
				}, Current: diff.Snapshot{
					Subjects:    selected[1].Subjects,
					Manifests:   selected[1].Manifests,
					Bindings:    selected[1].Bindings,
					Unavailable: selected[1].Unavailable,
				}, SelectedErr: selectedErr}}, diff.Options{Format: diff.FormatJSON})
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
			full := make([]Rendered, 2)
			for side, tree := range trees {
				runs, err := renderTreesForTest(
					t.Context(),
					t,
					[]Tree{tree},
					Config{Concurrency: 2, CacheDir: t.TempDir()},
				)
				assert.NoError(t, err)
				full[side] = runs[0]
			}
			want := delta(full)
			var expected struct {
				Changes []diff.Change `json:"changes"`
			}
			assert.NoError(t, json.Unmarshal(want, &expected))
			assert.Equal(t, slices.ContainsFunc(expected.Changes, func(c diff.Change) bool {
				return c.Kind == manifest.KindConfigMap && c.Name == "literal" && c.Namespace == "apps" &&
					c.Status == diff.ChangeStatus("changed")
			}), true)
			t.Logf("independent full delta: %s", want)
			for side := range trees {
				trees[side].ExternalChanges = detectChanges(t, []string{"entry/cm.yaml"}, []string{"entry/cm.yaml"})
			}
			cfg := Config{Concurrency: 2, CacheDir: t.TempDir()}
			for range 2 {
				runs, err := renderTreesForTest(t.Context(), t, trees, cfg)
				assert.NoError(t, err)
				changes := runs[0].cfg.ExternalChanges
				assert.Equal(t, changes == runs[1].cfg.ExternalChanges, true)
				literal := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "literal"}
				input, found := maps.Collect(changes.Inputs(literal))[literal]
				assert.Equal(t, found, true)
				assert.Equal(t, input.File, "entry/cm.yaml")
				source := manifest.NamedResource{
					Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "apps", Name: "self",
				}
				for _, run := range runs {
					comparison := run.cfg.ExternalChanges.DeclarationChanged(run.ID.Side, source, literal, nil)
					assert.Equal(t, comparison.Known && comparison.Changed, true)
				}
				assert.Equal(t, string(delta(runs)), string(want))
			}
		})
	}
	t.Run("one completed entry", func(t *testing.T) {
		t.Parallel()
		trees := changedLiteralEntryTrees(t, 1)
		testutil.WriteFile(t, trees[0].RepoRoot, "entry/kustomization.yaml", manifesttest.Resources("missing.yaml"))
		for i := range trees {
			trees[i].ExternalChanges = detectChanges(t, nil, []string{"entry/cm.yaml"})
		}
		runs, runErr := renderTreesForTest(
			t.Context(), t, trees, Config{Concurrency: 2, CacheDir: t.TempDir()},
		)
		assert.FatalIf(t, len(runs) != 2, "want both runs: %v", runErr)
		head := runs[1].Orchestrator
		assert.FatalIf(t, head == nil, "head did not complete: %v", runErr)
		assert.Equal(t, head.selection.EntryComparisonPending(), false)
		selected, errs := Select(runs, runErr, []manifest.NamedResource{testutil.KustomizationID("", "")}, nil)
		assert.FatalIf(t, len(selected) != 2, "want both selection results: %v", errs.Selected)
		assert.Equal(t, len(selected[0].Manifests), 0)
		literal := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "literal"}
		assert.Equal(t, slices.ContainsFunc(selected[1].Manifests, func(batch manifest.DocumentBatch) bool {
			return slices.ContainsFunc(batch.Documents, func(doc map[string]any) bool {
				return manifest.DocIdentity(doc) == literal && doc["data"].(map[string]any)["value"] == "side-1"
			})
		}), true)
	})
}

func changedLiteralEntryTrees(t *testing.T, depth int) []Tree {
	t.Helper()
	roots := [2]string{testutil.TempDir(t), testutil.TempDir(t)}
	trees := make([]Tree, 2)
	const url = "https://example.test/entry/repo"
	for side, root := range roots {
		testutil.GitInit(t, root)
		testutil.WriteFile(
			t,
			root,
			"entry/source.yaml",
			manifesttest.YAML(
				manifesttest.GitRepository("apps", "self", "https://example.test/entry/repo"),
			),
		)
		release := testutil.HelmRelease(
			"generator",
			"apps",
			"charts/fixture-0",
			manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "self"},
		)
		release.Spec.Interval.Duration = time.Hour
		release.Spec.Values = manifesttest.JSON(map[string]string{"entry": "./entry"})
		testutil.WriteManifests(t, root, "entry/generator.yaml", release)
		testutil.WriteManifests(
			t,
			root,
			"entry/cm.yaml",
			manifesttest.ConfigMap("apps", "literal", map[string]string{"value": "side-" + strconv.Itoa(side)}),
		)
		for level := range depth {
			chart := fmt.Sprintf("charts/fixture-%d", level)
			testutil.WriteFile(t, root, chart+"/Chart.yaml", manifesttest.ChartMetadata("fixture", "1.0.0"))
			const selected = "{{ .Values.entry }}"
			var application runtime.Object = syncApplication("applies-entry", "self", url, selected)
			if level+1 < depth {
				release := testutil.HelmRelease(
					fmt.Sprintf("generator-%d", level+1),
					"apps",
					fmt.Sprintf("charts/fixture-%d", level+1),
					manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "self"},
				)
				release.Spec.Interval.Duration = time.Hour
				release.Spec.Values = manifesttest.JSON(map[string]string{"entry": selected})
				application = release
			}
			testutil.WriteManifests(t, root, chart+"/templates/application.yaml", application)
		}
		trees[side] = Tree{
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
			Path:     filepath.Join(root, "entry"),
			RepoRoot: root,
			SelfURLs: []string{url},
		}
	}
	return trees
}
