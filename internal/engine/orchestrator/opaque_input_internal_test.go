package orchestrator

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	repov1 "helm.sh/helm/v4/pkg/repo/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/engine/helm"
	"github.com/home-operations/flate/internal/engine/schedule"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest // The opaque input witness replaces the process-wide logger.
func TestRenderTrees_RequiredOpaqueInput(t *testing.T) {
	for _, scenario := range []string{"tier_2", "tier_1", "tier_1_builder", "generated"} {
		t.Run(scenario, func(t *testing.T) {
			testRenderTreesRequiredOpaqueInputCase(t, &scenario)
		},
		)
	}
}

func testRenderTreesRequiredOpaqueInputCase(t *testing.T, testCaseInput *string,
) {
	t.Helper()
	tier1 := strings.HasPrefix((*testCaseInput), "tier_1")
	charts := map[string][]byte{}
	var downloads [3]atomic.Int64
	versions := make([]*repov1.ChartVersion, 0, len(downloads))
	for i := range downloads {
		name := fmt.Sprintf("demo-%d", i)
		object := "required-settings"
		if i != 0 {
			object = fmt.Sprintf("unrelated-%d", i)
		}
		charts["/"+name+".tgz"] = testutil.TarGz(t, map[string]string{
			name + "/Chart.yaml": manifesttest.ChartMetadata(name, "1.0.0"),
			name + "/templates/cm.yaml": manifesttest.YAML(
				manifesttest.ConfigMap("apps", object, map[string]string{"VALUE": "supplied"}),
			),
		}, 0o644, gzip.DefaultCompression)
		entry := testutil.IndexedChart(name, "1.0.0", name+".tgz", "")
		entry.APIVersion = chartv2.APIVersionV2
		versions = append(versions, entry)
	}
	index := testutil.HelmIndex(versions...)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == testutil.HelmIndexPath() {
			_, _ = fmt.Fprint(w, index)
			return
		}
		if body, ok := charts[r.URL.Path]; ok {
			for i := range downloads {
				if r.URL.Path == fmt.Sprintf("/demo-%d.tgz", i) {
					downloads[i].Add(1)
				}
			}
			_, _ = w.Write(body)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	trees := make([]Tree, 2)
	testRenderTreesRequiredOpaqueInputCaseSegment(
		t,
		&testRenderTreesRequiredOpaqueInputCaseSegmentInputs{
			testCaseInput: &testCaseInput,
			tier1:         &tier1,
			server:        &server,
			trees:         &trees,
		},
	)

	testRenderTreesRequiredOpaqueInputCaseTail(
		t,
		&testRenderTreesRequiredOpaqueInputCaseTailInputs{
			downloads:     &downloads,
			tier1:         &tier1,
			testCaseInput: &testCaseInput,
			trees:         &trees,
		},
	)
}

func testRenderTreesRequiredOpaqueInputCaseTail(
	t *testing.T,
	tailCaseInput *testRenderTreesRequiredOpaqueInputCaseTailInputs,
) {
	t.Helper()
	var warmCache string
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	wantWarmRenders := 0
	switch {
	case persistent, (*(*tailCaseInput.testCaseInput)) == "generated":
	case *tailCaseInput.tier1:
		wantWarmRenders = 1
	default:
		wantWarmRenders = 3
	}
	render := func(label string, input []Tree) ([]Rendered, error) {
		t.Helper()
		var before [3]int64
		for i := range before {
			before[i] = tailCaseInput.downloads[i].Load()
		}
		var logs bytes.Buffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		defer slog.SetDefault(previous)
		cacheDir := t.TempDir()
		cacheDir = opaqueInputCache(label, cacheDir, &warmCache)
		owner, openErr := sourcecache.New(t.Context(), cacheDir)
		assert.NoError(t, openErr)
		defer func() { assert.NoError(t, owner.Close()) }()
		assert.Equal(t, owner.CanPersistRenders(), persistent)
		runs, err := renderTreesForTest(t.Context(), t, input, Config{Concurrency: 2, CacheDir: cacheDir, Cache: owner})
		counts := opaqueInputWork(t, &logs)
		fetched := opaqueInputDownloadDelta(tailCaseInput.downloads, before)
		t.Logf("%s work=%v chart_downloads=%v error=%v", label, counts, fetched, err)
		if strings.HasPrefix(label, "cold_") {
			tailCaseInput.assertOpaqueInputColdWork(t, counts, fetched)
			if (*(*tailCaseInput.testCaseInput)) != "generated" {
				assertOpaqueInputInventory(t, runs, owner, persistent)
				t.Logf("%s accepted opaque inventory restored on both sides", label)
			}
		}
		if strings.HasPrefix(label, "warm_") {
			assert.Equal(t, counts["helm: render"], wantWarmRenders)
			assert.Equal(t, fetched, [3]int64{})
		}
		for side, run := range runs {
			t.Logf("%s side=%d error=%v", label, side, run.Err)
		}
		return runs, err
	}
	delta := func(runs []Rendered, runErr error) ([]byte, error) {
		t.Helper()
		projectedResults0, projectionErrors0 := Select(
			runs,
			runErr,
			[]manifest.NamedResource{testutil.KustomizationID("", ""), testutil.HelmReleaseID("", "")},
			nil,
		)
		selected, selectedErr, err := projectedResults0, projectionErrors0.Selected, projectionErrors0.Remaining
		if err != nil {
			return nil, err
		}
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
		body, _, _, err := comparisonOutput1.Bytes(), comparison1.Groups[0].Warnings, comparison1.Groups[0].Suppressed, errors.Join(
			preparationErr1,
			writeErr1,
		)
		return body, errors.Join(err, runErr)
	}
	full := make([]Rendered, 2)
	for side, tree := range *tailCaseInput.trees {
		runs, err := render(fmt.Sprintf("full_%d", side), []Tree{tree})
		assert.NoError(t, err)
		full[side] = runs[0]
	}
	want, fullErr := delta(full, nil)
	assert.NoError(t, fullErr)
	assert.FatalIf(
		t, (*(*tailCaseInput.testCaseInput)) !=
			"generated" && !bytes.Contains(want, []byte("supplied-side-1")), "independent full delta lacks substituted output: %s",
		want,
	)
	t.Logf("independent full delta: %s", want)
	for run := range 2 {
		runs, err := render(fmt.Sprintf("cold_%d", run), (*tailCaseInput.trees))
		got, selectedErr := delta(runs, err)
		assert.Equal(t, selectedErr == nil, fullErr == nil)
		assert.Equal(t, string(got), string(want))
		if run == 0 {
			warm, warmErr := render("warm_0", (*tailCaseInput.trees))
			warmDelta, selectedErr := delta(warm, warmErr)
			assert.Equal(t, selectedErr == nil, fullErr == nil)
			assert.Equal(t, string(warmDelta), string(want))
		}
	}
}

type testRenderTreesRequiredOpaqueInputCaseTailInputs struct {
	downloads *[3]atomic.
			Int64

	tier1 *bool

	testCaseInput **string

	trees *[]Tree
}

type testRenderTreesRequiredOpaqueInputCaseSegmentInputs struct {
	testCaseInput **string
	tier1         *bool
	server        **httptest.Server
	trees         *[]Tree
}

func testRenderTreesRequiredOpaqueInputCaseSegment(
	t *testing.T,
	statementInput *testRenderTreesRequiredOpaqueInputCaseSegmentInputs,
) {
	t.Helper()
	for side := range *statementInput.trees {
		root := t.TempDir()
		resources := []string{"consumer.yaml", "repository.yaml", "releases.yaml"}
		var dependencies []kustomizev1.DependencyReference
		if *statementInput.tier1 {
			resources = append(resources, "generator.yaml")
			dependencies = []kustomizev1.DependencyReference{{Name: "generator"}}
			testutil.WriteFile(
				t,
				root,
				"flux/generator.yaml",
				manifesttest.YAML(substitutionOwner("generator", "producer")),
			)
			testutil.WriteFile(t, root, "producer/kustomization.yaml", manifesttest.Resources("release.yaml"))
		}
		testutil.WriteFile(t, root, "flux/kustomization.yaml", manifesttest.Resources(resources...))
		consumerInput := substitutionReader("consumer", "app", "ConfigMap", "required-settings")
		if *(*statementInput.testCaseInput) == "tier_1_builder" {
			testutil.WriteFile(t, root, "consumer-parent/kustomization.yaml", manifesttest.Resources("consumer.yaml"))
			testutil.WriteFile(t, root, "consumer-parent/consumer.yaml", manifesttest.YAML(consumerInput))
			consumerInput = substitutionOwner("consumer-parent", "consumer-parent")
		}
		consumerInput.Spec.DependsOn = dependencies
		if *(*statementInput.testCaseInput) == "generated" {
			consumerInput.Spec.PostBuild.SubstituteFrom[0].Kind = manifest.KindSecret
			producer2 := manifesttest.ExternalSecret("apps", "required-settings", "")
			assert.NoError(
				t,
				unstructured.SetNestedSlice(
					producer2.Object,
					[]any{map[string]any{"extract": map[string]any{"key": "remote"}}},
					"spec",
					"dataFrom",
				),
			)
			testutil.WriteFile(
				t,
				root,
				"flux/external.yaml",
				manifesttest.YAML(producer2),
			)
			testutil.WriteFile(
				t,
				root,
				"flux/kustomization.yaml",
				manifesttest.Resources("consumer.yaml", "repository.yaml", "releases.yaml", "external.yaml"),
			)
		}
		testutil.WriteFile(t, root, "flux/consumer.yaml", manifesttest.YAML(consumerInput))
		testutil.WriteManifests(
			t,
			root,
			"flux/repository.yaml",
			&sourcev1.HelmRepository{
				Name:      "charts",
				Namespace: "apps",
				Spec: sourcev1.HelmRepositorySpec{
					Interval: metav1.Duration{Duration: time.Hour},
					URL:      (*statementInput.server).URL,
				},
			},
		)
		var releases strings.Builder
		for i := range 3 {
			var declaration strings.Builder
			fmt.Fprint(
				&declaration,
				"---\n"+manifesttest.Manifests(
					&helmv2.HelmRelease{
						Name:      "producer-" + strconv.Itoa(i),
						Namespace: "apps",
						Spec: helmv2.HelmReleaseSpec{
							Interval: metav1.Duration{Duration: time.Hour},
							Chart: &helmv2.HelmChartTemplate{
								Spec: helmv2.HelmChartTemplateSpec{
									Chart:   "demo-" + strconv.Itoa(i),
									Version: "1.0.0",
									SourceRef: &helmv2.CrossNamespaceObjectReference{
										Kind: sourcev1.HelmRepositoryKind,
										Name: "charts",
									},
								},
							},
						},
					},
				),
			)
			if (*statementInput.tier1) && i == 0 {
				testutil.WriteFile(t, root, "producer/release.yaml", declaration.String())
			} else {
				releases.WriteString(declaration.String())
			}
		}
		testutil.WriteFile(t, root, "flux/releases.yaml", releases.String())
		testutil.WriteFile(t, root, "app/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"app/cm.yaml",
			manifesttest.ConfigMap("apps", "result", map[string]string{"value": "${VALUE}-side-" + strconv.Itoa(side)}),
		)
		(*statementInput.trees)[side] = Tree{
			Path:     filepath.Join(root, "flux"),
			RepoRoot: root,
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
		}
	}
}

func assertOpaqueInputInventory(
	t *testing.T,
	runs []Rendered,
	owner *sourcecache.Cache,
	persistent bool,
) {
	t.Helper()
	for _, run := range runs {
		id := testutil.HelmReleaseID("apps", "producer-0")
		var reads store.ReadSet
		reads.Init(run.store, id, nil)
		controller := *run.hrc
		controller.Helm = helm.NewClient(owner, nil)
		preparedHistory318 := controller.PreviousRender(
			t.Context(),
			run.store.GetObject(id),
			schedule.Result{},
		)
		if preparedHistory318.Assessment != nil {
			t.Cleanup(preparedHistory318.Assessment.Close)
		}
		records, complete := preparedHistory318.Records, preparedHistory318.Complete
		assert.Equal(t, complete, persistent)
		found := false
		if records != nil {
			for child := range records {
				found = found ||
					child == (manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "required-settings"})
			}
		}
		reads.Retire()
		assert.Equal(t, found, persistent)
	}
}

func opaqueInputCache(label, cacheDir string, warmCache *string) string {
	if label == "cold_0" {
		*warmCache = cacheDir
	} else if strings.HasPrefix(label, "warm_") {
		cacheDir = *warmCache
	}
	return cacheDir
}

func opaqueInputWork(t *testing.T, logs *bytes.Buffer) map[string]int {
	t.Helper()
	counts := map[string]int{}
	for line := range bytes.Lines(logs.Bytes()) {
		var event struct {
			Message string `json:"msg"`
		}
		assert.NoError(t, json.Unmarshal(line, &event))
		switch event.Message {
		case "helm: render", "kustomize: build", "source: fetch complete":
			counts[event.Message]++
		}
	}
	return counts
}

func opaqueInputDownloadDelta(downloads *[3]atomic.Int64, before [3]int64) [3]int64 {
	var fetched [3]int64
	for i := range fetched {
		fetched[i] = downloads[i].Load() - before[i]
	}
	return fetched
}

func (i *testRenderTreesRequiredOpaqueInputCaseTailInputs) assertOpaqueInputColdWork(
	t *testing.T, counts map[string]int, fetched [3]int64,
) {
	t.Helper()
	want := [3]int64{1, 1, 1}
	renders := 3
	if *i.tier1 {
		want, renders = [3]int64{1, 0, 0}, 1
	}
	if (*(*i.testCaseInput)) == "generated" {
		want, renders = [3]int64{}, 0
	}
	assert.Equal(t, fetched, want)
	assert.Equal(t, counts["helm: render"], renders)
}
