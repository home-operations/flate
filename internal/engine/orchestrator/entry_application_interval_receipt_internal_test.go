package orchestrator

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"k8s.io/apimachinery/pkg/runtime"
	sigyaml "sigs.k8s.io/yaml"

	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/selection"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest // The receipt witnesses replace the process-wide logger.
func TestRenderTrees_EntryApplicationIntervalReceipt(t *testing.T) {
	for _, kind := range []string{"fluxinstance", "kustomization"} {
		t.Run(kind, func(t *testing.T) {
			testEntryApplicationIntervalReceipt(t, kind)
		})
	}
	t.Run("cold-self-applier-substituteFrom", testColdSelfApplierSubstituteFrom)
}

func testEntryApplicationIntervalReceipt(t *testing.T, kind string) {
	t.Helper()
	root, original, cache := testutil.TempDir(t), testutil.TempDir(t), t.TempDir()
	const url = "https://example.test/entry/repo"
	for _, dir := range []string{root, original} {
		testutil.GitInit(t, dir)
		testutil.WriteFile(
			t,
			dir,
			"entry/source.yaml",
			manifesttest.YAML(manifesttest.GitRepository("apps", "self", "https://example.test/entry/repo")),
		)
		generator := testutil.HelmRelease(
			"generator",
			"apps",
			"charts/bootstrap",
			manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "self", Namespace: "apps"},
		)
		generator.Spec.Interval.Duration = 10 * time.Minute
		generator.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: "ConfigMap", Name: "settings"}}
		testutil.WriteManifests(t, dir, "entry/generator.yaml", generator)
		testutil.WriteFile(t, dir, "charts/bootstrap/Chart.yaml", manifesttest.ChartMetadata("bootstrap", "1.0.0"))
		const selected = "{{ .Values.syncPath | default \"./entry\" }}"
		var application runtime.Object = syncApplication("flux", "self", url, selected)
		if kind == "kustomization" {
			owner := manifesttest.KustomizationFrom("apps", "sync", selected, manifesttest.GitSource("apps", "self"))
			owner.Spec.Interval.Duration = time.Hour
			application = owner
		}
		template := strings.Replace(manifesttest.YAML(application), "\x27"+selected+"\x27", selected, 1)
		testutil.WriteFile(t, dir, "charts/bootstrap/templates/application.yaml", template)
		child := manifesttest.KustomizationFrom("apps", "child", "./workload", manifesttest.GitSource("", "self"))
		child.Spec.Interval.Duration = time.Hour
		testutil.WriteManifests(t, dir, "entry/child.yaml", child)
		testutil.WriteFile(t, dir, "workload/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			dir,
			"workload/cm.yaml",
			manifesttest.ConfigMap("", "selected", map[string]string{"value": "before"}),
		)
		testutil.WriteFile(t, dir, "unapplied/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(t, dir, "unapplied/cm.yaml", manifesttest.ConfigMap("", "unapplied", nil))
		testutil.WriteFile(t, dir, "elsewhere/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(t, dir, "elsewhere/cm.yaml", manifesttest.ConfigMap("", "alternate-application", nil))
	}
	before := testDirectoryInput(t, original)
	before.LocalPath, before.LocalRoot, before.URL = root, root, "file://"+root
	tree := Tree{Path: filepath.Join(root, "entry"), RepoRoot: root, SelfURLs: []string{url}}
	settings := &manifest.ConfigMap{
		Name:      "settings",
		Namespace: "apps",
		Data:      map[string]any{"values.yaml": manifesttest.YAML(map[string]string{"value": "original"})},
	}
	cfg := Config{
		CacheDir:    cache,
		Concurrency: 2,
		Supply: []store.Declaration{
			{Obj: settings, Doc: testutil.ObjectDocument(settings), Role: store.SuppliedDeclaration},
		},
	}
	prime, err := newTestOrchestrator(t, tree, cfg)
	assert.NoError(t, err)
	primed, err := prime.render(t.Context(), t)
	assert.NoError(t, err)
	assertEntryReceiptInterval(t, primed, time.Hour.String())
	owner := manifesttest.KustomizationFrom("apps", "child", "./workload", manifesttest.GitSource("", "self"))
	owner.Spec.Interval.Duration = 2 * time.Hour
	testutil.WriteManifests(t, root, "entry/child.yaml", owner)
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	assert.Equal(t, prime.cache.CanPersistRenders(), persistent)
	fixture := entryReceiptFixture{
		root:     root,
		tree:     tree,
		cfg:      cfg,
		before:   before,
		after:    testDirectoryInput(t, root),
		persists: persistent,
	}
	for _, mode := range []string{"cold", "warm"} {
		t.Run(mode, func(t *testing.T) { testEntryReceiptInterval(t, &fixture, mode) })
	}
	full, err := newTestOrchestrator(t, tree, cfg)
	assert.NoError(t, err)
	complete, err := full.render(t.Context(), t)
	assert.NoError(t, err)
	assertEntryReceiptInterval(t, complete, (2 * time.Hour).String())
	evidence := full.ksc.Trees.PreviousEntry(t.Context(), kustomize.RenderRequest{
		Source: full.cfg.Input, SubPath: "entry",
		Spec: manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{}),
	})
	assert.Equal(t, evidence.Application != nil, fixture.persists)
	assert.Equal(t, evidence.Receipt != nil, fixture.persists)
	fixture.assertEntryReceiptSuppliedInputs(t, full.ksc.Trees, &evidence, settings)

	t.Run("warm_workload", func(t *testing.T) { testEntryReceiptWorkload(t, &fixture) })
	testEntryReceiptInvalidation(t, &fixture)
}

type entryReceiptFixture struct {
	root          string
	tree          Tree
	cfg           Config
	before, after *store.SourceArtifact
	persists      bool
}

func assertEntryReceiptInterval(t *testing.T, result *Result, want string) {
	t.Helper()
	for _, batch := range result.Manifests {
		for _, doc := range batch.Documents {
			metadata, _ := doc["metadata"].(map[string]any)
			if doc["kind"] == "Kustomization" && metadata["name"] == "child" {
				spec, _ := doc["spec"].(map[string]any)
				if spec["interval"] != want {
					t.Errorf("interval=%v, want %s", spec["interval"], want)
				}
				return
			}
		}
	}
	t.Error("root-layer Kustomization interval edit was omitted")
}

func testEntryReceiptInterval(t *testing.T, fixture *entryReceiptFixture, mode string) {
	t.Helper()

	var oracle [2][]byte
	for run := range 2 {
		var logs bytes.Buffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		var admissions [2]atomic.Int64
		id := testutil.HelmReleaseID("apps", "generator")
		selected := Config{
			CacheDir: fixture.cfg.CacheDir, Concurrency: 2, Selection: selection.Request{Changed: true},
			Supply: fixture.cfg.Supply,
			StatusListener: func(tree manifest.TreeID, subject manifest.DiagnosticIdentity, info store.StatusInfo) {
				if subject.ID == id && info.String() == "rendering" {
					admissions[tree.Side].Add(1)
				}
			},
		}
		if mode == "cold" {
			selected.CacheDir = t.TempDir()
		}
		changes := detectChanges(t, []string{"entry/child.yaml"}, []string{"entry/child.yaml"})
		results, err := renderTreesForTest(t.Context(), t, []Tree{
			{
				ID:   manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
				Path: filepath.Join(fixture.root, "entry"), RepoRoot: fixture.root, SelfURLs: fixture.tree.SelfURLs,
				Input: fixture.before, BaseInput: fixture.after, ExternalChanges: changes,
			},
			{
				ID:   manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
				Path: filepath.Join(fixture.root, "entry"), RepoRoot: fixture.root, SelfURLs: fixture.tree.SelfURLs,
				Input: fixture.after, BaseInput: fixture.before, ExternalChanges: changes,
			},
		}, selected)
		slog.SetDefault(previous)
		if err != nil {
			t.Fatal(err)
		}
		templates := strings.Count(logs.String(), `"msg":"helm: render"`)
		t.Logf(
			"run=%d actual applier templates=%d admissions base=%d head=%d root builds=%d",
			run,
			templates,
			admissions[0].Load(),
			admissions[1].Load(),
			strings.Count(logs.String(), `"msg":"kustomize: build"`),
		)
		want := int64(1)
		if mode == "warm" {
			want = 0
		}
		wantAdmissions := int64(1)
		if mode == "warm" && fixture.persists {
			wantAdmissions = 0
		}
		if templates != int(want) || admissions[0].Load() != wantAdmissions || admissions[1].Load() != wantAdmissions {
			t.Errorf(
				"actual templates=%d admissions=%d/%d, want templates=%d admissions=%d",
				templates,
				admissions[0].Load(),
				admissions[1].Load(),
				want, wantAdmissions,
			)
		}
		if len(results) != 2 {
			t.Fatalf("results=%d", len(results))
		}
		assertEntryReceiptIntervals(t, results, &oracle, run)
	}
}

func testEntryReceiptWorkload(t *testing.T, fixture *entryReceiptFixture) {
	t.Helper()

	original := testutil.TempDir(t)
	assert.NoError(t, os.CopyFS(original, os.DirFS(fixture.root)))
	before := testDirectoryInput(t, original)
	before.LocalPath, before.LocalRoot, before.URL = fixture.root, fixture.root, "file://"+fixture.root
	testutil.WriteManifests(
		t,
		fixture.root,
		"workload/cm.yaml",
		manifesttest.ConfigMap("", "selected", map[string]string{"value": "after"}),
	)
	t.Cleanup(func() {
		testutil.WriteManifests(
			t,
			fixture.root,
			"workload/cm.yaml",
			manifesttest.ConfigMap("", "selected", map[string]string{"value": "before"}),
		)
	})
	after := testDirectoryInput(t, fixture.root)
	var oracle [2][]byte
	for run := range 2 {
		var logs bytes.Buffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		var admissions [2]atomic.Int64
		id := testutil.HelmReleaseID("apps", "generator")
		selected := Config{
			CacheDir: fixture.cfg.CacheDir, Concurrency: 2, Selection: selection.Request{Changed: true},
			Supply: fixture.cfg.Supply,
			StatusListener: func(tree manifest.TreeID, subject manifest.DiagnosticIdentity, info store.StatusInfo) {
				if subject.ID == id && info.String() == "rendering" {
					admissions[tree.Side].Add(1)
				}
			},
		}
		changes := detectChanges(t, []string{"workload/cm.yaml"}, []string{"workload/cm.yaml"})
		results, err := renderTreesForTest(t.Context(), t, []Tree{
			{
				ID:   manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
				Path: filepath.Join(fixture.root, "entry"), RepoRoot: fixture.root, SelfURLs: fixture.tree.SelfURLs,
				Input: before, BaseInput: after, ExternalChanges: changes,
			},
			{
				ID:   manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
				Path: filepath.Join(fixture.root, "entry"), RepoRoot: fixture.root, SelfURLs: fixture.tree.SelfURLs,
				Input: after, BaseInput: before, ExternalChanges: changes,
			},
		}, selected)
		slog.SetDefault(previous)
		assert.NoError(t, err)
		literalBuilds, siblingBuilds := 0, 0
		for line := range strings.SplitSeq(logs.String(), "\n") {
			var event struct {
				Msg  string `json:"msg"`
				Path string `json:"path"`
			}
			if json.Unmarshal([]byte(line), &event) == nil && event.Msg == "kustomize: build" {
				switch manifest.NormalizeClaimBase(event.Path) {
				case "entry":
					literalBuilds++
				case "unapplied":
					siblingBuilds++
				}
			}
		}
		templates := strings.Count(logs.String(), `"msg":"helm: render"`)
		reused := strings.Count(logs.String(), `"msg":"discovery: entry application reused"`)
		t.Logf("run=%d literal root builds=%d templates=%d admissions=%d/%d receipts reused=%d",
			run, literalBuilds, templates, admissions[0].Load(), admissions[1].Load(), reused)
		assert.Equal(t, literalBuilds, 0)
		assert.Equal(t, siblingBuilds, 0)
		assert.Equal(t, templates, 0)
		wantReused := 0
		if fixture.persists {
			wantReused = 2
		}
		assert.Equal(t, reused, wantReused)
		assert.Equal(t, len(results), 2)
		for side := range results {
			assert.Equal(t, admissions[side].Load(), int64(0))
		}
		fixture.assertEntryReceiptWorkload(t, results, &oracle, run)
	}
}

type entryInvalidationCase struct{ name, file string }

func testEntryReceiptInvalidation(t *testing.T, fixture *entryReceiptFixture) {
	t.Helper()
	for _, tc := range []entryInvalidationCase{
		{"chart", "charts/bootstrap/templates/application.yaml"},
		{"values", "entry/generator.yaml"},
		{"source", "entry/generator.yaml"},
	} {
		t.Run("invalidated/"+tc.name, func(t *testing.T) {
			testEntryReceiptInvalidationCase(t, fixture, tc)
		})
	}
}

func assertEntryReceiptIntervals(t *testing.T, results []Rendered, oracle *[2][]byte, run int) {
	t.Helper()

	for side, result := range results {
		assertEntryReceiptInterval(t, result.Result, []string{time.Hour.String(), (2 * time.Hour).String()}[side])
		output, err := json.Marshal(result.Result.Manifests)
		if err != nil {
			t.Fatal(err)
		}
		if run == 0 {
			oracle[side] = output
		} else if !bytes.Equal(output, oracle[side]) {
			t.Errorf("side %d changed output between runs", side)
		}
	}
}

func (f *entryReceiptFixture) assertEntryReceiptWorkload(t *testing.T, results []Rendered, oracle *[2][]byte, run int) {
	t.Helper()

	for side, result := range results {
		assert.Equal(t, result.entryBinding.Producer == (manifest.NamedResource{}), !f.persists)
		assert.Diff(t, configMapNames(result.Result), map[string]bool{"selected": true})
		for _, batch := range result.Result.Manifests {
			for _, doc := range batch.Documents {
				if doc["kind"] == "ConfigMap" {
					assert.Diff(t, doc["data"], any(map[string]any{"value": []string{"before", "after"}[side]}))
				}
			}
		}
		output, err := json.Marshal(result.Result.Manifests)
		assert.NoError(t, err)
		if run == 0 {
			oracle[side] = output
		} else if !bytes.Equal(output, oracle[side]) {
			t.Errorf("side %d changed output between runs", side)
		}
	}
}

func (f *entryReceiptFixture) assertEntryReceiptSuppliedInputs(
	t *testing.T,
	trees *kustomize.TreeCache,
	evidence *kustomize.EntryEvidence,
	settings *manifest.ConfigMap,
) {
	t.Helper()
	for _, scenario := range []string{"unchanged", "changed", "removed", "repository precedence"} {
		t.Run(scenario, func(t *testing.T) {
			current := store.New()
			if scenario != "removed" {
				data := *settings
				if scenario != "unchanged" {
					data.Data = map[string]any{"values.yaml": manifesttest.YAML(map[string]string{"value": "changed"})}
				}
				current.AddDeclaration(store.Declaration{Obj: &data, Role: store.SuppliedDeclaration})
			}
			if scenario == "repository precedence" {
				current.AddObject(settings, testutil.ObjectDocument(settings))
			}
			want := f.persists && (scenario == "unchanged" || scenario == "repository precedence")
			if got := trees.EntryValid(t.Context(), *evidence, current); got != want {
				t.Fatalf("discovered application receipt valid = %t, want %t", got, want)
			}
		})
	}
}

func entryReceiptTemplateCount(logs string, generator manifest.NamedResource) int {
	templates := 0
	for line := range strings.SplitSeq(logs, "\n") {
		var event struct {
			Msg     string `json:"msg"`
			Release string `json:"release"`
		}
		if json.Unmarshal([]byte(line), &event) == nil && event.Msg == "helm: render" &&
			event.Release == generator.String() {
			templates++
		}
	}
	return templates
}

func assertEntryReceiptInvalidatedRender(
	t *testing.T,
	invalidated *Orchestrator,
	logs *bytes.Buffer,
	admissions *atomic.Int64,
) {
	t.Helper()
	assert.NoError(t, invalidated.run(t.Context()))
	assert.Equal(t, entryReceiptTemplateCount(logs.String(), testutil.HelmReleaseID("apps", "generator")), 1)
	assert.Equal(t, admissions.Load(), int64(1))
}

func testEntryReceiptInvalidationCase(t *testing.T, fixture *entryReceiptFixture, tc entryInvalidationCase) {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(fixture.root, tc.file))
	if err != nil {
		t.Fatal(err)
	}
	updated := strings.Replace(string(content), "./entry", "./elsewhere", 1)
	if tc.name != "chart" {
		var release helmv2.HelmRelease
		assert.NoError(t, sigyaml.Unmarshal(content, &release))
		if tc.name == "values" {
			release.Spec.Values = manifesttest.JSON(map[string]string{"syncPath": "./elsewhere"})
		} else {
			release.Spec.Chart.Spec.SourceRef.Name = "alternate"
		}
		updated = manifesttest.YAML(&release)
	}
	assert.FatalIf(t, updated == string(content), "unchanged %s input", tc.name)
	testutil.WriteFile(t, fixture.root, tc.file, updated)
	t.Cleanup(func() { testutil.WriteFile(t, fixture.root, tc.file, string(content)) })
	if tc.name == "source" {
		testutil.WriteManifests(
			t,
			fixture.root,
			"entry/alternate.yaml",
			manifesttest.GitRepository("apps", "alternate", fixture.tree.SelfURLs[0]),
		)
	}
	current := fixture.tree
	current.BaseInput, current.ExternalChanges = fixture.before, detectChanges(
		t,
		[]string{"entry/child.yaml", tc.file},
		[]string{"entry/child.yaml", tc.file},
	)
	cfg := fixture.cfg
	var admissions atomic.Int64
	generator := testutil.HelmReleaseID("apps", "generator")
	cfg.StatusListener = func(_ manifest.TreeID, subject manifest.DiagnosticIdentity, info store.StatusInfo) {
		if subject.ID == generator && info.String() == "rendering" {
			admissions.Add(1)
		}
	}
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	invalidated, err := newTestOrchestrator(t, current, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := invalidated.bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if invalidated.entryBinding.Producer != (manifest.NamedResource{}) {
		t.Fatal("changed applier input retained stale application evidence")
	}
	if tc.name == "chart" {
		assertEntryReceiptInvalidatedRender(t, invalidated, &logs, &admissions)
	}
}
