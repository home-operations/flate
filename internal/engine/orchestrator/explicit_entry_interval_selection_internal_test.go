package orchestrator

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"maps"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/baseline"
	"github.com/home-operations/flate/internal/engine/selection"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/networktest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest // The work observations replace process-global logging.
func TestRenderTrees_ExplicitEntryIntervalSelection(t *testing.T) {
	for _, kind := range []string{"fluxinstance", "kustomization"} {
		t.Run(kind, func(t *testing.T) {
			for _, mode := range []string{"cold", "warm", "workload", "invalidated"} {
				t.Run(mode, func(t *testing.T) {
					testExplicitEntrySelection(t, kind, mode)
				})
			}
		})
	}
}

func testExplicitEntrySelection(t *testing.T, kind, mode string) {
	t.Helper()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	before, after := explicitEntry(kind, ""), explicitEntry(kind, mode)
	maps.DeleteFunc(after, func(file, body string) bool { return body == before[file] })
	wantTemplates := 0
	if mode == "cold" || mode == "invalidated" {
		wantTemplates = 1
	}
	wantAdmissions := int64(1)
	if mode == "workload" {
		wantAdmissions = 0
	}
	var oracle [2][]byte
	for run := range 2 {
		head := newPlexCheckout(t, before)
		cache, err := sourcecache.New(t.Context(), t.TempDir())
		assert.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, cache.Close()) })
		selected := Config{Cache: cache, Concurrency: 2}
		tree := Tree{
			Path: filepath.Join(head, "kubernetes", "apps"), RepoRoot: head,
			SelfURLs: []string{plexOrigin},
		}
		if mode != "cold" {
			prime, primeErr := newTestOrchestrator(t, tree, selected)
			assert.NoError(t, primeErr)
			_, primeErr = prime.render(t.Context(), t)
			assert.NoError(t, primeErr)
			assert.Equal(t, cache.CanPersistRenders(), persistent)
		}
		for file, body := range after {
			testutil.WriteFile(t, head, file, body)
		}
		inputs, err := baseline.AutoResolve(
			t.Context(),
			baseline.Config{Network: networktest.New(t), Path: tree.Path, Base: "HEAD", Cache: cache},
		)
		assert.NoError(t, err)
		selected.Selection = selection.Request{Changed: mode != "invalidated"}
		var admissions [2]atomic.Int64
		generator := testutil.HelmReleaseID("apps", "generator")
		selected.StatusListener = func(id manifest.TreeID, subject manifest.DiagnosticIdentity, info store.StatusInfo) {
			if subject.ID == generator && info.String() == "rendering" {
				admissions[id.Side].Add(1)
			}
		}
		var logs bytes.Buffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		trees := []Tree{
			{
				ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
				Path:            inputs.BaseScanPath,
				SelfURLs:        inputs.SelfURLs,
				Input:           inputs.BaseInput,
				BaseInput:       inputs.Source,
				ExternalChanges: inputs.Changes,
			},
			{
				ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
				Path:            inputs.ScanPath,
				SelfURLs:        inputs.SelfURLs,
				Input:           inputs.Source,
				BaseInput:       inputs.BaseInput,
				ExternalChanges: inputs.Changes,
			},
		}
		if mode == "invalidated" {
			trees = trees[1:]
		}
		results, err := renderTreesForTest(t.Context(), t, trees, selected)
		slog.SetDefault(previous)
		assert.NoError(t, err)
		assert.Equal(t, entryReceiptTemplateCount(logs.String(), generator), wantTemplates)
		for _, result := range results {
			assert.Equal(t, admissions[result.ID.Side].Load(), wantAdmissions)
		}
		output := assertExplicitEntryResults(t, results, mode, persistent)
		assertExplicitEntryWork(t, mode, persistent, logs.String())
		if run == 0 {
			oracle = output
		} else {
			assert.Diff(t, output, oracle)
		}
	}
}

func assertExplicitEntryResults(t *testing.T, results []Rendered, mode string, persistent bool) [2][]byte {
	t.Helper()
	var outputs [2][]byte
	entry := manifest.NewEntryKustomization(
		manifest.BootstrapSourceID, "kubernetes/apps", manifest.NamedResource{},
	).Named()
	for _, result := range results {
		side := int(result.ID.Side)
		output, err := json.Marshal(result.Result.Manifests)
		assert.NoError(t, err)
		outputs[side] = output
		names := configMapNames(result.Result)
		assert.Equal(t, names["unapplied"], false)
		if mode == "workload" || mode == "invalidated" {
			assert.Equal(t, names["workload"], true)
		}
		if mode == "invalidated" {
			assert.Equal(t, names["literal-layer"], true)
		}
		if mode == "workload" {
			builds := witnessWork(result.Result.Work, manifest.WorkKustomize)[entry]
			var wantBuilds uint64
			if persistent && result.ID.Side == manifest.TreeBase {
				wantBuilds = 1
			}
			assert.Equal(t, builds, wantBuilds)
		}
	}
	return outputs
}

func explicitEntry(kind, mode string) map[string]string {
	const entry = plexApps + "/"
	source := manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Namespace: "apps", Name: "self"}
	ref := manifesttest.GitSource(source.Namespace, source.Name)
	owner := manifesttest.KustomizationFrom(source.Namespace, "workload", "./workload", ref)
	owner.Spec.Interval.Duration = time.Hour
	if mode != "workload" && mode != "" {
		owner.Spec.Interval.Duration *= 2
	}
	installer := testutil.HelmRelease("generator", source.Namespace, "charts/bootstrap", source)
	release := testutil.HelmRelease(owner.Name, source.Namespace, "charts/workload", source)
	value := "before"
	if mode == "workload" || mode == "invalidated" {
		value = "after"
	}
	release.Spec.Values = manifesttest.JSON(map[string]string{"value": value})
	target := plexApps
	if mode == "invalidated" {
		target = "elsewhere"
	}
	var application string
	if kind == "fluxinstance" {
		instance := plexInstance(source.Name, "", nil)
		instance.Namespace = source.Namespace
		instance.Spec.Cluster = nil
		instance.Spec.Sync.Path = "./" + target
		application = manifesttest.YAML(instance)
	} else {
		syncer := manifesttest.KustomizationFrom(source.Namespace, "sync", "./"+target, ref)
		syncer.Spec.Interval.Duration = time.Hour
		application = manifesttest.YAML(syncer)
	}
	obj := func(name string) string {
		return manifesttest.YAML(manifesttest.ConfigMap(source.Namespace, name, nil))
	}
	return map[string]string{
		entry + "kustomization.yaml": manifesttest.Resources(
			"application.yaml",
			"workload.yaml",
			"literal.yaml",
		),
		entry + "application.yaml": manifesttest.Manifests(
			manifesttest.GitRepository(source.Namespace, source.Name, plexOrigin),
			installer,
		),
		entry + "workload.yaml":                manifesttest.YAML(owner),
		entry + "literal.yaml":                 obj("literal-layer"),
		entry + "unapplied/kustomization.yaml": manifesttest.Resources("unused.yaml"),
		entry + "unapplied/unused.yaml":        obj("unapplied"),
		"charts/bootstrap/Chart.yaml":          manifesttest.ChartMetadata("bootstrap", "1.0.0"),
		plexTemplate:                           application,
		"charts/workload/Chart.yaml":           manifesttest.ChartMetadata("workload", "1.0.0"),
		"charts/workload/templates/value.yaml": manifesttest.YAML(
			manifesttest.ConfigMap(source.Namespace, release.Name, map[string]string{"value": "{{ .Values.value }}"}),
		),
		"workload/kustomization.yaml":  manifesttest.Resources("release.yaml"),
		"workload/release.yaml":        manifesttest.YAML(release),
		"elsewhere/kustomization.yaml": manifesttest.Resources("target.yaml"),
		"elsewhere/target.yaml":        obj("alternate-application"),
	}
}

func assertExplicitEntryWork(t *testing.T, mode string, persistent bool, logs string) {
	t.Helper()
	if mode == "workload" {
		assert.Equal(t, strings.Count(logs, `"msg":"discovery: entry application reused"`), 0)
	}
	var entryBuilds int
	for line := range strings.SplitSeq(logs, "\n") {
		var event struct {
			Msg  string `json:"msg"`
			Path string `json:"path"`
		}
		if json.Unmarshal([]byte(line), &event) == nil && event.Msg == "kustomize: build" {
			path := manifest.NormalizeClaimBase(event.Path)
			assert.Equal(t, path == "kubernetes/apps/unapplied", false)
			if path == "kubernetes/apps" {
				entryBuilds++
			}
		}
	}
	if mode == "workload" {
		wantBuilds := 0
		if persistent {
			wantBuilds = 1
		}
		assert.Equal(t, entryBuilds, wantBuilds)
	}
}
