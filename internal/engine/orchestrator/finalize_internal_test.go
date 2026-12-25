package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"sigs.k8s.io/kustomize/api/types"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	controllerbase "github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/controllers/helmrelease"
	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestReportOwnership_LocalPartition(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		indexed bool
	}{
		{name: "published"},
		{name: "unchanged declaration", indexed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			source := &manifest.GitRepository{Name: "external", Namespace: "apps"}
			external := &manifest.Kustomization{
				Name:      "external",
				Namespace: "apps",
				Path:      "apps/deeper",
				SourceRef: kustomizev1.CrossNamespaceSourceReference{
					Kind: manifest.KindGitRepository,
					Name: source.Name,
				},
			}
			local := &manifest.Kustomization{Name: "local", Namespace: "apps", Path: "elsewhere"}
			child := &manifest.HelmRelease{Name: "child", Namespace: "apps"}
			st.AddObject(source)
			st.AddObject(child)
			index := indexForTest(map[manifest.NamedResource]string{child.Named(): "apps/deeper/child.yaml"})
			entry := testutil.KustomizationID("apps", "entry")
			for _, owner := range []*manifest.Kustomization{external, local} {
				if tc.indexed {
					index.Records[owner.Named()] = manifest.DiscoveryRecord{
						File:        "entry.yaml",
						Parent:      entry,
						Declaration: owner,
					}
				} else {
					st.AddObject(owner)
					st.UpdateStatus(owner.Named(), store.StatusInfo{Status: store.StatusReady})
				}
			}
			st.UpdateStatus(entry, store.StatusInfo{Status: store.StatusReady, Reason: store.ReasonUnchanged})
			st.UpdateStatus(child.Named(), store.StatusInfo{Status: store.StatusFailed, Message: "unwired"})
			o := &Orchestrator{store: st, index: index, admission: discoveryAdmissionForTest(t, st, t.TempDir())}
			index = o.reportingIndex()
			all := index.Claims
			localClaims := map[string][]manifest.NamedResource{}
			for prefix, ids := range all {
				ids = slices.DeleteFunc(slices.Clone(ids), func(id manifest.NamedResource) bool {
					source, _, _ := index.Records[id].Declaration.SourcePath()
					return o.admission.Provider(source, nil, index) == store.ProviderFetch
				})
				if len(ids) != 0 {
					localClaims[prefix] = ids
				}
			}
			assert.Diff(
				t,
				all,
				map[string][]manifest.NamedResource{"apps/deeper/": {external.Named()}, "elsewhere/": {local.Named()}},
			)
			assert.Diff(t, localClaims, map[string][]manifest.NamedResource{"elsewhere/": {local.Named()}})
			owned := len(
				slices.Collect(
					index.ClaimOwners(
						"apps/deeper/invalid.yaml",
						manifest.NamedResource{},
						manifest.NamedResource{},
						nil,
					),
				),
			) != 0
			assert.Equal(t, owned, true)
			o.classifyCompleted()
			info, _ := st.GetStatus(child.Named())
			assert.Equal(t, info.Status, store.StatusFailed)
			assert.Equal(t, len(o.orphans), 0)
			if tc.indexed {
				assert.Equal(t, st.GetObject(external.Named()) == nil, true)
				assert.Equal(t, st.GetObject(local.Named()) == nil, true)
				st.UpdateStatus(entry, store.StatusInfo{Status: store.StatusReady})
				index = o.reportingIndex()
				all = index.Claims
				assert.Equal(t, len(all), 0)
				owned = len(
					slices.Collect(
						index.ClaimOwners(
							"apps/deeper/invalid.yaml",
							manifest.NamedResource{},
							manifest.NamedResource{},
							nil,
						),
					),
				) != 0
				assert.Equal(t, owned, false)
			}
		})
	}
}

func TestReportOwnership_FreshPasses(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		owned, orphaned [2]bool
	}{
		{name: "publication", owned: [2]bool{false, true}, orphaned: [2]bool{false, true}},
		{name: "replacement", owned: [2]bool{false, true}, orphaned: [2]bool{false, true}},
		{name: "withdrawal", owned: [2]bool{true, false}, orphaned: [2]bool{true, false}},
		{name: "source publication", owned: [2]bool{true, true}, orphaned: [2]bool{false, true}},
		{name: "source replacement", owned: [2]bool{true, true}, orphaned: [2]bool{true, false}},
		{name: "source withdrawal", owned: [2]bool{true, true}, orphaned: [2]bool{true, false}},
		{name: "source contents replacement", owned: [2]bool{false, true}, orphaned: [2]bool{false, true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testReportOwnershipFreshPassesCase(t, &tc)
		},
		)
	}
}

func TestClassifyCompleted_ZeroClaims(t *testing.T) {
	t.Parallel()
	st := store.New()
	child := &manifest.HelmRelease{Name: "child", Namespace: "apps"}
	st.AddObject(child)
	st.UpdateStatus(child.Named(), store.StatusInfo{Status: store.StatusFailed, Message: "failed"})
	index := indexForTest(map[manifest.NamedResource]string{child.Named(): "apps/child.yaml"})
	o := &Orchestrator{store: st, index: index}
	for range 2 {
		o.classifyCompleted()
		info, _ := st.GetStatus(child.Named())
		assert.Equal(t, info.Status, store.StatusFailed)
		assert.Equal(t, len(o.orphans), 0)
	}
}

func TestAggregateFailures_Deterministic(t *testing.T) {
	t.Parallel()
	a, b := testutil.KustomizationID("apps", "a"), testutil.KustomizationID("apps", "b")
	o := &Orchestrator{
		store: store.New(),
		index: &manifest.DiscoveryIndex{
			Records: map[manifest.NamedResource]manifest.DiscoveryRecord{a: {File: "a.yaml"}},
		},
	}
	var previous string
	for _, ids := range [][]manifest.NamedResource{{b, a}, {a, b}} {
		failed := make(map[manifest.NamedResource]store.StatusInfo)
		for _, id := range ids {
			failed[id] = store.StatusInfo{Status: store.StatusFailed, Message: "invalid input"}
		}
		got := o.aggregateFailures(failed)
		assert.FatalIf(t, !errors.Is(got, manifest.ErrFlux) || strings.Count(got.Error(), a.String()) != 1 ||
			strings.Count(got.Error(), b.String()) != 1 ||
			strings.Count(got.Error(), "invalid input") != 2, "aggregate lost identities or causes: %v", got)
		if previous != "" {
			assert.Equal(t, got.Error(), previous)
		}
		previous = got.Error()
		assert.Equal(t, failed[a].String(), "invalid input")
	}
}

//nolint:paralleltest // The test replaces the process-wide logger.
func TestFinalize_DebugSummary(t *testing.T) {
	t.Run("projected_declaration_count", func(t *testing.T) {
		var logs bytes.Buffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		t.Cleanup(func() { slog.SetDefault(previous) })
		root := t.TempDir()
		testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources("ks.yaml"))
		owner := manifesttest.Kustomization("flux-system", "parent", "./app")
		owner.Spec.TargetNamespace = "apps"
		testutil.WriteManifests(t, root, "ks.yaml", owner)
		testutil.WriteManifests(
			t,
			root,
			"app/hr.yaml",
			&helmv2.HelmRelease{
				Name: "child",
				Spec: helmv2.HelmReleaseSpec{
					Suspend:  true,
					ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "missing"},
				},
			},
		)
		o, err := newTestOrchestrator(t, Tree{Path: root, RepoRoot: root}, Config{Concurrency: 2})
		assert.NoError(t, err)
		_, err = o.render(t.Context(), t)
		assert.NoError(t, err)
		assert.Equal(t, len(o.store.ListObjects(manifest.HelmReleaseDomain, manifest.KindHelmRelease)), 1)
		projected := testutil.HelmReleaseID("apps", "child")
		assert.Equal(t, o.store.GetObject(projected) != nil, true)
		info, _ := o.store.GetStatus(projected)
		assert.Equal(t, info.Outcome(), store.OutcomeSuspended)
		raw := testutil.HelmReleaseID("", "child")
		record, known := o.index.Lookup(projected)
		assert.Equal(t, known && record.Declaration != nil, true)
		assert.Equal(t, o.store.GetObject(raw) == nil, true)
		parent, _ := o.store.GetStatus(record.Parent)
		assert.Equal(t, parent.Outcome(), store.OutcomePassed)
		var counts []int
		for line := range bytes.Lines(logs.Bytes()) {
			var event struct {
				Message      string `json:"msg"`
				HelmReleases int    `json:"helm_releases"`
			}
			assert.NoError(t, json.Unmarshal(line, &event))
			if event.Message == "orchestrator: reconcile complete" {
				counts = append(counts, event.HelmReleases)
			}
		}
		assert.Diff(t, counts, []int{1})
	})
	t.Run("work_result_matches_debug", func(t *testing.T) {
		var log bytes.Buffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug})))
		defer slog.SetDefault(previous)
		root := t.TempDir()
		writeCluster(t, root, "one", "two")
		runs, err := renderTreesForTest(t.Context(), t,
			[]Tree{
				{
					ID: manifest.TreeID{
						Cluster: ".",
						Side:    manifest.TreeHead,
					},
					RepoRoot: root,
				},
			},
			Config{
				RecordWork:  true,
				Concurrency: 2,
			},
		)
		assert.NoError(t, err)
		assert.FatalIf(t, len(runs) != 1 || len(runs[0].Result.Work) == 0, "missing work summary: %+v", runs)
		assert.FatalIf(
			t,
			&runs[0].Result.Work[0] != &runs[0].work[0],
			"%v",
			"collectResult copied the frozen work snapshot",
		)
		encoded, err := json.Marshal(runs[0].Result.Work)
		assert.NoError(t, err)
		var want any
		assert.NoError(t, json.Unmarshal(encoded, &want))
		found := false
		for line := range strings.SplitSeq(log.String(), "\n") {
			if line == "" {
				continue
			}
			var record map[string]any
			assert.NoError(t, json.Unmarshal([]byte(line), &record))
			if record["msg"] == "orchestrator: reconcile complete" {
				found = true
				assert.Diff(t, record["work"], want)
			}
		}
		assert.FatalIf(t, !found, "%v", "missing debug work summary")
	})
}

func TestFinalize_DispatchPanic(t *testing.T) {
	t.Parallel()
	for _, workers := range []int{2, 16} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			t.Parallel()
			st, tasks := store.New(), task.NewBounded(workers)
			id := testutil.KustomizationID("apps", "panic")
			st.AddObject(&manifest.Kustomization{Name: id.Name, Namespace: id.Namespace})
			dispatch := fixtureDispatcher{
				executions: new(sync.Map),
				store:      st,
				dispatch: func(context.Context, schedule.NodeID, manifest.DrainLevel, schedule.Result) schedule.Result {
					panic("dispatch panic")
				},
			}
			s := schedule.New(tasks, dispatch)
			s.Seed([]schedule.NodeID{id})
			assert.NoError(t, s.Run(t.Context()))
			tasks.BlockTillDone()
			assert.Equal(t, tasks.Failures(), int64(1))
			assert.Equal(t, len(dispatch.results()), 0)
			assert.Equal(t, t.Context().Err(), nil)
			o := &Orchestrator{
				store: st,
				tasks: tasks,
				cfg:   treeConfig{Config: Config{missing: depwait.NewMissingPolicy(nil)}},
			}
			err := o.finalize()
			assert.FatalIf(
				t,
				err == nil || !strings.Contains(err.Error(), "1 task(s) panicked without per-resource attribution"),
				"poisoned task service finalized successfully: %v",
				err,
			)
		})
	}
}

func testReportOwnershipFreshPassesCase(t *testing.T, testCaseInput *struct {
	name string

	owned    [2]bool
	orphaned [2]bool
},
) {
	t.Helper()

	st := store.New()
	root := t.TempDir()
	parent := &manifest.Kustomization{Name: "parent", Namespace: "apps", Path: "apps"}
	child := &manifest.HelmRelease{Name: "child", Namespace: "apps"}
	source := &manifest.GitRepository{Name: "source", Namespace: "apps"}
	local := &store.SourceArtifact{Provider: store.ProviderAlias, LocalPath: root, LocalRoot: root, FS: fstest.MapFS{}}
	base := "apps"
	if testCaseInput.name == "source contents replacement" {
		base = "components"
	}
	if testCaseInput.name == "replacement" {
		parent.Path = "unrelated"
	}
	if strings.HasPrefix(testCaseInput.name, "source ") {
		parent.SourceRef = kustomizev1.CrossNamespaceSourceReference{
			Kind: manifest.KindGitRepository,
			Name: source.Name,
		}
		st.AddObject(source)
		if testCaseInput.name != "source publication" {
			st.SetArtifact(source.Named(), local)
		}
	}
	if testCaseInput.name != "publication" {
		st.AddObject(parent)
		st.UpdateStatus(parent.Named(), store.StatusInfo{Status: store.StatusReady})
	}
	st.AddObject(child)
	index := indexForTest(
		map[manifest.NamedResource]string{parent.Named(): "parent.yaml", child.Named(): base + "/child.yaml"},
	)
	index.Claims = map[string][]manifest.NamedResource{"startup/": {parent.Named()}}
	index.Readers = map[string][]manifest.FileReader{
		"unrelated.yaml": {{Reader: child.Named(), Source: manifest.BootstrapSourceID}},
	}
	records := maps.Clone(index.Records)
	claims := map[string][]manifest.NamedResource{"startup/": slices.Clone(index.Claims["startup/"])}
	readers := map[string][]manifest.FileReader{"unrelated.yaml": slices.Clone(index.Readers["unrelated.yaml"])}
	o := &Orchestrator{
		store:     st,
		admission: discoveryAdmissionForTest(t, st, root),
		repoRoot:  root,
		index:     index,
		tasks:     task.NewBounded(2),
		cfg:       treeConfig{Config: Config{missing: depwait.NewMissingPolicy(nil)}},
	}
	o.controllers = controllerbase.Controllers{
		HelmRelease: helmrelease.New(controllerbase.New(st, o.tasks), nil, o.cfg.HelmOptions, nil),
	}
	var previousAll, savedAll map[string][]manifest.NamedResource
	var previousLocal, savedLocal [][]manifest.NamedResource
	for pass := range 2 {
		if pass != 0 {
			switch testCaseInput.name {
			case "publication":
				st.AddObject(parent)
				st.UpdateStatus(parent.Named(), store.StatusInfo{Status: store.StatusReady})
			case "replacement":
				replacement := *parent
				replacement.Path = "apps"
				st.AddObject(&replacement)
			case "withdrawal":
				assert.Equal(t, st.DeleteObject(parent.Named()), true)
			case "source publication":
				st.SetArtifact(source.Named(), local)
			case "source replacement":
				st.SetArtifact(
					source.Named(),
					&store.SourceArtifact{Provider: store.ProviderFetch, LocalPath: t.TempDir(), FS: fstest.MapFS{}},
				)
			case "source withdrawal":
				st.SetArtifact(source.Named(), nil)
			case "source contents replacement":
				st.SetArtifact(
					source.Named(),
					&store.SourceArtifact{
						Provider:  store.ProviderAlias,
						LocalPath: root,
						LocalRoot: root,
						FS: fstest.MapFS{
							"apps/kustomization.yaml": &fstest.MapFile{
								Data: []byte(
									manifesttest.YAML(types.Kustomization{Components: []string{"../components"}}),
								),
							},
						},
					},
				)
			}
		}
		st.UpdateStatus(child.Named(), store.StatusInfo{Status: store.StatusFailed, Message: "unwired"})
		current := o.reportingIndex()
		all := current.Claims
		localClaims := slices.Collect(
			current.ClaimOwners(
				base+"/invalid.yaml",
				manifest.NamedResource{},
				manifest.NamedResource{},
				func(id manifest.NamedResource) bool {
					source, _, _ := current.Records[id].Declaration.SourcePath()
					return o.admission.Provider(source, nil, current) != store.ProviderFetch
				},
			),
		)
		owned := len(
			slices.Collect(
				current.ClaimOwners(base+"/invalid.yaml", manifest.NamedResource{}, manifest.NamedResource{}, nil),
			),
		) != 0
		assert.Equal(t, owned, testCaseInput.owned[pass])
		assert.Equal(t, len(localClaims) != 0 && testCaseInput.owned[pass], testCaseInput.orphaned[pass])
		o.classifyCompleted()
		info, _ := st.GetStatus(child.Named())
		assert.Equal(t, info.Status == store.StatusReady, testCaseInput.orphaned[pass])
		assert.Equal(t, len(o.orphans) != 0, testCaseInput.orphaned[pass])
		assert.Equal(t, o.finalize() != nil, !testCaseInput.orphaned[pass])
		assert.Diff(t, previousAll, savedAll)
		assert.Diff(t, previousLocal, savedLocal)
		assert.Diff(t, index.Records, records)
		assert.Diff(t, index.Claims, claims)
		assert.Diff(t, index.Readers, readers)
		previousAll, previousLocal = all, localClaims
		savedAll, savedLocal = maps.Clone(all), slices.Clone(localClaims)
	}
}
