package orchestrator

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	corev1 "k8s.io/api/core/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/controllers/helmrelease"
	"github.com/home-operations/flate/internal/engine/controllers/kustomization"
	"github.com/home-operations/flate/internal/engine/helm"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_ChartDependencyContexts(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"shared_invocation", "separate_invocations"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			testChartDependencyContexts(t, mode == "separate_invocations")
		})
	}
	for _, file := range []string{"repository.yaml", "secret.yaml"} {
		t.Run("late_"+file, func(t *testing.T) {
			t.Parallel()
			testChartDependencyPublication(t, file)
		})
	}
}

func testChartDependencyContexts(t *testing.T, separate bool) {
	t.Helper()
	first := renderChartDependencyContexts(t, separate)
	second := renderChartDependencyContexts(t, separate)
	assert.Diff(t, second, first)
}

func renderChartDependencyContexts(t *testing.T, separate bool) [2][]byte {
	t.Helper()
	var output [2][]byte
	archives := map[string][]byte{}
	for _, name := range []string{"alpha", "omega"} {
		archives[name] = testutil.TarGz(t, map[string]string{
			"child/Chart.yaml": manifesttest.ChartMetadata("child", "1.0.0"),
			"child/templates/cm.yaml": manifesttest.YAML(
				manifesttest.ConfigMap("", "dependency", map[string]string{"value": name}),
			),
		}, 0o644, gzip.BestSpeed)
	}
	entered, release := make(chan string, 2), make(chan struct{})
	released := false
	server := httptest.NewServer(dependencyContextRepository(archives, entered, release))
	t.Cleanup(server.Close)
	defer func() {
		if !released {
			close(release)
		}
	}()
	trees := make([]Tree, 0, 2)
	for _, name := range []string{"alpha", "omega"} {
		trees = append(trees, chartDependencyTree(t, server.URL, name, ""))
	}
	count := 1
	if separate {
		count = 2
	}
	invocations := make([]*Invocation, 0, count)
	done := make(chan error, count)
	for i := range count {
		invocation, err := NewInvocation(t.Context(), Config{Concurrency: 2})
		assert.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, invocation.Close()) })
		invocations = append(invocations, invocation)
		group := trees
		if separate {
			group = trees[i : i+1]
		}
		go func() { done <- invocation.Render(t.Context(), group) }()
	}
	var arrivals []string
	for range 2 {
		select {
		case name := <-entered:
			arrivals = append(arrivals, name)
		case err := <-done:
			t.Fatalf("dependency renders did not overlap: %v", err)
		}
	}
	slices.Sort(arrivals)
	assert.Diff(t, arrivals, []string{"alpha", "omega"})
	close(release)
	released = true
	for range count {
		assert.NoError(t, <-done)
	}
	var results []Rendered
	for _, invocation := range invocations {
		results = append(results, invocation.Results...)
	}
	assert.Equal(t, len(results), 2)
	for i, name := range []string{"alpha", "omega"} {
		result := results[i]
		id := testutil.HelmReleaseID("apps", "release")
		docs := outputByParent(result.Result.Manifests)[id]
		assert.Equal(t, len(docs), 1)
		assert.Equal(t, docs[0]["data"].(map[string]any)["value"], any(name))
		data, err := json.Marshal(docs)
		assert.NoError(t, err)
		output[i] = data
	}
	for _, invocation := range invocations {
		assert.NoError(t, invocation.Close())
		assert.NoError(t, invocation.Close())
	}
	return output
}

func chartDependencyTree(t *testing.T, url, username, lateFile string) Tree {
	t.Helper()
	const selfURL = "https://fixture.invalid/cluster.git"
	root := testutil.TempDir(t)
	testutil.WriteFile(
		t,
		root,
		"flux/source.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository("flux-system", "flux-system", "https://fixture.invalid/cluster.git"),
		),
	)
	release := testutil.HelmRelease("release", "apps", "parent", manifest.BootstrapSourceID)
	release.Spec.Interval.Duration = 0
	testutil.WriteManifests(t, root, "flux/release.yaml", release)
	testutil.WriteFile(
		t,
		root,
		"parent/Chart.yaml",
		manifesttest.YAML(
			chartv2.Metadata{
				APIVersion:   chartv2.APIVersionV2,
				Name:         "parent",
				Version:      "1.0.0",
				Dependencies: []*chartv2.Dependency{{Name: "child", Version: "1.0.0", Repository: url}},
			},
		),
	)
	for name, body := range map[string]string{
		"repository.yaml": manifesttest.YAML(&sourcev1.HelmRepository{Name: "declared", Namespace: "flux-system", Spec: sourcev1.HelmRepositorySpec{URL: url, SecretRef: &fluxmeta.LocalObjectReference{Name: "auth"}}}),
		"secret.yaml":     manifesttest.YAML(&corev1.Secret{Name: "auth", Namespace: "flux-system", StringData: map[string]string{"username": username, "password": "password"}}),
	} {
		directory := "flux"
		if name == lateFile {
			directory = "inputs"
			testutil.WriteFile(t, root, "inputs/kustomization.yaml", manifesttest.Resources(name))
			testutil.WriteManifests(
				t,
				root,
				"flux/producer.yaml",
				manifesttest.KustomizationFrom(
					"flux-system",
					"publish",
					"./inputs",
					manifesttest.GitSource("", "flux-system"),
				),
			)
		}
		testutil.WriteFile(t, root, directory+"/"+name, body)
	}
	return Tree{
		ID:       manifest.TreeID{Cluster: manifest.ClusterID(username), Side: manifest.TreeHead},
		RepoRoot: root,
		Path:     filepath.Join(root, "flux"),
		SelfURLs: []string{selfURL},
	}
}

func testChartDependencyPublication(t *testing.T, lateFile string) {
	t.Helper()
	const username = "publisher"
	archive := testutil.TarGz(t, map[string]string{
		"child/Chart.yaml": manifesttest.ChartMetadata("child", "1.0.0"),
		"child/templates/cm.yaml": manifesttest.YAML(
			manifesttest.ConfigMap("", "dependency", map[string]string{"value": "published"}),
		),
	}, 0o644, gzip.BestSpeed)
	requests := new(atomic.Int32)
	downloaded, serve := make(chan string, 1), make(chan struct{})
	close(serve)
	handler := dependencyContextRepository(map[string][]byte{username: archive}, downloaded, serve)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	invocation, err := NewInvocation(ctx, Config{Concurrency: 2})
	assert.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, invocation.Close()) })
	tree := chartDependencyTree(t, server.URL, username, lateFile)
	tree.Input = testDirectoryInput(t, tree.RepoRoot)
	o, err := newOrchestrator(ctx, invocation.Config, &tree, invocation.budget.Fork())
	assert.NoError(t, err)
	defer o.stop()
	assert.NoError(t, o.bootstrap(ctx))

	input := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "flux-system", Name: "auth"}
	if lateFile == "repository.yaml" {
		input = (&manifest.HelmRepository{Name: "declared", Namespace: "flux-system"}).Named()
		record, found := o.index.Lookup(input)
		assert.FatalIf(t, !found || record.Declaration == nil, "repository missing from discovery: %v", record)
	}
	assert.Equal(t, o.store.GetDeclaration(input) == nil, true)

	release := testutil.HelmReleaseID("apps", "release")
	publish := make(chan struct{})
	o.controllers.Kustomization = &chartDependencyPublisher{Controller: o.ksc, publish: publish}
	o.controllers.HelmRelease = &chartDependencyWaiter{
		Controller: o.hrc,
		wait: sync.OnceFunc(func() {
			assert.Equal(t, requests.Load(), int32(0))
			assert.Equal(t, o.store.GetDeclaration(input) == nil, true)
			_, _, emission := o.store.GetEmission(release)
			assert.Equal(t, len(emission.Manifests), 0)
			emission.Finish()
			close(publish)
		}),
		input: input,
	}
	result, err := o.collectResult(ctx, o.run(ctx))
	if err != nil {
		result.Close()
		t.Fatal(err)
	}
	defer result.Close()
	select {
	case <-publish:
	default:
		t.Fatalf("release did not wait for %s", input)
	}
	select {
	case got := <-downloaded:
		assert.Equal(t, got, username)
	default:
		t.Fatal("no authenticated chart download")
	}
	assert.Equal(t, requests.Load(), int32(2))
	docs := outputByParent(result.Manifests)[release]
	assert.FatalIf(t, len(docs) != 1, "release output = %v, want one child document", docs)
	assert.Equal(t, docs[0]["data"].(map[string]any)["value"], any("published"))
}

type chartDependencyPublisher struct {
	*kustomization.Controller

	publish <-chan struct{}
}

func (c *chartDependencyPublisher) ReconcileNode(
	ctx context.Context, id manifest.NamedResource, level manifest.DrainLevel, previous schedule.Result,
) *base.Execution {
	c.Tasks.YieldSlot(func() {
		select {
		case <-c.publish:
		case <-ctx.Done():
		}
	})
	return c.Controller.ReconcileNode(ctx, id, level, previous)
}

type chartDependencyWaiter struct {
	*helmrelease.Controller

	wait  func()
	input manifest.NamedResource
}

func (c *chartDependencyWaiter) ReconcileNode(
	ctx context.Context, id manifest.NamedResource, level manifest.DrainLevel, previous schedule.Result,
) *base.Execution {
	execution := c.Controller.ReconcileNode(ctx, id, level, previous)
	if execution.Outcome() == schedule.Blocked && slices.Contains(slices.Collect(execution.Reads.Inputs()), c.input) {
		c.wait()
	}
	return execution
}

func dependencyContextRepository(
	archives map[string][]byte,
	entered chan<- string,
	release <-chan struct{},
) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		username, password, ok := r.BasicAuth()
		if !ok || password != "password" || archives[username] == nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == testutil.HelmIndexPath() {
			_, _ = io.WriteString(
				w,
				testutil.HelmIndex(testutil.IndexedChart("child", "1.0.0", "child.tgz", "")),
			)
			return
		}
		select {
		case entered <- username:
		case <-r.Context().Done():
			return
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = w.Write(archives[username])
	})
}

func TestRenderTrees_SharedHelmContext(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	const selfURL = "https://fixture.invalid/cluster.git"
	testutil.WriteFile(
		t,
		root,
		"shared/source.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository("flux-system", "flux-system", "https://fixture.invalid/cluster.git"),
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"shared/app.yaml",
		manifesttest.ConfigMap("apps", "shared-app", map[string]string{"shared": "content"}),
	)
	testutil.WriteFile(t, root, "charts/shared/Chart.yaml", manifesttest.ChartMetadata("shared", "1.0.0"))
	testutil.WriteFile(t, root, "charts/shared/values.yaml", manifesttest.YAML(map[string]string{"value": "default"}))
	testutil.WriteFile(
		t,
		root,
		"charts/shared/templates/cm.yaml",
		manifesttest.YAML(
			manifesttest.ConfigMap("apps", "chart-output", map[string]string{"value": "{{ .Values.value }}"}),
		),
	)
	for i, entry := range []string{"alpha", "omega"} {
		testutil.WriteFile(
			t,
			root,
			entry+"/kustomization.yaml",
			manifesttest.Resources("release.yaml", "../shared/source.yaml", "../shared/app.yaml"),
		)
		workload := testutil.HelmRelease("workload", "apps", "charts/shared", manifest.BootstrapSourceID)
		workload.Spec.Values = manifesttest.JSON(
			map[string]string{"value": []string{"first", "second"}[i], "unused": "stale"},
		)
		workload.Spec.Interval.Duration = 0
		testutil.WriteManifests(t, root, entry+"/release.yaml", workload)
	}
	owner := cachetest.New(t, "", sourcecache.New)
	cfg := Config{
		RecordWork:  true,
		Cache:       owner,
		Network:     new(source.Network),
		HelmClient:  helm.NewClient(owner, nil),
		Concurrency: 2,
	}
	t.Cleanup(cfg.Network.Close)
	runs, err := renderTreesForTest(t.Context(), t,
		[]Tree{
			{
				ID:       manifest.TreeID{Cluster: "alpha", Side: manifest.TreeHead},
				RepoRoot: root,
				Path:     filepath.Join(root, "alpha"),
				SelfURLs: []string{selfURL},
			},
			{
				ID:       manifest.TreeID{Cluster: "omega", Side: manifest.TreeHead},
				RepoRoot: root,
				Path:     filepath.Join(root, "omega"),
				SelfURLs: []string{selfURL},
			},
		},
		cfg,
	)
	assert.NoError(t, err)
	assert.FatalIf(t, len(runs) != 2, "collection lost clusters: %+v", runs)
	charts := source.Wrap(manifest.KindHelmChart, runs[0].cfg.chartFetcher)
	assert.FatalIf(t, runs[0].cfg.chartFetcher == nil || runs[0].src.Fetchers[manifest.KindHelmChart] != charts ||
		runs[1].src.Fetchers[manifest.KindHelmChart] != charts, "%v", "clusters did not share the invocation's chart acquisition and decode budget")
	id := testutil.HelmReleaseID("apps", "workload")
	warnings := make([][]manifest.Warning, 0, 2)
	for i, entry := range []string{"alpha", "omega"} {
		run := runs[i]
		assert.Equal(t, run.ID, manifest.TreeID{Cluster: manifest.ClusterID(entry), Side: manifest.TreeHead})
		assert.Equal(t, run.cache == cfg.Cache, true)
		assert.Equal(t, run.cfg.Network == cfg.Network, true)
		assert.Equal(t, run.hrc.Helm == cfg.HelmClient, true)
		assert.Equal(
			t,
			workCounts(run.Result.Work, id, manifest.WorkHelm),
			manifest.WorkCounts{Attempts: 1, Completed: 1},
		)
		assert.Equal(

			t,

			workCounts(

				run.Result.Work,

				manifest.NamedResource{},

				manifest.WorkKustomize,
			),

			manifest.WorkCounts{
				Attempts:  1,
				Completed: 1,
			},
		)
		explicit, err := renderTreesForTest(t.Context(), t,
			[]Tree{
				{
					ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
					Path:     filepath.Join(root, entry),
					RepoRoot: root,
					SelfURLs: []string{selfURL},
				},
			},
			cfg,
		)
		assert.NoError(t, err)
		assert.FatalIf(t, len(explicit) != 1, "entry lost completed result: %+v", explicit)
		{
			delta := cmp.Diff(
				run.Result,
				explicit[0].Result,
				cmpopts.IgnoreUnexported(
					Result{},
					manifest.Kustomization{},
					manifest.HelmRelease{},
				),
				cmpopts.IgnoreFields(
					Result{},
					"Work",
				),
			)
			assert.FatalIf(t, delta != "", "%v", delta)
		}
		for recordIndex := range run.Result.Work {
			record := &run.Result.Work[recordIndex]
			assert.Equal(t, record.Key.Tree, run.ID)
		}
		for recordIndex := range explicit[0].Result.Work {
			record := &explicit[0].Result.Work[recordIndex]
			assert.Equal(t, record.Key.Tree, explicit[0].ID)
		}
		for _, obj := range explicit[0].store.ListObjects("", "") {
			got, gotOK := run.store.GetStatus(obj.Named())
			want, wantOK := explicit[0].store.GetStatus(obj.Named())
			assert.Equal(t, gotOK, wantOK)
			assert.Equal(t, got, want)
		}
		docs := outputByParent(run.Result.Manifests)[id]
		assert.FatalIf(
			t,
			len(docs) != 1 || docs[0]["data"].(map[string]any)["value"] != []string{"first", "second"}[i],
			"cluster %s lost Helm values: %v",
			entry,
			docs,
		)
		stale := slices.DeleteFunc(
			slices.Clone(run.Result.Warnings),
			func(w manifest.Warning) bool { return w.Category != manifest.WarnStaleValues },
		)
		assert.FatalIf(
			t,
			len(stale) != 1 || stale[0].Resource != id || stale[0].Count != 1,
			"cluster %s lost warning ownership: %+v",
			entry,
			run.Result.Warnings,
		)
		warnings = append(warnings, stale)
	}
	assert.Diff(t, warnings[0], warnings[1])
	assert.FatalIf(
		t,
		runs[0].store == runs[1].store || runs[0].tasks == runs[1].tasks,
		"%v",
		"clusters shared mutable execution state",
	)
	first, firstOK := runs[0].store.Get[*manifest.HelmRelease](id)
	second, secondOK := runs[1].store.Get[*manifest.HelmRelease](id)
	assert.FatalIf(t, !firstOK || !secondOK || first == second, "%v", "clusters shared their HelmRelease object")
	updated := first.Clone()
	updated.Values["value"] = "changed"
	runs[0].store.AddObject(updated)
	assert.Equal(t, second.Values["value"], any("second"))
	assert.Equal(t, outputByParent(runs[1].Result.Manifests)[id][0]["data"].(map[string]any)["value"], any("second"))
}

func TestRenderTrees_ClusterSecretAndDependencyIsolation(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	for _, entry := range []string{"alpha", "omega"} {
		testutil.WriteFile(t, root, entry+"/kustomization.yaml", manifesttest.Resources("objects.yaml"))
		owner := manifesttest.Kustomization("apps", "read-secret", "./shared/secret")
		owner.Spec.PostBuild = manifesttest.SubstituteFrom("Secret", "credentials")
		ownerOwner := manifesttest.Kustomization("apps", "wait-ready", "./shared/dependent")
		ownerOwner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "ready"}}
		objects := manifesttest.Manifests(
			manifesttest.Kustomization("apps", "shared", "./shared/app"),
			owner,
			ownerOwner,
		)
		if entry == "omega" {
			objects += "---\n" + manifesttest.Manifests(
				&corev1.Secret{
					Name:       "credentials",
					Namespace:  "apps",
					StringData: map[string]string{"TOKEN": "omega-only"},
				},
				manifesttest.Kustomization("apps", "ready", "./shared/ready"),
			)
		}
		testutil.WriteFile(t, root, entry+"/objects.yaml", objects)
	}
	for _, name := range []string{"app", "secret", "dependent"} {
		testutil.WriteFile(t, root, "shared/"+name+"/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		value := "stable"
		if name == "secret" {
			value = "${TOKEN}"
		}
		testutil.WriteManifests(
			t,
			root,
			"shared/"+name+"/cm.yaml",
			manifesttest.ConfigMap("apps", name+"-output", map[string]string{"value": value}),
		)
	}
	testutil.WriteFile(t, root, "shared/ready/kustomization.yaml", manifesttest.Resources())
	runs, err := renderTreesForTest(t.Context(), t,
		[]Tree{
			{
				ID: manifest.TreeID{
					Cluster: "alpha",
					Side:    manifest.TreeHead,
				},
				RepoRoot: root,
				Path: filepath.Join(
					root,
					"alpha",
				),
			},
			{
				ID: manifest.TreeID{
					Cluster: "omega",
					Side:    manifest.TreeHead,
				},
				RepoRoot: root,
				Path: filepath.Join(
					root,
					"omega",
				),
			},
		},
		Config{
			RecordWork:  true,
			Concurrency: 2,
		},
	)
	assert.FatalIf(
		t,
		err == nil || len(runs) != 2 || runs[0].Orchestrator == nil || runs[1].Orchestrator == nil,
		"collection lost isolated partial results: %+v %v",
		runs,
		err,
	)
	assert.Equal(t, runs[0].ID.Cluster, manifest.ClusterID("alpha"))
	assert.Equal(t, runs[1].ID.Cluster, manifest.ClusterID("omega"))
	secret := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "apps", Name: "credentials"}
	ready, readSecret, waitReady := testutil.KustomizationID(
		"apps",
		"ready",
	), testutil.KustomizationID(
		"apps",
		"read-secret",
	), testutil.KustomizationID(
		"apps",
		"wait-ready",
	)
	assert.FatalIf(t, runs[0].store.GetObject(secret) != nil || runs[0].store.GetObject(ready) != nil ||
		!slices.Contains(
			runs[0].Result.Blocked[waitReady],
			ready,
		), "another cluster satisfied missing inputs: failed=%v blocked=%v", runs[0].Result.Failed, runs[0].Result.Blocked)
	assert.FatalIf(
		t,
		len(outputByParent(runs[0].Result.Manifests)[waitReady]) != 0,
		"missing dependency emitted %s",
		waitReady,
	)
	{
		docs := outputByParent(runs[0].Result.Manifests)[readSecret]
		assert.FatalIf(t, len(docs) != 0 ||
			!slices.Contains(
				runs[0].Result.Blocked[readSecret],
				secret,
			), "another cluster satisfied the required Secret: docs=%v blocked=%v", docs, runs[0].Result.Blocked)
	}
	for _, w := range runs[1].Result.Warnings {
		assert.FatalIf(
			t,
			w.Category == manifest.WarnUnresolvedSubstitution,
			"missing-secret warning crossed clusters: %+v",
			w,
		)
	}
	for _, id := range []manifest.NamedResource{readSecret, waitReady} {
		status, ok := runs[1].store.GetStatus(id)
		assert.FatalIf(t, !ok || status.Status != store.StatusReady, "healthy cluster lost %s: %+v", id, status)
	}
	assert.NoError(t, runs[1].Err)
	assert.Equal(t, len(runs[1].Result.Failed), 0)
	assert.Equal(
		t,
		outputByParent(runs[1].Result.Manifests)[readSecret][0]["data"].(map[string]any)["value"],
		any("omega-only"),
	)
	var shared manifest.WorkCounts
	for _, run := range runs {
		for recordIndex := range run.Result.Work {
			record := &run.Result.Work[recordIndex]
			assert.Equal(t, record.Key.Tree, run.ID)
		}
		shared.Add(new(workCounts(run.Result.Work, testutil.KustomizationID("apps", "shared"), manifest.WorkKustomize)))
	}
	assert.Equal(t, shared, manifest.WorkCounts{Attempts: 1, Completed: 1})
	assert.Equal(t, workCounts(runs[0].Result.Work, readSecret, manifest.WorkKustomize), manifest.WorkCounts{})
	assert.Equal(t, workCounts(runs[0].Result.Work, waitReady, manifest.WorkKustomize), manifest.WorkCounts{})
	assert.Equal(
		t,
		workCounts(runs[1].Result.Work, readSecret, manifest.WorkSubstitution),
		manifest.WorkCounts{Attempts: 1, Completed: 1},
	)
}
