package orchestrator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"testing/synctest"
	"time"

	"sigs.k8s.io/kustomize/api/types"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/baseline"
	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/engine/discovery"
	"github.com/home-operations/flate/internal/engine/schedule"
	src "github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest // Subtests share a synctest bubble and cannot run in parallel.
func TestRenderTrees_CancellationJoinsBeforeCacheClose(t *testing.T) {
	t.Run(
		"discovery_failure",
		func(t *testing.T) { testRenderTreesCancellationJoinsBeforeCacheCloseDiscoveryFailure(t) },
	)
	for _, workers := range []int{2, 16} {
		for _, headOnly := range []bool{false, true} {
			for _, tc := range []struct {
				backing  string
				injected bool
			}{{"memory", true}, {"disk", true}, {"disk", false}} {
				t.Run(
					fmt.Sprintf("workers_%d/head_only_%t/%s/injected_%t", workers, headOnly, tc.backing, tc.injected),
					func(t *testing.T) {
						testRenderTreesCancellationJoinsBeforeCacheCloseCase(
							t,
							testRenderTreesCancellationJoinsBeforeCacheCloseCaseInputs{
								workers:  &workers,
								headOnly: &headOnly,
								tc:       &tc,
							},
						)
					},
				)
			}
		}
	}
	t.Run("head-only-paired", func(t *testing.T) {
		testRenderTreesCancellationJoinsBeforeCacheCloseCase(
			t,
			testRenderTreesCancellationJoinsBeforeCacheCloseCaseInputs{
				workers: new(2), headOnly: new(true), comparison: true,
				tc: &struct {
					backing  string
					injected bool
				}{backing: "memory", injected: true},
			},
		)
	})
	t.Run("http-bootstrap", func(t *testing.T) { testRenderTreesCancellationJoinsBeforeCacheCloseHTTPBootstrap(t) })
}

type countedNodeController struct {
	reconcileController

	calls, admitted map[manifest.NamedResource]*atomic.Int64
}

type reconcileController interface {
	CompleteOrphan(manifest.NamedResource, string) bool
	Owns(manifest.NamedResource) bool
	ReconcileNode(context.Context, manifest.NamedResource, manifest.DrainLevel, schedule.Result) *base.Execution
	PreviousRender(
		context.Context,
		manifest.BaseManifest,
		schedule.Result,
	) base.History
}

func (c countedNodeController) ReconcileNode(
	ctx context.Context,
	id manifest.NamedResource,
	level manifest.DrainLevel,
	previous schedule.Result,
) *base.Execution {
	c.calls[id].Add(1)
	execution := c.reconcileController.ReconcileNode(ctx, id, level, previous)
	if execution != nil && execution.Reads.Admitted() {
		c.admitted[id].Add(1)
	}
	return execution
}

type countedChartFetcher struct {
	chart      string
	charts     map[manifest.NamedResource]string
	incomplete bool
	calls      atomic.Int64
}

func (f *countedChartFetcher) Fetch(
	_ context.Context,
	object manifest.BaseManifest,
	_ *store.ReadSet,
	_ *sourcecache.Policy,
) (src.PreparedFetch, error) {
	return src.PreparedFetch{
		Fetch: func(ctx context.Context, local *store.SourceArtifact) (*store.SourceArtifact, error) {
			if local != nil {
				return local, ctx.Err()
			}

			f.calls.Add(1)
			const digest = "sha256:ff3d3e14728f75476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8"
			chart := f.chart
			if selected := f.charts[object.Named()]; selected != "" {
				chart = selected
			}
			artifact, _, err := baseline.Directories{}.Admit(ctx, chart, chart, manifest.WorkScope{})
			if err != nil {
				return nil, err
			}
			artifact.Kind, artifact.Digest, artifact.Revision, artifact.Key = manifest.KindOCIRepository, digest, "1.0.0@"+digest, digest
			artifact.Provider = store.ProviderFetch
			if f.incomplete {
				artifact.ContentFingerprint = nil
			}
			return artifact, nil
		},
	}, nil
}

func TestRender_DeclarationOnlyExcludesUnrelatedWork(t *testing.T) {
	t.Parallel()
	roots := [2]string{testutil.TempDir(t), testutil.TempDir(t)}
	for side, root := range roots {
		writeCluster(t, root, "same", "same")
		owner := manifesttest.KustomizationFrom(
			"flux-system",
			"app-a",
			"./apps/app-a",
			manifesttest.GitSource("flux-system", "flux-system"),
		)
		owner.Spec.Interval.Duration = time.Duration(side+1) * time.Hour
		testutil.WriteManifests(t, root, "ks-a.yaml", owner)
		testutil.WriteFile(
			t,
			root,
			"kustomization.yaml",
			manifesttest.Resources("ks-a.yaml", "ks-b.yaml", "chart.yaml", "release.yaml"),
		)
		testutil.WriteFile(
			t,
			root,
			"chart.yaml",
			manifesttest.YAML(
				&sourcev1.OCIRepository{
					Name:      "unrelated-chart",
					Namespace: "flux-system",
					Spec: sourcev1.OCIRepositorySpec{
						URL:       "oci://fixture.invalid/chart",
						Reference: &sourcev1.OCIRepositoryRef{Tag: "1.0.0"},
					},
				},
			),
		)
		testutil.WriteManifests(
			t,
			root,
			"release.yaml",
			&helmv2.HelmRelease{
				Name:      "unrelated-release",
				Namespace: "flux-system",
				Spec: helmv2.HelmReleaseSpec{
					Interval: metav1.Duration{Duration: time.Hour},
					ChartRef: &helmv2.CrossNamespaceSourceReference{
						Kind: sourcev1.OCIRepositoryKind,
						Name: "unrelated-chart",
					},
				},
			},
		)
	}
	chart := t.TempDir()
	testutil.WriteFile(t, chart, "fixture/Chart.yaml", manifesttest.ChartMetadata("fixture", "1.0.0"))
	testutil.WriteManifests(t, chart, "fixture/templates/cm.yaml", manifesttest.ConfigMap("", "from-chart", nil))
	inputs := [2]*store.SourceArtifact{testDirectoryInput(t, roots[0]), testDirectoryInput(t, roots[1])}
	changes, err := change.Detect(t.Context(), inputs[0], inputs[1], change.DetectConfig{})
	assert.NoError(t, err)
	assert.Diff(t, changes.Paths(), []string{"ks-a.yaml"})
	for side, root := range roots {
		for _, changedOnly := range []bool{false, true} {
			t.Run(fmt.Sprintf("side_%d/changed_%t", side, changedOnly), func(t *testing.T) {
				t.Parallel()
				testRenderDeclarationOnlyExcludesUnrelatedWorkCase(
					t,
					testRenderDeclarationOnlyExcludesUnrelatedWorkCaseInputs{
						chart:       &chart,
						inputs:      &inputs,
						changes:     &changes,
						side:        &side,
						root:        &root,
						changedOnly: &changedOnly,
					},
				)
			},
			)
		}
	}
}

func TestWithReaders_ZeroBinding(t *testing.T) {
	t.Parallel()
	entry := manifest.NewEntryKustomization(manifest.BootstrapSourceID, ".", manifest.NamedResource{}).Named()
	index := &manifest.DiscoveryIndex{
		Readers: map[string][]manifest.FileReader{"root.yaml": {{Reader: entry, Source: manifest.BootstrapSourceID}}},
	}
	for _, pair := range [][2]discovery.Binding{{{}, {Producer: entry}}, {{Producer: entry}, {}}, {{}, {}}} {
		indexes := [2]*manifest.DiscoveryIndex{}
		files := [2][]string{}
		for side, binding := range pair {
			if binding.Producer != (manifest.NamedResource{}) {
				copyIndex := *index
				copyIndex.ProducerKeys = map[manifest.NamedResource]manifest.NamedResource{entry: entry}
				indexes[side] = &copyIndex
				files[side] = []string{"root.yaml"}
			}
		}
		changes, err := detectChanges(t, files[0], files[1]).WithReaders(t.Context(), indexes,
			[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{})
		assert.NoError(t, err)
		want := map[manifest.NamedResource]change.InputChange{}
		if pair[0].Producer != (manifest.NamedResource{}) || pair[1].Producer != (manifest.NamedResource{}) {
			want[entry] = change.InputChange{File: "root.yaml"}
		}
		assert.Diff(t, maps.Collect(changes.Inputs(manifest.NamedResource{})), want)
		assert.Diff(
			t,
			index.Readers["root.yaml"],
			[]manifest.FileReader{{Reader: entry, Source: manifest.BootstrapSourceID}},
		)
	}
}

func TestRenderTrees_EntryQualificationTransitions(t *testing.T) {
	t.Parallel()

	for _, pair := range [][2]string{{"discovery", "discovery"}, {"discovery", "package"}, {"package", "discovery"}, {"authored", "discovery"}, {"discovery", "authored"}} {
		t.Run(pair[0]+" to "+pair[1], func(t *testing.T) {
			t.Parallel()
			testRenderTreesEntryQualificationTransitionsCase(
				t,
				&pair,
			)
		},
		)
	}
}

func testRenderTreesCancellationJoinsBeforeCacheCloseDiscoveryFailure(t *testing.T) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		headEntered := make(chan struct{})
		failure := errors.New("baseline discovery failed")
		baseInput := &store.SourceArtifact{
			Provider:  store.ProviderInput,
			LocalPath: t.TempDir(),
			FS: &joinedTreeFS{acquire: func() error {
				<-release
				return failure
			}},
			Warnings: []manifest.Warning{{Category: manifest.WarnBaselineStatusUnavailable, Message: "base warning"}},
		}
		headFailure := errors.New("head discovery failed")
		headInput := &store.SourceArtifact{
			Provider:  store.ProviderInput,
			LocalPath: t.TempDir(),
			FS: &joinedTreeFS{acquire: func() error {
				close(headEntered)
				return headFailure
			}},
			Warnings: []manifest.Warning{{Category: manifest.WarnBaselineStatusUnavailable, Message: "head warning"}},
		}
		var baseRef, head Rendered
		done := make(chan error, 1)
		go func() {
			var err error
			runs, runErr := renderTreesForTest(t.Context(), t, []Tree{
				{
					ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
					Input:           baseInput,
					ExternalChanges: detectChanges(t, nil, nil),
				},
				{
					ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
					Input:           headInput,
					ExternalChanges: detectChanges(t, nil, nil),
				},
			}, Config{Concurrency: 2, HeadOnly: true})
			err = runErr
			if len(runs) != 2 {
				t.Errorf("missing diagnostic sides: %v", err)
			} else {
				baseRef, head = runs[0], runs[1]
			}
			done <- err
		}()
		synctest.Wait()
		select {
		case <-headEntered:
		default:
			t.Error("head planning did not start while base planning waited")
		}
		close(release)
		err := <-done
		assert.FatalIf(
			t,
			!errors.Is(err, failure) || strings.Count(err.Error(), failure.Error()) != 1,
			"discovery cause lost or duplicated: %v",
			err,
		)
		for i, side := range []Rendered{baseRef, head} {
			assert.Equal(t, errors.Is(side.Err, []error{failure, headFailure}[i]), true)
			assert.FatalIf(t, side.Orchestrator != nil || side.Result == nil ||
				len(
					side.Result.Manifests,
				)+len(
					side.Result.Failed,
				) != 0, "failed preparation exposed content: %+v", side)
		}
	})
}

type testRenderTreesCancellationJoinsBeforeCacheCloseCaseInputs struct {
	workers    *int
	headOnly   *bool
	comparison bool
	tc         *struct {
		backing string

		injected bool
	}
}

func testRenderTreesCancellationJoinsBeforeCacheCloseCase(
	t *testing.T,
	testCaseInput testRenderTreesCancellationJoinsBeforeCacheCloseCaseInputs,
) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) { testRenderTreesCancellationCaseBubble(t, testCaseInput) })
}

func testRenderTreesCancellationJoinsBeforeCacheCloseHTTPBootstrap(t *testing.T) {
	t.Helper()
	for _, tc := range []struct{ headOnly, injected bool }{{false, false}, {false, true}, {true, false}, {true, true}} {
		t.Run(fmt.Sprintf("head_only_%t/injected_%t", tc.headOnly, tc.injected), func(t *testing.T) {
			testRenderTreesCancellationJoinsBeforeCacheCloseHTTPBootstrapCase(
				t,
				testRenderTreesCancellationJoinsBeforeCacheCloseHTTPBootstrapCaseInputs{tc: &tc},
			)
		},
		)
	}
}

type testRenderDeclarationOnlyExcludesUnrelatedWorkCaseInputs struct {
	chart       *string
	inputs      *[2]*store.SourceArtifact
	changes     **change.Set
	side        *int
	root        *string
	changedOnly *bool
}

func testRenderDeclarationOnlyExcludesUnrelatedWorkCase(
	t *testing.T,
	testCaseInput testRenderDeclarationOnlyExcludesUnrelatedWorkCaseInputs,
) {
	t.Helper()

	tree := Tree{
		Path:     (*testCaseInput.root),
		RepoRoot: (*testCaseInput.root),
		Input:    testCaseInput.inputs[(*testCaseInput.side)],
		ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide((*testCaseInput.side))},
	}
	if *testCaseInput.changedOnly {
		tree.BaseInput, tree.ExternalChanges = testCaseInput.inputs[1-(*testCaseInput.side)], (*testCaseInput.changes)
	}
	o, err := newTestOrchestrator(t, tree, Config{Concurrency: 2})
	assert.NoError(t, err)
	fetcher := &countedChartFetcher{chart: (*testCaseInput.chart)}
	o.src.Fetchers[manifest.KindOCIRepository] = fetcher
	assert.NoError(t, o.bootstrap(t.Context()))
	ids := []manifest.NamedResource{
		o.entryBinding.Producer,
		testutil.KustomizationID("flux-system", "app-a"),
		testutil.KustomizationID("flux-system", "app-b"),
		{
			Group:     manifest.HelmReleaseDomain,
			Kind:      manifest.KindHelmRelease,
			Namespace: "flux-system",
			Name:      "unrelated-release",
		},
	}
	calls, admitted := map[manifest.NamedResource]*atomic.Int64{}, map[manifest.NamedResource]*atomic.Int64{}
	for _, id := range ids {
		calls[id], admitted[id] = new(atomic.Int64), new(atomic.Int64)
	}
	o.controllers.Kustomization = countedNodeController{o.ksc, calls, admitted}
	o.controllers.HelmRelease = countedNodeController{o.hrc, calls, admitted}
	runErr := o.run(t.Context())
	assert.NoError(t, runErr)
	for _, id := range ids {
		t.Logf("work %s calls=%d admitted=%d", id, calls[id].Load(), admitted[id].Load())
	}
	t.Logf("chart acquisitions=%d", fetcher.calls.Load())
	if *testCaseInput.changedOnly {
		assert.Equal(t, admitted[ids[2]].Load(), int64(0))
		assert.Equal(t, admitted[ids[3]].Load(), int64(0))
		assert.Equal(t, fetcher.calls.Load(), int64(0))
		assert.Equal(t, o.store.GetArtifact(ids[2], store.ArtifactContent), store.Artifact(nil))
		assert.Equal(t, o.store.GetArtifact(ids[3], store.ArtifactContent), store.Artifact(nil))
	} else {
		assert.Equal(t, admitted[ids[2]].Load(), int64(1))
		assert.FatalIf(
			t,
			admitted[ids[3]].Load() < 1,
			"%v",
			"full-render control did not reconcile the release",
		)
		assert.Equal(t, fetcher.calls.Load(), int64(1))
	}
	assert.Equal(t, admitted[ids[0]].Load(), int64(1))
	assert.Equal(t, admitted[ids[1]].Load(), int64(1))
	result, err := o.collectResult(t.Context(), runErr)
	t.Cleanup(result.Close)
	assert.NoError(t, err)
	var interval any
	for _, batch := range result.Manifests {
		for _, doc := range batch.Documents {
			metadata, _ := doc["metadata"].(map[string]any)
			if doc["kind"] == manifest.KindKustomization && metadata["name"] == "app-a" {
				interval = doc["spec"].(map[string]any)["interval"]
			}
		}
	}
	assert.Equal(t, interval, any((time.Duration(*testCaseInput.side+1) * time.Hour).String()))
}

func testRenderTreesEntryQualificationTransitionsCase(
	t *testing.T,
	testCaseInput *[2]string,
) {
	t.Helper()

	var trees []Tree
	if len(*testCaseInput) > 0 {
		trees = make([]Tree, 0, len(*testCaseInput))
	}
	for side, qualification := range *testCaseInput {
		root := testutil.TempDir(t)
		testutil.WriteFile(
			t,
			root,
			"Taskfile.yaml",
			manifesttest.YAML(
				map[string]any{"version": "3", "tasks": map[string]any{"build": map[string][]bool{"cmds": {true}}}},
			),
		)
		for _, name := range []string{"a", "b"} {
			testutil.WriteManifests(
				t,
				root,
				"clusters/ks-"+name+".yaml",
				manifesttest.Kustomization("apps", name, "./workload/"+name),
			)
			testutil.WriteFile(t, root, "workload/"+name+"/kustomization.yaml", manifesttest.Resources("cm.yaml"))
			testutil.WriteFile(
				t,
				root,
				"workload/"+name+"/cm.yaml",
				manifesttest.YAML(manifesttest.ConfigMap("", name, map[string]string{"side": strconv.Itoa(side)})),
			)
		}
		if qualification == "package" {
			testutil.WriteFile(
				t,
				root,
				"clusters/kustomization.yaml",
				manifesttest.Resources("ks-a.yaml", "ks-b.yaml"),
			)
		}
		if qualification == "authored" {
			assert.NoError(t, os.Remove(filepath.Join(root, "Taskfile.yaml")))
			testutil.WriteManifests(
				t,
				root,
				"clusters/owner.yaml",
				manifesttest.Kustomization("apps", "root-owner", "./clusters"),
			)
		}
		trees = append(
			trees,
			Tree{
				ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
				Path:     filepath.Join(root, "clusters"),
				RepoRoot: root,
			},
		)
	}
	var previous []byte
	for range 2 {
		runs, err := renderTreesForTest(t.Context(), t, trees, Config{Concurrency: 2})
		assert.NoError(t, err)
		assert.Equal(t, len(runs), 2)
		for side, run := range runs {
			qualified := testCaseInput[side] != "discovery"
			assert.Equal(t, run.entryBinding != (discovery.Binding{}), qualified)
			assert.Diff(t, configMapNames(run.Result), map[string]bool{"a": true, "b": true})
		}
		projectedResults0, projectionErrors0 := Select(
			runs,
			nil,
			[]manifest.NamedResource{testutil.KustomizationID("", "")},
			nil,
		)
		selected, err, _ := projectedResults0, projectionErrors0.Selected, projectionErrors0.Remaining
		assert.NoError(t, err)
		assert.Equal(t, len(selected), 2)
		for side, selection := range selected {
			wantKeys := 0
			if testCaseInput[side] != "discovery" {
				wantKeys = 1
			}
			assert.Equal(t, len(maps.Collect(selection.Bindings.All())), wantKeys)
			assert.Equal(t, len(selection.Unavailable), 0)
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
		}, SelectedErr: nil}}, diff.Options{Format: diff.FormatJSON})
		var comparisonOutput1 bytes.Buffer
		writeErr1 := comparison1.Write(&comparisonOutput1, nil)
		body, _, notes, err := comparisonOutput1.Bytes(), comparison1.Groups[0].Warnings, comparison1.Groups[0].Suppressed, errors.Join(
			preparationErr1,
			writeErr1,
		)
		assert.NoError(t, err)
		assert.Equal(t, len(notes), 0)
		if previous != nil {
			assert.Equal(t, string(body), string(previous))
		}
		previous = body
	}
}

type testRenderTreesCancellationJoinsBeforeCacheCloseHTTPBootstrapCaseInputs struct {
	tc *struct {
		headOnly bool
		injected bool
	}
}

func cancellationSourceFiles(i int, comparison bool) fstest.MapFS {
	files := fstest.MapFS{
		"kustomization.yaml": {Data: []byte(manifesttest.Resources("flux.yaml"))},
		"flux.yaml": manifesttest.ManifestFile(
			manifesttest.KustomizationFrom("apps", "owner", "./app", manifesttest.GitSource("", "cluster")),
		),
		"app/kustomization.yaml": {
			Data: []byte(
				manifesttest.YAML(
					types.Kustomization{
						ConfigMapGenerator: []types.ConfigMapArgs{{Name: "held", FileSources: []string{"payload.txt"}}},
					},
				),
			),
		},
		"app/payload.txt": {Data: fmt.Appendf(nil, "fixture-%d", i)},
	}
	if comparison {
		files["app/kustomization.yaml"].Data = append(files["app/kustomization.yaml"].Data,
			manifesttest.Resources("operand.yaml")...)
		files["app/operand.yaml"] = &fstest.MapFile{
			Data: []byte(manifesttest.YAML(manifesttest.Kustomization("apps", "operand", ""))),
		}
	}
	return files
}

func testRenderTreesCancellationCaseBubble(
	t *testing.T,
	testCaseInput testRenderTreesCancellationJoinsBeforeCacheCloseCaseInputs,
) {
	t.Helper()

	root := ""
	if testCaseInput.tc.backing == "disk" {
		root = testutil.TempDir(t)
	}
	owner, err := sourcecache.New(t.Context(), root)
	assert.NoError(t, err)
	externalShare := true
	t.Cleanup(func() {
		if externalShare {
			assert.NoError(t, owner.Close())
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	release := make(chan struct{})
	defer close(release)
	active, wantOrigErrors := 2, 1
	if *testCaseInput.headOnly && !testCaseInput.comparison {
		active, wantOrigErrors = 1, 0
	}
	entered, canceled, completed := make(
		chan struct{},
		2,
	), make(
		chan struct{},
		2,
	), make(
		chan struct{},
		2,
	)
	inputs := [2]*store.SourceArtifact{}
	for i := range inputs {
		files := cancellationSourceFiles(i, testCaseInput.comparison)
		input := &joinedTreeFS{payloadPath: "app/payload.txt", FS: files}
		input.acquire = func() error {
			_, _, _, localErr := owner.Blob(
				ctx,
				sourcecache.BlobKey{Content: fmt.Sprintf("held-input-%d", i)},
				&sourcecache.Policy{},
				func(_ context.Context, _ sourcecache.ProducerInput) (sourcecache.ProducerResult, error) {
					entered <- struct{}{}
					<-ctx.Done()
					canceled <- struct{}{}
					<-release
					completed <- struct{}{}
					return sourcecache.ProducerResult{}, ctx.Err()
				},
			)
			return localErr
		}
		inputs[i] = &store.SourceArtifact{LocalPath: t.TempDir(), FS: input}
	}
	cfg := treeConfig{
		CacheDir:    root,
		Concurrency: (*testCaseInput.workers),
		HeadOnly:    (*testCaseInput.headOnly),
		StatusListener: func(id manifest.TreeID, resource manifest.DiagnosticIdentity, status store.StatusInfo) {
			if resource.ID == testutil.KustomizationID("apps", "owner") &&
				status.String() == "resolving dependencies" {
				input := inputs[id.Side].FS.(*joinedTreeFS)
				input.once.Do(func() { input.err = input.acquire() })
			}
		},
		BaseInput:       inputs[0],
		Input:           inputs[1],
		ExternalChanges: detectChanges(t, []string{"app/payload.txt"}, []string{"app/payload.txt"}),
	}
	if testCaseInput.tc.injected {
		cfg.Cache = owner
	}
	done := make(chan error, 1)
	go func() {
		invocation, innerLocalErr := RenderTrees(ctx,
			[]Tree{
				{
					RepoRoot:        inputs[0].LocalPath,
					ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
					Input:           cfg.BaseInput,
					BaseInput:       cfg.Input,
					ExternalChanges: cfg.ExternalChanges,
				},
				{
					RepoRoot:        inputs[1].LocalPath,
					ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
					Input:           cfg.Input,
					BaseInput:       cfg.BaseInput,
					ExternalChanges: cfg.ExternalChanges,
				},
			},
			cfg.Config,
		)
		innerLocalErr = errors.Join(innerLocalErr, invocation.Close())
		done <- innerLocalErr
	}()
	for range active {
		<-entered
	}
	if !testCaseInput.tc.injected {
		assert.NoError(t, owner.Close())
		externalShare = false
	}
	cancel()
	for range active {
		<-canceled
	}
	synctest.Wait()
	select {
	case innerInnerLocalErr := <-done:
		t.Fatalf("render returned before acquisition cleanup: %v", innerInnerLocalErr)
	default:
	}
	if root != "" {
		res, innerInnerInnerLocalErr := sourcecache.Sweep(t.Context(), root, sourcecache.SweepOpts{})
		assert.FatalIf(
			t,
			innerInnerInnerLocalErr == nil && len(res.Errors) == 0,
			"%v",
			"backing released before held acquisitions joined",
		)
	}
	key := sourcecache.BlobKey{Content: "backing-survives"}
	_, _, _, err = owner.Blob(
		t.Context(),
		key,
		&sourcecache.Policy{MaxAge: time.Hour},
		func(_ context.Context, w sourcecache.ProducerInput) (sourcecache.ProducerResult, error) {
			_, innerInnerInnerInnerLocalErr := io.WriteString(w, "live")
			return sourcecache.ProducerResult{}, innerInnerInnerInnerLocalErr
		},
	)
	assert.NoError(t, err)

	for range active {
		release <- struct{}{}
	}
	testRenderTreesCancellationJoinedError(t, done, &wantOrigErrors)
	for range active {
		<-completed
	}
	if testCaseInput.tc.injected {
		_, _, _, err = owner.Blob(t.Context(), key, &sourcecache.Policy{MaxAge: time.Hour}, nil)
		assert.NoError(t, err)

		assert.NoError(t, owner.Close())
		externalShare = false
	}
	var reacquired atomic.Int64
	_, _, _, err = owner.Blob(
		ctx,
		sourcecache.BlobKey{Content: "post-close-canceled"},
		&sourcecache.Policy{},
		func(context.Context, sourcecache.ProducerInput) (sourcecache.ProducerResult, error) {
			reacquired.Add(1)
			return sourcecache.ProducerResult{}, nil
		},
	)
	testRenderTreesCancellationClosedOwner(t, err, &reacquired, root)
}

func testRenderTreesCancellationJoinedError(t *testing.T, done <-chan error, wantOrigErrors *int) {
	t.Helper()
	innerInnerInnerInnerInnerLocalErr := <-done
	assert.FatalIf(t, !errors.Is(innerInnerInnerInnerInnerLocalErr, context.Canceled) ||
		strings.Count(innerInnerInnerInnerInnerLocalErr.Error(), "orig snapshot:") != (*wantOrigErrors) ||
		strings.Count(
			innerInnerInnerInnerInnerLocalErr.Error(),
			"current snapshot:",
		) != 1, "joined cancellation lost a side: %v", innerInnerInnerInnerInnerLocalErr)
}

func testRenderTreesCancellationClosedOwner(t *testing.T, err error, reacquired *atomic.Int64, root string) {
	t.Helper()
	if !errors.Is(err, context.Canceled) || reacquired.Load() != 0 {
		t.Fatalf(
			"canceled run acquired after owner close: calls=%d error=%v",
			reacquired.Load(),
			err,
		)
	}
	if root != "" {
		res, err := sourcecache.Sweep(t.Context(), root, sourcecache.SweepOpts{})
		assert.FatalIf(
			t,
			err != nil || len(res.Errors) != 0,
			"joined render retained owner: %+v %v",
			res,
			err,
		)
	}
}
