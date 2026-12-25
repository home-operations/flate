package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	k8sruntime "k8s.io/apimachinery/pkg/runtime"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	corev1 "k8s.io/api/core/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/schedule"

	gogit "github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestBuildChangeFilter_ReclaimsProbes(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"hit", "miss", "error", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			testBuildChangeFilterReclaimsProbesCase(t, &mode)
		},
		)
	}
}

type failedProbeFS struct{ fs.FS }

func (f failedProbeFS) Open(name string) (fs.File, error) {
	return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrPermission}
}

//nolint:paralleltest // The test replaces the process-wide logger.
func TestRender_ChangedPathUsesStaticReaders(t *testing.T) {
	var logs historyLogBuffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"flux/source.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository("apps", "cluster", "https://fixture.invalid/repo"),
		),
	)
	unrelated := testutil.HelmRelease(
		"unrelated",
		"apps",
		"./charts/unrelated",
		manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "cluster"},
	)
	unrelated.Spec.Interval.Duration = 0
	testutil.WriteManifests(t, root, "flux/release.yaml", unrelated)
	testutil.WriteFile(t, root, "charts/unrelated/Chart.yaml", manifesttest.ChartMetadata("unrelated", "0.1.0"))
	testutil.WriteManifests(
		t,
		root,
		"charts/unrelated/templates/output.yaml",
		manifesttest.KustomizationFrom("apps", "emitted", "./apps/unrelated", manifesttest.GitSource("", "cluster")),
	)
	testutil.WriteFile(t, root, "apps/unrelated/kustomization.yaml", manifesttest.Resources("output.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"apps/unrelated/output.yaml",
		manifesttest.ConfigMap("apps", "kustomize-output", nil),
	)
	testutil.WriteFile(t, root, "unclaimed/notes.txt", "changed\n")
	testutil.WriteManifests(
		t,
		root,
		"unclaimed/input.yaml",
		manifesttest.ConfigMap("apps", "unclaimed", map[string]string{"value": "changed"}),
	)
	counts := func() [2]int {
		var renders [2]int
		for line := range bytes.Lines(logs.Bytes()) {
			var event struct {
				Message string `json:"msg"`
				Path    string `json:"path"`
			}
			assert.NoError(t, json.Unmarshal(line, &event))
			if event.Message == "helm: render" {
				renders[0]++
			}
			if event.Message == "kustomize: build" && strings.HasSuffix(event.Path, "apps/unrelated") {
				renders[1]++
			}
		}
		return renders
	}
	tree := Tree{Path: filepath.Join(root, "flux"), RepoRoot: root, SelfURLs: []string{"https://fixture.invalid/repo"}}
	full, err := newTestOrchestrator(t, tree, Config{CacheDir: t.TempDir(), Concurrency: 2})
	assert.NoError(t, err)
	assert.NoError(t, full.bootstrap(t.Context()))
	assert.NoError(t, full.run(t.Context()))
	full.stop()
	assert.Equal(t, counts(), [2]int{1, 1})
	for _, file := range []string{"unclaimed/notes.txt", "unclaimed/input.yaml", "apps/unrelated/output.yaml", "charts/unrelated/templates/output.yaml"} {
		t.Run(filepath.Base(file), func(t *testing.T) {
			testRenderChangedPathUsesStaticReadersCase(
				t,
				testRenderChangedPathUsesStaticReadersCaseInputs{
					logs:   &logs,
					root:   &root,
					counts: &counts,
					tree:   &tree,
					file:   &file,
				},
			)
		},
		)
	}
}

//nolint:paralleltest // The test replaces the process-wide logger.
func TestHistory_RemovedPathSourceQualification(t *testing.T) {
	t.Logf("render persistence reason=%q backing=disk", sourcecache.RenderPersistenceDisabledReason())
	var logs historyLogBuffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	for _, source := range []string{"bootstrap", "foreign"} {
		t.Run(source, func(t *testing.T) {
			testHistoryRemovedPathSourceQualificationCase(
				t,
				testHistoryRemovedPathSourceQualificationCaseInputs{logs: &logs, source: &source},
			)
		},
		)
	}
}

func TestRender_ChangedPathThroughGeneratedSource(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, kind  string
		declaration bool
	}{
		{name: "produced self", kind: manifest.KindGitRepository, declaration: true},
		{name: "missing git", kind: manifest.KindGitRepository},
		{name: "missing oci", kind: manifest.KindOCIRepository},
		{name: "missing bucket", kind: manifest.KindBucket},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assertChangedPathThroughGeneratedSource(t, tc.kind, tc.declaration)
		})
	}
}

func assertChangedPathThroughGeneratedSource(t *testing.T, kind string, declaration bool) {
	t.Helper()
	root := t.TempDir()
	var objects []k8sruntime.Object
	if declaration {
		objects = append(objects, manifesttest.GitRepository("apps", "generated", "https://fixture.invalid/repo"))
	}
	owner := manifesttest.KustomizationFrom(
		"apps",
		"generated",
		"./apps/generated",
		kustomizev1.CrossNamespaceSourceReference{Kind: kind, Name: "generated"},
	)
	objects = append(objects, owner)
	testutil.WriteManifests(
		t,
		root,
		"flux/producer.yaml",
		&fluxopv1.ResourceSet{
			Name:      "producer",
			Namespace: "apps",
			Spec:      fluxopv1.ResourceSetSpec{ResourcesTemplate: manifesttest.Manifests(objects...)},
		},
	)
	testutil.WriteFile(t, root, "apps/generated/kustomization.yaml", manifesttest.Resources("payload.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"apps/generated/payload.yaml",
		manifesttest.ConfigMap("apps", "payload", map[string]string{"value": "changed"}),
	)
	tree := Tree{
		ID:       manifest.TreeID{Cluster: "."},
		Path:     filepath.Join(root, "flux"),
		RepoRoot: root,
		SelfURLs: []string{"https://fixture.invalid/repo"},
	}
	var expected map[string]any
	for _, changed := range []bool{false, true} {
		if changed {
			tree.ExternalChanges = detectChanges(
				t,
				[]string{"apps/generated/payload.yaml"},
				[]string{"apps/generated/payload.yaml"},
			)
		}
		results, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{CacheDir: t.TempDir(), Concurrency: 2})
		assert.NoError(t, err)
		assert.Equal(t, len(results), 1)
		assert.NoError(t, results[0].Err)
		var payload map[string]any
		for _, batch := range results[0].Result.Manifests {
			for _, doc := range batch.Documents {
				metadata := manifest.DocMetadata(doc)
				name := metadata.Name
				if manifest.DocKind(doc) == manifest.KindConfigMap && name == "payload" {
					payload = doc
				}
			}
		}
		assert.Equal(t, payload != nil, true)
		if changed {
			assert.Diff(t, payload, expected)
		} else {
			expected = payload
		}
	}
}

func TestRender_ChangedPathInputFromProjectedComponent(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"flux/source.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository("flux-system", "cluster", "https://fixture.invalid/repo"),
		),
	)
	consumer := manifesttest.KustomizationFrom(
		"flux-system",
		"consumer",
		"./apps/workload",
		manifesttest.GitSource("", "cluster"),
	)
	consumer.Spec.Components = []string{"../../components/settings"}
	consumer.Spec.PostBuild = manifesttest.SubstituteFrom("Secret", "settings")
	consumer.Spec.TargetNamespace = "workload"
	provider := manifesttest.KustomizationFrom(
		"flux-system",
		"provider",
		"./apps/configuration",
		manifesttest.GitSource("", "cluster"),
	)
	provider.Spec.Components = []string{"../../components/settings"}
	provider.Spec.TargetNamespace = "flux-system"
	testutil.WriteManifests(
		t,
		root,
		"flux/producer.yaml",
		&fluxopv1.ResourceSet{
			Name:      "producer",
			Namespace: "flux-system",
			Spec:      fluxopv1.ResourceSetSpec{ResourcesTemplate: manifesttest.Manifests(consumer, provider)},
		},
	)
	testutil.WriteFile(t, root, "apps/workload/kustomization.yaml", manifesttest.Resources("payload.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"apps/workload/payload.yaml",
		manifesttest.ConfigMap("", "payload", map[string]string{"value": "${SETTING}"}),
	)
	testutil.WriteFile(t, root, "apps/configuration/kustomization.yaml", manifesttest.Resources())
	testutil.WriteFile(
		t,
		root,
		"components/settings/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Resources:  []string{"settings.yaml"},
			},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"components/settings/settings.yaml",
		&corev1.Secret{Name: "settings", Data: map[string][]uint8{"SETTING": []byte("value")}},
	)
	tree := Tree{
		ID:       manifest.TreeID{Cluster: "."},
		Path:     filepath.Join(root, "flux"),
		RepoRoot: root,
		SelfURLs: []string{"https://fixture.invalid/repo"},
	}
	var expected map[string]any
	for _, changed := range []bool{false, true} {
		if changed {
			tree.ExternalChanges = detectChanges(
				t,
				[]string{"apps/workload/payload.yaml"},
				[]string{"apps/workload/payload.yaml"},
			)
		}
		results, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{CacheDir: t.TempDir(), Concurrency: 2})
		assert.NoError(t, err)
		assert.Equal(t, len(results), 1)
		if results[0].Err != nil {
			t.Fatalf("changed=%t: %v", changed, results[0].Err)
		}
		var payload map[string]any
		for _, batch := range results[0].Result.Manifests {
			for _, doc := range batch.Documents {
				metadata2 := manifest.DocMetadata(doc)
				name := metadata2.Name
				if manifest.DocKind(doc) == manifest.KindConfigMap && name == "payload" {
					payload = doc
				}
			}
		}
		assert.Equal(t, payload != nil, true)
		if changed {
			assert.Diff(t, payload, expected)
		} else {
			expected = payload
		}
	}
}

func TestRender_ChangedSubstitutedChildPath(t *testing.T) {
	t.Parallel()
	t.Logf("render persistence reason=%q backing=disk", sourcecache.RenderPersistenceDisabledReason())
	root, cacheDir := t.TempDir(), t.TempDir()
	emitter := manifesttest.Kustomization("apps", "emitter", "./producers")
	emitter.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"ROOT": "apps/red"}}
	testutil.WriteManifests(t, root, "flux/emitter.yaml", emitter)
	testutil.WriteFile(t, root, "producers/kustomization.yaml", manifesttest.Resources("child.yaml"))
	testutil.WriteManifests(t, root, "producers/child.yaml", manifesttest.Kustomization("apps", "child", "./${ROOT}"))
	testutil.WriteFile(t, root, "apps/red/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	write := func(value string) {
		testutil.WriteManifests(
			t,
			root,
			"apps/red/cm.yaml",
			manifesttest.ConfigMap("apps", "payload", map[string]string{"value": value}),
		)
	}
	tree := Tree{Path: filepath.Join(root, "flux"), RepoRoot: root}
	run := func(input Tree, dir string) *Result {
		t.Helper()
		o, err := newTestOrchestrator(t, input, Config{CacheDir: dir, Concurrency: 2})
		assert.FatalIf(t, err != nil, "%v", err)
		defer o.stop()
		{
			localErr := o.bootstrap(t.Context())
			assert.FatalIf(t, localErr != nil, "%v", localErr)
		}
		result, err := o.collectResult(t.Context(), o.run(t.Context()))
		t.Cleanup(result.Close)
		assert.FatalIf(t, err != nil, "%v", err)
		return result
	}
	payload := func(result *Result) map[string]any {
		for _, batch := range result.Manifests {
			for _, doc := range batch.Documents {
				if manifest.DocIdentity(
					doc,
				) == (manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "payload", Namespace: "apps"}) {
					return doc
				}
			}
		}
		return nil
	}
	write("before")
	assert.FatalIf(t, payload(run(tree, cacheDir)) == nil, "%v", "warm-up omitted the child output")
	write("after")
	oracle := payload(run(tree, t.TempDir()))
	assert.FatalIf(t, oracle == nil, "%v", "full-build oracle omitted the child output")
	tree.ExternalChanges = detectChanges(t, []string{"apps/red/cm.yaml"}, []string{"apps/red/cm.yaml"})
	actual := payload(run(tree, cacheDir))
	assert.FatalIf(
		t,
		!manifest.ValueEqual(actual, oracle),
		"changed-only output differs from full build: got=%v want=%v",
		actual,
		oracle,
	)
}

func testBuildChangeFilterReclaimsProbesCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	root, cacheDir := t.TempDir(), t.TempDir()
	testutil.WriteFile(t, root, "flux/kustomization.yaml", manifesttest.Resources("emitter.yaml"))
	testutil.WriteManifests(t, root, "flux/emitter.yaml", manifesttest.Kustomization("apps", "emitter", "./apps"))
	testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, root, "apps/cm.yaml", manifesttest.ConfigMap("apps", "output", nil))
	tree := Tree{Path: filepath.Join(root, "flux"), RepoRoot: root}
	cfg := Config{CacheDir: cacheDir, Concurrency: 2, RecordWork: true}
	if (*testCaseInput) == "hit" {
		warm, err := newTestOrchestrator(t, tree, cfg)
		assert.NoError(t, err)
		assert.NoError(t, warm.bootstrap(t.Context()))
		assert.NoError(t, warm.run(t.Context()))
		warm.stop()
	}
	tree.ExternalChanges = detectChanges(t, []string{"flux/emitter.yaml"}, []string{"flux/emitter.yaml"})
	current, err := newTestOrchestrator(t, tree, cfg)
	assert.NoError(t, err)
	t.Cleanup(func() { current.stop() })
	err = current.prepareBootstrap(t.Context())
	assert.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	source := *current.store.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
	if (*testCaseInput) == "error" {
		source.FS = failedProbeFS{source.FS}
	}
	current.store.SetArtifact(manifest.BootstrapSourceID, &source)
	owner := testutil.KustomizationID("apps", "emitter")
	current.store.AddObject(
		&manifest.Kustomization{Name: owner.Name, Namespace: owner.Namespace, Path: "./apps"},
	)
	if (*testCaseInput) == "cancel" {
		ctx = cancelHistoryProbe(ctx, current, owner, cancel)
	}
	released := func() <-chan struct{} {
		declaration := current.store.GetObject(owner).(*manifest.Kustomization)
		done := make(chan struct{})
		runtime.AddCleanup(declaration, func(done chan struct{}) { close(done) }, done)
		err := current.prepareInvocation(ctx)
		if (*testCaseInput) == "cancel" && persistent {
			assert.Equal(t, errors.Is(err, context.Canceled), true)
			assert.Equal(t, errors.Is(ctx.Err(), context.Canceled), true)
			assert.Equal(t, len(selectionNamesForTest(current.selection, current.store, current.index)) == 0, true)
		} else {
			assert.NoError(t, err)
			assert.NoError(t, ctx.Err())
		}
		if !persistent {
			reads := &store.ReadSet{}
			reads.Init(current.store, owner, nil)
			defer reads.Retire()
			preparedHistory449 := current.controllers.PreviousRender(ctx, declaration, schedule.Result{})
			if preparedHistory449.Assessment != nil {
				defer preparedHistory449.Assessment.Close()
			}
			records, narrow := preparedHistory449.Records, preparedHistory449.Complete
			assert.Equal(t, records == nil, true)
			assert.Equal(t, narrow, false)
			assert.NoError(t, ctx.Err())
		}
		current.store.DeleteObject(owner)
		current.sweepProbes(false)
		return done
	}()
	for id := range current.store.Sweep() {
		t.Fatalf("preselection retained a live input for %s", id)
	}
	runtime.GC()
	wait, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	select {
	case <-released:
	case <-wait.Done():
		t.Fatal("preselection retained a retired probe declaration before Run")
	}
	runtime.KeepAlive(current)
}

type testRenderChangedPathUsesStaticReadersCaseInputs struct {
	logs   *historyLogBuffer
	root   *string
	counts *func() [2]int
	tree   *Tree
	file   *string
}

func testRenderChangedPathUsesStaticReadersCase(
	t *testing.T,
	testCaseInput testRenderChangedPathUsesStaticReadersCaseInputs,
) {
	t.Helper()
	testCaseInput.tree.ExternalChanges = detectChanges(
		t,
		[]string{(*testCaseInput.file)},
		[]string{(*testCaseInput.file)},
	)

	for range 2 {
		testCaseInput.logs.Reset()
		o, err := newTestOrchestrator(t, (*testCaseInput.tree), Config{CacheDir: t.TempDir(), Concurrency: 2})
		assert.NoError(t, err)
		assert.NoError(t, o.bootstrap(t.Context()))
		result, err := o.collectResult(t.Context(), o.run(t.Context()))
		t.Cleanup(result.Close)
		assert.NoError(t, err)
		o.stop()
		if strings.HasPrefix((*testCaseInput.file), "apps/") || strings.HasPrefix((*testCaseInput.file), "charts/") {
			assert.Equal(t, (*testCaseInput.counts)(), [2]int{1, 1})
			assert.Equal(t, len(result.Manifests) > 0, true)
		} else {
			assert.Equal(t, (*testCaseInput.counts)(), [2]int{})
			assert.Equal(t, len(result.Manifests), 0)
			assert.Equal(t, len(o.index.Readers), 0)
		}
	}
}

type testHistoryRemovedPathSourceQualificationCaseInputs struct {
	logs   *historyLogBuffer
	source *string
}

func testHistoryRemovedPathSourceQualificationCase(
	t *testing.T,
	testCaseInput testHistoryRemovedPathSourceQualificationCaseInputs,
) {
	t.Helper()
	roots := [2]string{t.TempDir(), t.TempDir()}
	contentURL := "https://fixture.invalid/repo"
	if (*testCaseInput.source) == "foreign" {
		foreign := t.TempDir()
		repo := testutil.GitInit(t, foreign)
		testutil.WriteFile(t, foreign, "apps/blue/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			foreign,
			"apps/blue/cm.yaml",
			manifesttest.ConfigMap("apps", "payload", map[string]string{"value": "foreign"}),
		)
		testutil.GitCommitAll(
			t,
			repo,
			"init",
			&gogit.CommitOptions{
				Author: &object.Signature{Name: "t", Email: "t@example", When: time.Unix(0, 0)},
			},
		)
		contentURL = "file://" + filepath.ToSlash(foreign)
	}
	cacheDir := t.TempDir()
	for _, root := range roots {
		emitter := testutil.HelmRelease(
			"emitter",
			"apps",
			"./charts/demo",
			manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "charts"},
		)
		emitter.Spec.Interval.Duration = 0
		testutil.WriteManifests(t, root, "flux/release.yaml", emitter)
		unrelated := testutil.HelmRelease(
			"unrelated",
			"apps",
			"./charts/unrelated",
			manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "charts"},
		)
		unrelated.Spec.Interval.Duration = 0
		testutil.WriteManifests(t, root, "flux/unrelated.yaml", unrelated)
		testutil.WriteFile(
			t,
			root,
			"charts/unrelated/Chart.yaml",
			manifesttest.ChartMetadata("unrelated", "0.1.0"),
		)
		testutil.WriteManifests(
			t,
			root,
			"charts/unrelated/templates/cm.yaml",
			manifesttest.ConfigMap("apps", "unrelated", nil),
		)
		testutil.WriteFile(
			t,
			root,
			"flux/charts.yaml",
			manifesttest.YAML(
				manifesttest.GitRepository("apps", "charts", "https://fixture.invalid/repo"),
			),
		)
		testutil.WriteManifests(t, root, "flux/content.yaml", manifesttest.GitRepository("apps", "content", contentURL))
		testutil.WriteFile(t, root, "charts/demo/Chart.yaml", manifesttest.ChartMetadata("demo", "0.1.0"))
		testutil.WriteManifests(
			t,
			root,
			"charts/demo/templates/child.yaml",
			manifesttest.KustomizationFrom("apps", "child", "./apps/blue", manifesttest.GitSource("", "content")),
		)
		testutil.WriteFile(t, root, "apps/blue/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"apps/blue/cm.yaml",
			manifesttest.ConfigMap("apps", "payload", map[string]string{"value": "before"}),
		)
	}
	var trees [2]Tree
	var configs [2]Config
	for side, root := range roots {
		trees[side] = Tree{
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
			Path:     filepath.Join(root, "flux"),
			RepoRoot: root,
			SelfURLs: []string{"https://fixture.invalid/repo"},
		}
		configs[side] = Config{CacheDir: cacheDir, Concurrency: 2}
		warm, err := newTestOrchestrator(t, trees[side], configs[side])
		assert.NoError(t, err)
		_, err = warm.render(t.Context(), t)
		assert.NoError(t, err)
	}
	assert.NoError(t, os.Remove(filepath.Join(roots[1], "apps", "blue", "cm.yaml")))
	testutil.WriteFile(t, roots[1], "apps/blue/kustomization.yaml", manifesttest.Resources())
	var current [2]*Orchestrator
	for side := range trees {
		trees[side].ExternalChanges = detectChanges(t, []string{"apps/blue/cm.yaml"}, []string{"apps/blue/cm.yaml"})
		var err error
		current[side], err = newTestOrchestrator(t, trees[side], configs[side])
		assert.NoError(t, err)
		assert.NoError(t, current[side].discover(t.Context()))
	}
	changes, err := change.Qualify(
		t.Context(),
		detectChanges(t, []string{"apps/blue/cm.yaml"}, []string{"apps/blue/cm.yaml"}),
		change.SourcePair{Stores: [2]*store.Store{current[0].store, current[1].store}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	changes, err = changes.WithReaders(
		t.Context(),
		[2]*manifest.DiscoveryIndex{current[0].index, current[1].index},
		[2]map[manifest.NamedResource]inputprojection.Projection{
			current[0].loader.InputContent,
			current[1].loader.InputContent,
		},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	owner := testutil.HelmReleaseID("apps", "emitter")
	child := testutil.KustomizationID("apps", "child")
	for _, o := range current {
		o.cfg.ExternalChanges = changes
		assert.NoError(t, o.bootstrap(t.Context()))
		assert.Equal(t, o.selection.Snapshot().Reconcile(owner), (*testCaseInput.source) == "bootstrap")
		assert.Equal(t, o.selection.Snapshot().Reconcile(child), (*testCaseInput.source) == "bootstrap")
	}
	var previousOutput [2][]byte
	for run := range 2 {
		testCaseInput.logs.Reset()
		results, err := renderTreesForTest(t.Context(), t, trees[:], Config{CacheDir: cacheDir, Concurrency: 2})
		assert.NoError(t, err)
		for side, result := range results {
			assert.NoError(t, result.Err)
			output, err := json.Marshal(result.Result.Manifests)
			assert.NoError(t, err)
			if run != 0 {
				assert.Equal(t, string(output), string(previousOutput[side]))
			}
			previousOutput[side] = output
		}
		for line := range bytes.Lines(testCaseInput.logs.Bytes()) {
			var event struct {
				Message string `json:"msg"`
				Release string `json:"release"`
			}
			assert.NoError(t, json.Unmarshal(line, &event))
			assert.FatalIf(t, event.Message == "helm: render" &&
				event.Release == testutil.HelmReleaseID("apps", "unrelated").
					String(),
				"%v", "paired removal rendered an unrelated producer")
		}
	}
}
