package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/schedule"

	"github.com/home-operations/flate/internal/engine/change"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest,tparallel // The parent checks the fixture after the history cases.
func TestHistory_ProspectiveReader(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	child := manifesttest.KustomizationFrom("apps", "child", "./apps/child", manifesttest.GitSource("", "content"))
	child.Spec.Interval.Duration = time.Minute
	child.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "settings")
	testutil.WriteManifests(
		t,
		root,
		"flux/producer.yaml",
		&fluxopv1.ResourceSet{
			Name:      "templates",
			Namespace: "apps",
			Spec:      fluxopv1.ResourceSetSpec{ResourcesTemplate: manifesttest.Manifests(child)},
		},
	)
	testutil.WriteFile(t, root, "apps/child/kustomization.yaml", manifesttest.Resources("output.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"apps/child/output.yaml",
		manifesttest.ConfigMap("apps", "payload", map[string]string{"value": "${VALUE}"}),
	)
	input := func(value string) {
		t.Helper()
		testutil.WriteManifests(
			t,
			root,
			"flux/settings.yaml",
			manifesttest.ConfigMap("apps", "settings", map[string]string{"VALUE": value}),
		)
	}
	run := func(t *testing.T, tree Tree, cacheDir string) *Result {
		t.Helper()
		o, err := newTestOrchestrator(t, tree, Config{CacheDir: cacheDir, Concurrency: 2})
		assert.NoError(t, err)
		defer func() {
			o.stop()
			assert.NoError(t, o.cache.Close())
		}()
		assert.NoError(t, o.bootstrap(t.Context()))
		result, err := o.collectResult(t.Context(), o.run(t.Context()))
		t.Cleanup(result.Close)
		assert.NoError(t, err)
		return result
	}
	payload := func(t *testing.T, result *Result) map[string]any {
		t.Helper()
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
	testutil.WriteFile(
		t,
		root,
		"flux/source.yaml",
		manifesttest.YAML(
			&sourcev1.GitRepository{
				Name:      "content",
				Namespace: "apps",
				Spec: sourcev1.GitRepositorySpec{
					URL:      "https://fixture.invalid/repo",
					Interval: metav1.Duration{Duration: time.Minute},
				},
			},
		),
	)
	tree := Tree{RepoRoot: root, Path: filepath.Join(root, "flux"), SelfURLs: []string{"https://fixture.invalid/repo"}}
	input("before")
	cacheDir := t.TempDir()
	before := payload(t, run(t, tree, cacheDir))
	assert.Equal(t, before != nil, true)
	input("after")
	oracle := payload(t, run(t, tree, t.TempDir()))
	assert.Equal(t, oracle != nil, true)
	assert.Equal(t, manifest.ValueEqual(before, oracle), false)
	changes, err := change.Qualify(t.Context(),
		detectChanges(t, []string{"flux/settings.yaml"}, []string{"flux/settings.yaml"}),
		change.SourcePair{Stores: [2]*store.Store{store.New(), store.New()}}, manifest.WorkScope{})
	assert.NoError(t, err)
	tree.ExternalChanges = changes
	for _, history := range []bool{false, true} {
		t.Run(map[bool]string{false: "no_history", true: "accepted_history"}[history], func(t *testing.T) {
			testHistoryProspectiveReaderCase(
				t,
				testHistoryProspectiveReaderCaseInputs{
					root:     &root,
					run:      &run,
					payload:  &payload,
					tree:     &tree,
					cacheDir: &cacheDir,
					oracle:   &oracle,
					history:  &history,
				},
			)
		},
		)
	}
	document, err := os.ReadFile(filepath.Join(root, "flux", "settings.yaml"))
	assert.NoError(t, err)
	testHistoryInputSides(t, &historyInputSides{
		root: root, file: "flux/settings.yaml", document: document, consumer: testutil.KustomizationID("apps", "child"),
	})
}

type historyLogBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *historyLogBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(data)
}

func (b *historyLogBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buffer.Reset()
}

func (b *historyLogBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buffer.Bytes())
}

//nolint:paralleltest // The test replaces the process-wide logger.
func TestBootstrap_AcceptedOrphanHelmChildRoot(t *testing.T) {
	var logs historyLogBuffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	for _, mode := range []string{"inline", "values_from", "substitute_from"} {
		t.Run(mode, func(t *testing.T) {
			testBootstrapAcceptedOrphanHelmChildRootCase(
				t,
				testBootstrapAcceptedOrphanHelmChildRootCaseInputs{logs: &logs, mode: &mode},
			)
		},
		)
	}
}

type historyProbeContext struct {
	context.Context //nolint:containedctx // The test wraps the context to cancel after physical history preparation.

	preparation *manifest.WorkRecord
	before      uint64
	cancel      context.CancelFunc
}

func (c historyProbeContext) Err() error {
	if atomic.LoadUint64(&c.preparation.Counts.Completed) > c.before {
		c.cancel()
	}
	return c.Context.Err()
}

func cancelHistoryProbe(
	ctx context.Context, o *Orchestrator, owner manifest.NamedResource, cancel context.CancelFunc,
) context.Context {
	scope := o.store.WorkScope()
	key := scope.Identity()
	key.Owner = owner
	preparation := scope.Recorder(&key).Scope().RenderWork().Preparation()
	return historyProbeContext{ctx, preparation, atomic.LoadUint64(&preparation.Counts.Completed), cancel}
}

func TestCompleteBootstrap_CanceledLookupMiss(t *testing.T) {
	t.Parallel()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	root := t.TempDir()
	testutil.WriteManifests(t, root, "flux/emitter.yaml", manifesttest.Kustomization("apps", "emitter", "./apps"))
	o, err := newTestOrchestrator(
		t,
		Tree{
			Path:            filepath.Join(root, "flux"),
			RepoRoot:        root,
			ExternalChanges: detectChanges(t, []string{"flux/emitter.yaml"}, []string{"flux/emitter.yaml"}),
		},
		Config{CacheDir: t.TempDir(), Concurrency: 2, RecordWork: true},
	)
	assert.NoError(t, err)
	t.Cleanup(func() { o.stop() })
	err = o.prepareBootstrap(t.Context())
	assert.NoError(t, err)
	owner := testutil.KustomizationID("apps", "emitter")
	o.store.AddObject(&manifest.Kustomization{Name: owner.Name, Namespace: owner.Namespace, Path: "./apps"})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	input := *o.store.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
	input.FS = os.DirFS(root)
	o.store.SetArtifact(manifest.BootstrapSourceID, &input)
	assert.NoError(t, o.completeBootstrap(t.Context()))
	assert.Equal(t, o.cache.CanPersistRenders(), persistent)
	if !persistent {
		o.configureControllers()
		reads := &store.ReadSet{}
		reads.Init(o.store, owner, nil)
		defer reads.Retire()
		preparedHistory212 := o.controllers.PreviousRender(ctx, o.store.GetObject(owner), schedule.Result{})
		if preparedHistory212.Assessment != nil {
			defer preparedHistory212.Assessment.Close()
		}
		records, narrow := preparedHistory212.Records, preparedHistory212.Complete
		assert.Equal(t, records == nil, true)
		assert.Equal(t, narrow, false)
		assert.NoError(t, ctx.Err())
		return
	}
	o.cfg.ExternalChanges = detectChanges(t, nil, nil)
	err = o.prepareInvocation(cancelHistoryProbe(ctx, o, owner, cancel))
	assert.Equal(t, errors.Is(ctx.Err(), context.Canceled), true)
	assert.Equal(t, errors.Is(err, context.Canceled), true)
	assert.Equal(t, len(selectionNamesForTest(o.selection, o.store, o.index)), 0)
	declaration := o.store.GetObject(owner).(*manifest.Kustomization).Clone()
	declaration.Path = "./different"
	o.store.AddObject(declaration)
	for id := range o.store.Sweep() {
		t.Fatalf("canceled probe retained a live input for %s", id)
	}
}

type testHistoryProspectiveReaderCaseInputs struct {
	root *string
	run  *func(t *testing.
		T, tree Tree, cacheDir string) *Result
	payload *func(t *testing.
		T, result *Result) map[string]any
	tree     *Tree
	cacheDir *string
	oracle   *map[string]any
	history  *bool
}

func testHistoryProspectiveReaderCase(t *testing.T, testCaseInput testHistoryProspectiveReaderCaseInputs) {
	t.Helper()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""

	if *testCaseInput.history {
		reopened := cachetest.New(t, (*testCaseInput.cacheDir), sourcecache.New)
		producer := manifest.NamedResource{
			Group:     manifest.FluxOperatorDomain,
			Kind:      manifest.KindResourceSet,
			Namespace: "apps",
			Name:      "templates",
		}
		owners, err := reopened.ProducersForPaths(
			t.Context(),
			[]manifest.SourceEvidence{
				{Source: manifest.SourceIdentity{Root: (*testCaseInput.root)}, Path: "apps/child/output.yaml"},
			},
		)
		assert.NoError(t, err)
		assert.NoError(t, reopened.Close())
		assert.Equal(t, len(owners[producer]) != 0, persistent)
	}
	var previous map[string]any
	for range 2 {
		selectedCache := (*testCaseInput.cacheDir)
		if !(*testCaseInput.history) {
			selectedCache = t.TempDir()
		}
		result := (*testCaseInput.run)(t, (*testCaseInput.tree), selectedCache)
		got := (*testCaseInput.payload)(t, result)
		assert.Diff(t, got, (*testCaseInput.oracle))
		if previous != nil {
			assert.Diff(t, got, previous)
		}
		previous = got
	}
}

type testBootstrapAcceptedOrphanHelmChildRootCaseInputs struct {
	logs *historyLogBuffer
	mode *string
}

func testBootstrapAcceptedOrphanHelmChildRootCase(
	t *testing.T,
	testCaseInput testBootstrapAcceptedOrphanHelmChildRootCaseInputs,
) {
	t.Helper()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	root := t.TempDir()
	release := &helmv2.HelmRelease{
		Name:      "emitter",
		Namespace: "apps",
		Spec: helmv2.HelmReleaseSpec{
			Interval: metav1.Duration{Duration: 10 * time.Minute},
			Values:   manifesttest.JSON(map[string]string{"root": "./apps/blue", "marker": "keep"}),
			Chart: &helmv2.HelmChartTemplate{
				Spec: helmv2.HelmChartTemplateSpec{
					Chart: "./charts/demo",
					SourceRef: &helmv2.CrossNamespaceObjectReference{
						Kind: sourcev1.GitRepositoryKind,
						Name: "charts",
					},
				},
			},
		},
	}
	testutil.WriteFile(t, root, "flux/release.yaml", manifesttest.YAML(release))
	unrelatedRelease := testutil.HelmRelease(
		"unrelated",
		"apps",
		"./charts/unrelated",
		manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "charts"},
	)
	unrelatedRelease.Spec.Interval.Duration = 0
	testutil.WriteManifests(t, root, "flux/unrelated.yaml", unrelatedRelease)
	testutil.WriteFile(
		t,
		root,
		"charts/unrelated/Chart.yaml",
		manifesttest.ChartMetadata("unrelated", "0.1.0"),
	)
	testutil.WriteManifests(
		t,
		root,
		"charts/unrelated/templates/output.yaml",
		manifesttest.ConfigMap("apps", "unrelated-output", nil),
	)
	testutil.WriteManifests(
		t,
		root,
		"flux/unrelated-kustomize.yaml",
		manifesttest.KustomizationFrom("apps", "unrelated", "./apps/unrelated", manifesttest.GitSource("", "content")),
	)
	testutil.WriteFile(t, root, "apps/unrelated/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"apps/unrelated/cm.yaml",
		manifesttest.ConfigMap("apps", "unrelated-kustomize", nil),
	)
	for _, name := range []string{"charts", "content"} {
		testutil.WriteFile(
			t,
			root,
			"flux/"+name+".yaml",
			manifesttest.YAML(manifesttest.GitRepository("apps", name, "https://fixture.invalid/repo")),
		)
	}
	testutil.WriteFile(t, root, "charts/demo/Chart.yaml", manifesttest.ChartMetadata("demo", "0.1.0"))
	childTemplate := manifesttest.KustomizationFrom(
		"apps",
		"child",
		"{{ .root }}",
		manifesttest.GitSource("", "content"),
	)
	childTemplate.Labels = map[string]string{"witness": "{{ .marker }}"}
	testutil.WriteFile(
		t,
		root,
		"charts/demo/templates/child.yaml",
		"{{- with .Values }}\n"+manifesttest.YAML(childTemplate)+"{{- end }}\n",
	)
	switch *testCaseInput.mode {
	case "values_from":
		testutil.WriteManifests(
			t,
			root,
			"flux/supplied.yaml",
			manifesttest.ConfigMap(
				"apps",
				"supplied",
				map[string]string{
					"values.yaml": manifesttest.YAML(map[string]string{"root": "./apps/blue"}),
					"ROOT":        "./apps/blue",
				},
			),
		)
		release.Spec.Values = manifesttest.JSON(map[string]string{"marker": "keep"})
		release.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: manifest.KindConfigMap, Name: "supplied"}}
		testutil.WriteFile(t, root, "flux/release.yaml", manifesttest.YAML(release))
	case "substitute_from":
		testutil.WriteManifests(
			t,
			root,
			"flux/supplied.yaml",
			manifesttest.ConfigMap("apps", "supplied", map[string]string{"ROOT": "./apps/blue"}),
		)
		emitter := manifesttest.KustomizationFrom(
			"apps",
			"emitter",
			"./producers",
			manifesttest.GitSource("", "content"),
		)
		emitter.Spec.Patches = []fluxpatch.Patch{
			{
				Target: &fluxpatch.Selector{Kind: kustomizev1.KustomizationKind, Name: "child"},
				Patch: manifesttest.YAML(
					[]fluxpatch.JSON6902{{Op: "add", Path: "/spec/interval", Value: manifesttest.JSON("11m")}},
				),
			},
		}
		emitter.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "supplied")
		testutil.WriteManifests(t, root, "flux/release.yaml", emitter)
		testutil.WriteFile(t, root, "producers/kustomization.yaml", manifesttest.Resources("child.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"producers/child.yaml",
			manifesttest.KustomizationFrom("apps", "child", "${ROOT}", manifesttest.GitSource("", "content")),
		)
	}
	testutil.WriteFile(t, root, "apps/blue/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"apps/blue/cm.yaml",
		manifesttest.ConfigMap("apps", "payload", map[string]string{"value": "before"}),
	)
	tree := Tree{
		Path:     filepath.Join(root, "flux"),
		RepoRoot: root,
		SelfURLs: []string{"https://fixture.invalid/repo"},
	}
	cfg := Config{CacheDir: t.TempDir(), Concurrency: 2}
	owner := testutil.HelmReleaseID("apps", "emitter")
	if (*testCaseInput.mode) == "substitute_from" {
		owner = testutil.KustomizationID("apps", "emitter")
	}
	child := testutil.KustomizationID("apps", "child")
	var warmed *manifest.HelmRelease
	t.Run("prime", func(t *testing.T) {
		warm, err := newTestOrchestrator(t, tree, cfg)
		assert.NoError(t, err)
		assert.NoError(t, warm.bootstrap(t.Context()))
		assert.NoError(t, warm.run(t.Context()))
		assert.Equal(t, warm.store.GetObject(child).(*manifest.Kustomization).Path, "./apps/blue")
		if (*testCaseInput.mode) == "substitute_from" {
			assert.Equal(t, warm.store.GetObject(child).(*manifest.Kustomization).Interval.Duration, 11*time.Minute)
		}
		if *testCaseInput.mode != "substitute_from" {
			warmed = warm.store.GetObject(owner).(*manifest.HelmRelease).Clone()
		}
	})
	testutil.WriteManifests(
		t,
		root,
		"apps/blue/cm.yaml",
		manifesttest.ConfigMap("apps", "payload", map[string]string{"value": "after"}),
	)
	testCaseInput.logs.Reset()
	var err error
	tree.ExternalChanges, err = change.Qualify(t.Context(),
		detectChanges(t, []string{"apps/blue/cm.yaml"}, []string{"apps/blue/cm.yaml"}),
		change.SourcePair{Stores: [2]*store.Store{store.New(), store.New()}}, manifest.WorkScope{})
	assert.NoError(t, err)
	fresh, err := newTestOrchestrator(t, tree, cfg)
	assert.NoError(t, err)
	t.Cleanup(func() { fresh.stop() })
	assert.NoError(t, fresh.discover(t.Context()))
	if (*testCaseInput.mode) != "substitute_from" {
		assert.Equal(t, fresh.loader.IndexedObject(owner, fresh.index.Records[owner]).Obj == nil, true)
	}
	assert.Equal(t, fresh.store.GetDeclaration(owner) == nil, true)
	if (*testCaseInput.mode) != "inline" {
		supplied := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "supplied"}
		assert.Equal(t, fresh.store.GetObject(supplied) == nil, true)
	}
	assert.Equal(t, fresh.store.GetObject(child) == nil, true)
	assert.NoError(t, fresh.lookupHistory(t.Context()))
	assert.Equal(t, len(fresh.historyOwners[owner]) != 0, persistent)
	// The static Kustomization exposes its substituted child path before any persisted render.
	reachable := persistent || *testCaseInput.mode == "substitute_from"
	assert.NoError(t, fresh.prepareBootstrap(t.Context()))
	assert.Equal(t, fresh.store.GetDeclaration(owner) != nil, reachable)
	switch {
	case (*testCaseInput.mode) == "substitute_from":
		declaration := fresh.store.GetDeclaration(owner).(*manifest.Kustomization)
		assert.Equal(t, len(declaration.Patches), 1)
		assert.Equal(t, len(declaration.PostBuild.SubstituteFrom), 1)
	case persistent:
		declaration := fresh.store.GetDeclaration(owner).(*manifest.HelmRelease)
		assert.Equal(t, declaration.Values["marker"], any("keep"))
		if (*testCaseInput.mode) == "values_from" {
			assert.Equal(t, len(declaration.ValuesFrom), 1)
		}
	}
	if (*testCaseInput.mode) != "inline" {
		supplied := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "supplied"}
		assert.Equal(
			t,
			fresh.store.GetObject(supplied) != nil,
			reachable,
		)
	}
	assert.NoError(t, fresh.completeBootstrap(t.Context()))
	assert.NoError(t, fresh.prepareInvocation(t.Context()))
	assert.NoError(t, fresh.installAdmission(t.Context()))
	assert.Equal(t, fresh.admissionPreparation == nil, true)
	assert.Equal(t, fresh.selection.Snapshot().Reconcile(child), reachable)
	assert.Equal(t, fresh.selection.Snapshot().Reconcile(owner), reachable)
	assert.Equal(t, fresh.store.GetObject(child) == nil, true)
	assert.Equal(t, fresh.store.GetArtifact(owner, store.ArtifactContent) == nil, true)
	assert.Equal(t, fresh.store.GetArtifact(child, store.ArtifactContent) == nil, true)
	unrelated := testutil.HelmReleaseID("apps", "unrelated")
	assert.Equal(t, fresh.selection.Snapshot().Reconcile(unrelated), false)
	result, err := fresh.collectResult(t.Context(), fresh.run(t.Context()))
	t.Cleanup(result.Close)
	assert.NoError(t, err)
	docs := outputByParent(result.Manifests)[child]
	wantDocuments := 0
	wantRenders := [3]int{}
	if reachable {
		wantDocuments = 1
		wantRenders = [3]int{0, 1, 0}
	}
	assert.Equal(t, len(docs), wantDocuments)
	if len(docs) != 0 {
		assert.Equal(t, docs[0]["data"].(map[string]any)["value"], "after")
	}
	var renders [3]int
	testBootstrapAcceptedOrphanHelmChildRootCaseSegment(t, &testCaseInput, &unrelated, &renders)
	assert.Equal(t, renders, wantRenders)
	if (*testCaseInput.mode) == "substitute_from" {
		declaration := fresh.store.GetObject(owner).(*manifest.Kustomization).Clone()
		declaration.Path = "./missing-root"
		fresh.store.AddObject(declaration)
	} else {
		declaration := warmed
		declaration.Chart.Name = "./missing-chart"
		fresh.store.AddObject(declaration)
	}
	for id := range fresh.store.Sweep() {
		t.Fatalf("Bootstrap left a live probe for %s", id)
	}
}

func testBootstrapAcceptedOrphanHelmChildRootCaseSegment(
	t *testing.T,
	testCaseInput *testBootstrapAcceptedOrphanHelmChildRootCaseInputs,
	unrelated *manifest.NamedResource,
	renders *[3]int,
) {
	t.Helper()
	for line := range bytes.Lines(testCaseInput.logs.Bytes()) {
		var event struct {
			Message string `json:"msg"`
			Release string `json:"release"`
			Path    string `json:"path"`
		}
		assert.NoError(t, json.Unmarshal(line, &event))
		if event.Message == "helm: render" && event.Release == unrelated.String() {
			renders[0]++
		}
		if event.Message == "kustomize: build" && strings.HasSuffix(event.Path, "apps/blue") {
			renders[1]++
		}
		if event.Message == "kustomize: build" && strings.HasSuffix(event.Path, "apps/unrelated") {
			renders[2]++
		}
	}
}
