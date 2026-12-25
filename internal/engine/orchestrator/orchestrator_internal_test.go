package orchestrator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/discovery"
	"github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type countedDetailError struct{ calls int }

func (e *countedDetailError) Error() string {
	e.calls++
	return "upstream diagnostic"
}

//nolint:paralleltest // The test replaces the process-wide logger and standard log output.
func TestOrchestrator_DebugSelection(t *testing.T) {
	t.Run("Discover_FailureDetailsEvaluation", func(t *testing.T) {
		for _, level := range []slog.Level{slog.LevelInfo, slog.LevelDebug} {
			t.Run(level.String(), func(t *testing.T) {
				var logs bytes.Buffer
				prior, writer, flags := slog.Default(), log.Writer(), log.Flags()
				slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: level})))
				t.Cleanup(func() {
					slog.SetDefault(prior)
					log.SetOutput(writer)
					log.SetFlags(flags)
				})
				root := t.TempDir()
				testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources())
				o, err := newTestOrchestrator(
					t,
					Tree{Path: root},
					Config{Concurrency: 2, Selection: selection.Request{Changed: true}},
				)
				assert.NoError(t, err)
				assert.NoError(t, o.prepareBootstrap(t.Context()))
				detail := new(countedDetailError)
				failure := manifest.NewError(manifest.ErrInput, detail, "entry failed")
				result, err := o.session.Freeze(t.Context())
				assert.NoError(t, err)
				result.Binding.Failure = failure
				assert.NoError(t, o.discover(t.Context()))
				assert.Equal(t, o.entryBinding.Failure, error(failure))
				assert.Equal(t, detail.calls > 0, level == slog.LevelDebug)
				assert.Equal(t, strings.Contains(logs.String(), "orchestrator: entry failed"), level == slog.LevelDebug)
				assert.Equal(t, strings.Contains(logs.String(), "upstream diagnostic"), level == slog.LevelDebug)
			})
		}
	})
	t.Run("Work_Optional", func(t *testing.T) {
		root := t.TempDir()
		writeCluster(t, root, "one", "two")
		for _, tc := range []struct {
			name          string
			record, debug bool
		}{
			{name: "disabled"}, {name: "requested", record: true}, {name: "debug", debug: true},
		} {
			t.Run(
				tc.name,
				func(t *testing.T) {
					level := slog.LevelInfo
					if tc.debug {
						level = slog.LevelDebug
					}
					previous := slog.Default()
					slog.SetDefault(
						slog.New(slog.NewJSONHandler(new(bytes.Buffer), &slog.HandlerOptions{Level: level})),
					)
					defer slog.SetDefault(previous)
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
							RecordWork:  tc.record,
							Concurrency: 2,
						},
					)
					assert.NoError(t, err)
					requested := tc.record || tc.debug
					assert.Equal(t, len(runs[0].Result.Work) != 0, requested)
					assert.Equal(t, runs[0].cfg.work != nil, requested)
					assert.Equal(t, runs[0].store.WorkScope() != (manifest.WorkScope{}), requested)
				},
			)
		}
	})
}

func TestRenderTrees_MissingPath(t *testing.T) {
	t.Parallel()
	runs, err := renderTreesForTest(t.Context(), t,
		[]Tree{{ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
		Config{},
	)
	assert.FatalIf(t, len(runs) != 1 || runs[0].Orchestrator != nil || !errors.Is(err, manifest.ErrInput) ||
		!errors.Is(err, manifest.ErrFlux), "missing path identity: runs=%v err=%v", runs, err)
	assert.FatalIf(t, !strings.Contains(err.Error(), "tree path is required"), "missing path diagnostic: %v", err)
}

func discoveryAdmissionForTest(t *testing.T, st *store.Store, root string) *discovery.Admission {
	t.Helper()
	session, err := discovery.Begin(t.Context(), discovery.Config{Store: st, Path: root})
	assert.NoError(t, err)
	t.Cleanup(session.Close)
	return session.Admission()
}

func TestDetectOrphans(t *testing.T) {
	t.Parallel()
	parent := &manifest.Kustomization{
		Name: "cluster-apps", Namespace: "flux-system",
		Path: "./kubernetes/apps",
	}
	orphan := &manifest.Kustomization{
		Name: "orphan", Namespace: "flux-system",
		Path: "./kubernetes/apps/orphan/app",
	}
	emittedChild := &manifest.Kustomization{
		Name: "wired", Namespace: "flux-system",
		Path: "./kubernetes/apps/wired/app",
	}
	root := &manifest.Kustomization{
		Name: "another-root", Namespace: "flux-system",
		Path: "./standalone",
	}

	o := &Orchestrator{
		store: store.New(),
		index: indexForTest(map[manifest.NamedResource]string{
			parent.Named():       "kubernetes/flux/cluster/ks.yaml",
			orphan.Named():       "kubernetes/apps/orphan/ks.yaml",
			emittedChild.Named(): "kubernetes/apps/wired/ks.yaml",
			root.Named():         "kubernetes/standalone/ks.yaml",
		}),
	}
	o.admission = discoveryAdmissionForTest(t, o.store, t.TempDir())
	for _, ks := range []*manifest.Kustomization{parent, orphan, emittedChild, root} {
		o.store.AddObject(ks)
	}
	o.store.UpdateStatus(parent.Named(), store.StatusInfo{Status: store.StatusReady, Reason: "", Message: ""})
	publishFixture(t, o.store, parent.Named(), []manifest.NamedResource{emittedChild.Named()})

	failed := map[manifest.NamedResource]store.StatusInfo{
		orphan.Named():       {Status: store.StatusFailed, Message: "TIMEZONE undefined"},
		emittedChild.Named(): {Status: store.StatusFailed, Message: "TIMEZONE undefined"},
		root.Named():         {Status: store.StatusFailed, Message: "broken"},
	}

	orphans := o.detectOrphans(failed, o.reportingIndex())

	{
		_, ok := orphans[orphan.Named()]
		assert.ErrorIf(t, !ok, "expected orphan to be detected")
	}
	{
		_, ok := orphans[emittedChild.Named()]
		assert.ErrorIf(t, ok, "re-emitted child is not an orphan: parent's render covered it")
	}
	{
		_, ok := orphans[root.Named()]
		assert.ErrorIf(t, ok, "root resource with no covering parent is not an orphan")
	}
	{
		got := len(orphans)
		assert.ErrorIf(t, got != 1, "expected exactly 1 orphan, got %d: %+v", got, orphans)
	}
	o.store.AddObject(&manifest.GitRepository{Name: "external", Namespace: "flux-system"})
	o.store.AddObject(&manifest.Kustomization{
		Name:      "external",
		Namespace: "flux-system",
		Path:      "./",
		SourceRef: kustomizev1.CrossNamespaceSourceReference{
			Kind:      manifest.KindGitRepository,
			Name:      "external",
			Namespace: "flux-system",
		},
	})
	assert.Diff(t, o.detectOrphans(failed, o.reportingIndex()), orphans)
	generated := &manifest.Kustomization{
		Name: "generated", Namespace: "flux-system", Path: "./kubernetes/standalone",
		SourceRef: kustomizev1.CrossNamespaceSourceReference{
			Kind: manifest.KindExternalArtifact, Name: "generated", Namespace: "flux-system",
		},
	}
	o.store.AddObject(generated)
	o.store.UpdateStatus(generated.Named(), store.StatusInfo{Status: store.StatusReady})
	for _, declared := range []bool{false, true} {
		if declared {
			o.store.AddObject(&manifest.ExternalArtifact{Name: "generated", Namespace: "flux-system"})
		}
		assert.Diff(t, o.detectOrphans(failed, o.reportingIndex()), orphans)
	}
	producer := &manifest.Kustomization{Name: "producer", Namespace: "flux-system"}
	o.store.AddObject(producer)
	generatedID := generated.EffectiveSourceID()
	assert.Equal(t, o.store.DeleteObject(generatedID), true)
	o.index.Records[generatedID] = manifest.DiscoveryRecord{
		Productions: []manifest.Production{{Owner: producer.Named(), Source: manifest.BootstrapSourceID}},
	}
	assert.Diff(t, o.detectOrphans(failed, o.reportingIndex()), map[manifest.NamedResource]string{
		orphan.Named(): "TIMEZONE undefined",
		root.Named():   "broken",
	})
}

// TestDetectOrphans_NonReconcilableKindsIgnored — ConfigMaps and
// Secrets that fail (they can't fail in practice but the failure
// map is permissive) are never reported as orphans; orphan
// detection only applies to Kustomization + HelmRelease.
func TestDetectOrphans_NonReconcilableKindsIgnored(t *testing.T) {
	t.Parallel()
	parent := &manifest.Kustomization{
		Name: "p", Namespace: "ns",
		Path: "./apps",
	}
	cm := &manifest.ConfigMap{Name: "stuck", Namespace: "ns"}
	foreign := &manifest.RawObject{
		APIVersion: "example.test/v1",
		Kind:       manifest.KindKustomization,
		Name:       cm.Name,
		Namespace:  cm.Namespace,
	}

	o := &Orchestrator{
		store: store.New(),
		index: indexForTest(map[manifest.NamedResource]string{
			parent.Named():  "ks.yaml",
			cm.Named():      "apps/stuck/cm.yaml",
			foreign.Named(): "apps/stuck/ks.yaml",
		}),
	}
	o.store.AddObject(parent)
	o.store.AddObject(cm)
	o.store.AddObject(foreign)

	failed := map[manifest.NamedResource]store.StatusInfo{
		cm.Named():      {Status: store.StatusFailed, Message: "bogus"},
		foreign.Named(): {Status: store.StatusFailed, Message: "foreign"},
	}
	orphans := o.detectOrphans(failed, o.reportingIndex())
	assert.ErrorIf(t, len(orphans) != 0, "orphan detection should skip non-reconcilable kinds; got %+v", orphans)
}

// TestDetectOrphans_ParentFailedIsCascadeNotOrphan pins the cascade/orphan
// discriminator: when a child's covering parent itself FAILED (so it emitted
// nothing, making every child under its spec.path look unreferenced), the child
// is a blocked cascade victim — NOT an orphan. Demoting it would drop it from
// the failure set and let the report/test runner score a broken tree as passing.
// Only a child under a parent that SUCCEEDED is a genuine orphan.
func TestDetectOrphans_ParentFailedIsCascadeNotOrphan(t *testing.T) {
	t.Parallel()
	parent := &manifest.Kustomization{
		Name: "cluster-apps", Namespace: "flux-system",
		Path: "./kubernetes/apps",
	}
	child := &manifest.Kustomization{
		Name: "plex", Namespace: "media",
		Path: "./kubernetes/apps/media/plex/app",
	}

	o := &Orchestrator{
		store: store.New(),
		index: indexForTest(map[manifest.NamedResource]string{
			parent.Named(): "kubernetes/flux/cluster/ks.yaml",
			child.Named():  "kubernetes/apps/media/plex/ks.yaml",
		}),
	}
	o.admission = discoveryAdmissionForTest(t, o.store, t.TempDir())
	o.store.AddObject(parent)
	o.store.AddObject(child)

	failed := map[manifest.NamedResource]store.StatusInfo{
		parent.Named(): {Status: store.StatusFailed, Message: "kustomize build boom"}, // the build that emitted nothing
		child.Named():  {Status: store.StatusFailed, Message: "dependencies failed: cluster-apps"},
	}
	orphans := o.detectOrphans(failed, o.reportingIndex())
	{
		_, ok := orphans[child.Named()]
		assert.ErrorIf(
			t,
			ok,
			"child under a FAILED covering parent is a cascade victim, not an orphan: %+v",
			orphans,
		)
	}
	assert.ErrorIf(t, len(orphans) != 0, "expected no orphans when the covering parent failed, got %+v", orphans)
}

func TestOrchestrator_StopBeforeBootstrapCompletion(t *testing.T) {
	t.Parallel()
	owner, err := sourcecache.New(t.Context(), "")
	assert.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, owner.Close()) })
	o, err := newTestOrchestrator(t, Tree{Path: t.TempDir()}, Config{Cache: owner, Concurrency: 2})
	assert.NoError(t, err)
	entered, completed := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
		close(completed)
	}))
	t.Cleanup(server.Close)
	done := make(chan error, 1)
	go func() {
		_, localErr := o.inputs.Acquire(
			t.Context(),
			&source.HTTPRequest{URL: server.URL, Retry: sourcecache.RetryConfig{}, HeldSlot: nil},
		)
		done <- localErr
	}()
	<-entered
	o.stop()
	o.stop()
	{
		innerLocalErr := <-done
		assert.FatalIf(
			t,
			!errors.Is(innerLocalErr, context.Canceled),
			"local cleanup did not cancel/join input: %v",
			innerLocalErr,
		)
	}
	<-completed
	_, _, _, err = owner.Blob(t.Context(), sourcecache.BlobKey{Content: "after-tree-close"}, &sourcecache.Policy{},
		func(_ context.Context, input sourcecache.ProducerInput) (sourcecache.ProducerResult, error) {
			_, innerInnerLocalErr := io.WriteString(input, "caller-owned")
			return sourcecache.ProducerResult{}, innerInnerLocalErr
		})
	assert.NoError(t, err)
}

//nolint:paralleltest // The test changes process-wide environment variables.
func TestOrchestrator_SimpleCluster(t *testing.T) {
	dir := t.TempDir()
	testutil.WriteManifests(
		t,
		dir,
		"ks.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"apps",
			"./apps",
			manifesttest.GitSource("flux-system", "flux-system"),
		),
	)
	testutil.WriteFile(t, dir, "apps/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, dir, "apps/cm.yaml", manifesttest.ConfigMap("", "hello", map[string]string{"k": "v"}))

	fallback := t.TempDir()
	for _, key := range []string{"HOME", "XDG_CACHE_HOME", "TMPDIR", "TMP", "TEMP", "LOCALAPPDATA", "FLATE_CACHE_DIR"} {
		t.Setenv(key, fallback)
	}
	o, err := newTestOrchestrator(t, Tree{Path: dir}, Config{Concurrency: 2})
	assert.FatalIf(t, err != nil, "New: %v", err)
	t.Cleanup(func() {
		o.stop()
	})
	{
		err := o.bootstrap(t.Context())
		assert.FatalIf(t, err != nil, "Bootstrap: %v", err)
	}
	{
		err := o.run(t.Context())
		assert.FatalIf(t, err != nil, "Run: %v", err)
	}

	{
		got := len(o.store.ListObjects(manifest.FluxKustomizeDomain, manifest.KindKustomization))
		assert.ErrorIf(t, got != 1, "expected one discovered Kustomization, got %d", got)
	}
	{
		got := len(o.store.ListObjects("", manifest.KindConfigMap))
		assert.ErrorIf(t, got < 1, "expected at least 1 ConfigMap after reconcile, got %d", got)
	}
	{
		entries, err := os.ReadDir(fallback)
		assert.FatalIf(
			t,
			err != nil || len(entries) != 0,
			"empty SDK CacheDir wrote cache artifacts: %v, %v",
			entries,
			err,
		)
	}
}

func TestOrchestrator_TwoKSSameSpecPathNoSpuriousTimeout(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "peers/kustomization.yaml", manifesttest.Resources("../flux/repo.yaml"))
	testutil.WriteManifests(
		t,
		dir,
		"flux/repo.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"config-a",
			"./flux",
			manifesttest.GitSource("flux-system", "flux-system"),
		),
		manifesttest.KustomizationFrom(
			"flux-system",
			"config-b",
			"./flux",
			manifesttest.GitSource("flux-system", "flux-system"),
		),
	)
	testutil.WriteFile(t, dir, "flux/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, dir, "flux/cm.yaml", manifesttest.ConfigMap("", "flux-cm", map[string]string{"k": "v"}))
	consumer := manifesttest.KustomizationFrom(
		"flux-system",
		"consumer",
		"./apps",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	consumer.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "config-a"}}
	testutil.WriteManifests(t, dir, "consumer.yaml", consumer)
	testutil.WriteFile(t, dir, "apps/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, dir, "apps/cm.yaml", manifesttest.ConfigMap("", "hello", map[string]string{"k": "v"}))

	o, err := newTestOrchestrator(t, Tree{Path: dir}, Config{Concurrency: 4})
	assert.FatalIf(t, err != nil, "New: %v", err)
	{
		err := o.bootstrap(context.Background())
		assert.FatalIf(t, err != nil, "Bootstrap: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	{
		err := o.run(ctx)
		assert.FatalIf(t, err != nil, "Run: %v", err)
	}
	for _, name := range []string{"config-a", "config-b", "consumer"} {
		id := testutil.KustomizationID("flux-system", name)
		info, ok := o.store.GetStatus(id)
		assert.FatalIf(
			t,
			!ok || info.Status != store.StatusReady,
			"%s status = (%+v, %v), want Ready (mutual-parent deadlock regressed?)",
			id,
			info,
			ok,
		)
	}
}

func TestOrchestrator_CommentedOutKSNotReconciled(t *testing.T) {
	t.Parallel()
	for _, entry := range []string{".", "kubernetes/flux"} {
		for _, enabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/enabled=%t", entry, enabled), func(t *testing.T) {
				t.Parallel()
				testOrchestratorCommentedOutKSNotReconciledCase(
					t,
					testOrchestratorCommentedOutKSNotReconciledCaseInputs{entry: &entry, enabled: &enabled},
				)
			},
			)
		}
	}
}

// TestOrchestrator_ExplicitRepoRootNoGit proves Tree.RepoRoot replaces the
// .git-ancestor walk: an extracted tree with NO .git, the scan entry point at a
// subdir (kubernetes/flux/cluster), and a repo-root-relative KS spec.path
// (./kubernetes/apps) renders correctly when RepoRoot is set — the spec.path
// resolves against RepoRoot, not the collapsed entry-point subdir. Without
// RepoRoot and no repository, discovery falls back to the subdir, ./kubernetes/apps
// doubles into a nonexistent path, and nothing renders. This is konflate's
// clusterPath bug; the explicit anchor is what fixes it.
func TestOrchestrator_ExplicitRepoRootNoGit(t *testing.T) {
	t.Parallel()

	writeCluster := func(t *testing.T, dir string) {
		t.Helper()
		testutil.WriteManifests(
			t,
			dir,
			"kubernetes/flux/cluster/ks.yaml",
			manifesttest.KustomizationFrom(
				"flux-system",
				"cluster-apps",
				"./kubernetes/apps",
				manifesttest.GitSource("flux-system", "flux-system"),
			),
		)
		testutil.WriteFile(t, dir, "kubernetes/apps/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			dir,
			"kubernetes/apps/cm.yaml",
			manifesttest.ConfigMap("default", "demo", map[string]string{"k": "v"}),
		)
	}
	clusterApps := testutil.KustomizationID("flux-system", "cluster-apps")
	rendersDemo := func(t *testing.T, cfg treeConfig) bool {
		t.Helper()
		renderedSingleton2, err := renderTreesForTest(context.Background(), t,
			[]Tree{
				{
					RepoRoot:        cfg.RepoRoot,
					Path:            cfg.Path,
					SelfURLs:        cfg.SelfURLs,
					Input:           cfg.Input,
					BaseInput:       cfg.BaseInput,
					ExternalChanges: cfg.ExternalChanges,
					ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
				},
			},
			cfg.Config,
		)
		assert.FatalIf(t, len(renderedSingleton2) != 1, "missing render: %v", err)
		res := renderedSingleton2[0].Result
		assert.FatalIf(t, res == nil, "Render returned nil Result: %v", err)
		for _, m := range outputByParent(res.Manifests)[clusterApps] {
			if m["kind"] != "ConfigMap" {
				continue
			}
			if meta, _ := m["metadata"].(map[string]any); meta != nil && meta["name"] == "demo" {
				return true
			}
		}
		return false
	}

	t.Run("no anchor renders nothing", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		writeCluster(t, dir)
		assert.ErrorIf(
			t,
			rendersDemo(t, treeConfig{Concurrency: 4, Path: dir + "/kubernetes/flux/cluster"}),
			"%v",
			"no RepoRoot + no .git: spec.path doubles; cluster-apps should render nothing",
		)
	})
}

// The bjw-s/onedr0p self-substitute deadlock, in FULL mode: cluster-apps'
// spec.path is a BARE dir whose flux-system group base pulls in a component
// defining a namespace-less cluster-settings ConfigMap, which cluster-apps
// then lists in postBuild.substituteFrom. That CM is produced only by
// cluster-apps' own render, so a hard dependency edge would dead-lock it
// against itself ("ConfigMap/flux-system/cluster-settings: dependency not
// found"). The graph-aware self-production index must drop the self-edge so
// cluster-apps renders and emits the CM.
func TestOrchestrator_SelfSubstituteBareDirNoDeadlock(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "kustomization.yaml", manifesttest.Resources("kubernetes/flux/cluster-apps.yaml"))
	owner := manifesttest.KustomizationFrom(
		"flux-system",
		"cluster-apps",
		"./kubernetes/apps",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	owner.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "cluster-settings")
	testutil.WriteManifests(t, dir, "kubernetes/flux/cluster-apps.yaml", owner)
	testutil.WriteFile(
		t,
		dir,
		"kubernetes/apps/flux-system/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Namespace:  "flux-system",
				Components: []string{"../../components/substitutions"},
			},
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"kubernetes/components/substitutions/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Resources:  []string{"./cluster-settings.yaml"},
			},
		),
	)
	testutil.WriteManifests(
		t,
		dir,
		"kubernetes/components/substitutions/cluster-settings.yaml",
		manifesttest.ConfigMap("", "cluster-settings", map[string]string{"CLUSTER_NAME": "home"}),
	)

	o, err := newTestOrchestrator(t, Tree{Path: dir}, Config{Concurrency: 4})
	assert.FatalIf(t, err != nil, "New: %v", err)
	{
		err := o.bootstrap(context.Background())
		assert.FatalIf(t, err != nil, "Bootstrap: %v", err)
	}
	// The context timeout bounds a regressed self-deadlock.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	{
		err := o.run(ctx)
		assert.FatalIf(t, err != nil, "Run: %v", err)
	}
	ksID := testutil.KustomizationID("flux-system", "cluster-apps")
	{
		info, ok := o.store.GetStatus(ksID)
		assert.FatalIf(
			t,
			!ok || info.Status != store.StatusReady,
			"cluster-apps status = (%+v, %v), want Ready (self-substitute deadlock regressed?)",
			info,
			ok,
		)
	}
	cmID := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "cluster-settings"}
	{
		got := o.store.GetObject(cmID)
		assert.ErrorIf(t, got == nil, "cluster-apps render did not emit %s", cmID)
	}
}

// The guard: a substituteFrom ConfigMap that NO KS self-produces (and no
// producer emits) must keep its hard dependency edge and fail loudly. The
// graph-aware self-edge drop must not turn a genuinely-absent CM into a
// silent pass. Same shape as above but the group base pulls in no
// cluster-settings, so nothing produces ConfigMap/flux-system/cluster-settings.
func TestOrchestrator_SelfSubstituteAbsentCMFailsLoud(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	owner := manifesttest.KustomizationFrom(
		"flux-system",
		"cluster-apps",
		"./kubernetes/apps",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	owner.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "cluster-settings")
	testutil.WriteManifests(t, dir, "kubernetes/flux/cluster-apps.yaml", owner)
	testutil.WriteFile(
		t,
		dir,
		"kubernetes/apps/flux-system/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Namespace:  "flux-system",
				Resources:  []string{"./cm.yaml"},
			},
		),
	)
	testutil.WriteManifests(
		t,
		dir,
		"kubernetes/apps/flux-system/cm.yaml",
		manifesttest.ConfigMap("", "other", map[string]string{"k": "v"}),
	)

	o, err := newTestOrchestrator(t, Tree{Path: dir}, Config{Concurrency: 4})
	assert.FatalIf(t, err != nil, "New: %v", err)
	{
		err := o.bootstrap(context.Background())
		assert.FatalIf(t, err != nil, "Bootstrap: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = o.run(ctx) // reconcile failure is recorded in status, not returned
	ksID := testutil.KustomizationID("flux-system", "cluster-apps")
	info, ok := o.store.GetStatus(ksID)
	assert.FatalIf(
		t,
		!ok || info.Status != store.StatusFailed,
		"cluster-apps status = (%+v, %v), want Failed (absent substituteFrom CM must fail loud)",
		info,
		ok,
	)
	assert.ErrorIf(t, !strings.Contains(info.String(), "cluster-settings"),
		"cluster-apps failure message = %q, want it to mention cluster-settings", info.String())
}

type testOrchestratorCommentedOutKSNotReconciledCaseInputs struct {
	entry   *string
	enabled *bool
}

func testOrchestratorCommentedOutKSNotReconciledCase(
	t *testing.T,
	testCaseInput testOrchestratorCommentedOutKSNotReconciledCaseInputs,
) {
	t.Helper()

	dir := t.TempDir()
	testutil.GitInit(t, dir)
	testutil.WriteFile(t, dir, "kustomization.yaml", manifesttest.Resources("kubernetes/flux/cluster-apps.yaml"))
	testutil.WriteManifests(
		t,
		dir,
		"kubernetes/flux/cluster-apps.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"cluster-apps",
			"./kubernetes/apps/test",
			manifesttest.GitSource("flux-system", "flux-system"),
		),
	)
	resources := manifesttest.YAML(types.Kustomization{Namespace: "network", Resources: []string{"echo.yaml"}})
	if *testCaseInput.enabled {
		resources = manifesttest.YAML(
			types.Kustomization{Namespace: "network", Resources: []string{"echo.yaml", "tunnel.yaml"}},
		)
	}
	testutil.WriteFile(t, dir, "kubernetes/apps/test/network/kustomization.yaml", resources)
	for _, name := range []string{"echo", "tunnel"} {
		owner := manifesttest.Kustomization("network", name, "./kubernetes/apps/base/"+name)
		owner.Spec.SourceRef = manifesttest.GitSource("flux-system", "flux-system")
		if name == "tunnel" {
			owner.Spec.Components = []string{"../../../components/backup"}
		}
		testutil.WriteFile(
			t,
			dir,
			"kubernetes/apps/test/network/"+name+".yaml",
			manifesttest.YAML(owner),
		)
		testutil.WriteFile(
			t,
			dir,
			"kubernetes/apps/base/"+name+"/kustomization.yaml",
			manifesttest.Resources("cm.yaml"),
		)
		testutil.WriteManifests(
			t,
			dir,
			"kubernetes/apps/base/"+name+"/cm.yaml",
			manifesttest.ConfigMap("", name+"-cm", nil),
		)
	}
	testutil.WriteFile(
		t,
		dir,
		"kubernetes/components/backup/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Resources:  []string{"backup.yaml"},
			},
		),
	)
	testutil.WriteManifests(
		t,
		dir,
		"kubernetes/components/backup/backup.yaml",
		manifesttest.ConfigMap("", "backup-cm", nil),
	)
	renderedSingleton1, err := renderTreesForTest(t.Context(), t,
		[]Tree{
			{
				Path: filepath.Join(dir, (*testCaseInput.entry)),
				ID:   manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
			},
		},
		Config{Concurrency: 2},
	)
	assert.FatalIf(t, len(renderedSingleton1) != 1, "missing render: %v", err)
	o := renderedSingleton1[0].Orchestrator
	result := renderedSingleton1[0].Result
	assert.FatalIf(t, err != nil, "%v", err)
	found := map[string]bool{}
	for _, batch := range result.Manifests {
		for _, obj := range batch.Documents {
			metadata := manifest.DocMetadata(obj)
			name := metadata.Name
			found[name] = true
		}
	}
	assert.ErrorIf(t, !found["echo-cm"], "%v", "listed app output is missing")
	for _, name := range []string{"tunnel", "tunnel-cm", "backup-cm"} {
		assert.ErrorIf(t, found[name] != (*testCaseInput.enabled),
			"output %s present=%t, want %t", name, found[name], (*testCaseInput.enabled))
	}
	id := testutil.KustomizationID("network", "tunnel")
	assert.ErrorIf(
		t,
		(o.store.GetObject(id) != nil) != (*testCaseInput.enabled),
		"disabled app reached store: %v",
		id,
	)
}
