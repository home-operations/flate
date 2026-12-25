package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/schedule"
	src "github.com/home-operations/flate/internal/engine/source"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestClusterAdvisories_ContributorsAndCarrier(t *testing.T) {
	t.Parallel()
	settings := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "settings"}
	secret := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "apps", Name: "credentials"}
	newStore := func(overrides []store.SuppliedOverride) *store.Store {
		t.Helper()
		st := store.New()
		owner := &manifest.Kustomization{Name: "reader", Namespace: "apps"}
		st.AddObject(owner)
		reads := new(store.ReadSet)
		reads.Init(st, owner.Named(), nil)
		reads.GetObject(owner.Named())
		for _, override := range overrides {
			reads.RecordSuppliedOverride(override)
		}
		reads.Accept(store.AssessmentReconciled)
		reads.Close()
		for range st.Sweep() {
		}
		return st
	}
	shared := store.SuppliedOverride{Resource: settings, SupplyPath: "first.yaml", Keys: []string{"Z", "A"}}
	stores := []*store.Store{
		newStore([]store.SuppliedOverride{shared}),
		newStore(
			[]store.SuppliedOverride{shared, {Resource: secret, SupplyPath: "second.yaml", Keys: []string{"TOKEN"}}},
		),
		newStore([]store.SuppliedOverride{{Resource: settings, SupplyPath: "omega.yaml", Keys: []string{"OMEGA"}}}),
		nil,
	}
	failure := errors.New("head failed")
	runs := []Rendered{
		{ID: manifest.TreeID{Cluster: "alpha", Side: manifest.TreeBase}, Result: &Result{}},
		{ID: manifest.TreeID{Cluster: "alpha", Side: manifest.TreeHead}, Err: failure},
		{ID: manifest.TreeID{Cluster: "omega", Side: manifest.TreeBase}, Result: &Result{}},
		{ID: manifest.TreeID{Cluster: "omega", Side: manifest.TreeHead}, Absent: true, Result: &Result{}},
	}
	want := []manifest.Warning{
		{
			Category: manifest.WarnSuppliedPrecedence,
			Message:  "repository data takes precedence over supplied data",
			Detail: []string{
				settings.String() + ": A (first.yaml)",
				settings.String() + ": Z (first.yaml)",
				secret.String() + ": TOKEN (second.yaml)",
			},
			Count: 1,
		},
	}
	for range 2 {
		clusterAdvisories(runs, stores)
		assert.Diff(t, runs[1].Result.ClusterWarnings, want)
		assert.Equal(t, len(runs[0].Result.ClusterWarnings)+len(runs[3].Result.ClusterWarnings), 0)
		assert.Equal(t, runs[1].Orchestrator == nil && errors.Is(runs[1].Err, failure), true)
		omega := runs[2].Result.ClusterWarnings
		assert.FatalIf(t, len(omega) != 1, "base-only cluster lost advisories: %v", omega)
		assert.Diff(t, omega[0].Detail, []string{settings.String() + ": OMEGA (omega.yaml)"})
		for _, run := range runs {
			assert.Equal(t, len(run.Result.Warnings), 0)
		}
	}
}

func TestRenderTrees_ClusterAdvisoriesWarmAcquisition(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	writeSubstitutionCluster(t, root, "settings", "${VALUE}")
	testutil.WriteFile(
		t,
		root,
		"kustomization.yaml",
		manifesttest.Resources("flux.yaml", "source.yaml", "settings.yaml"),
	)
	reader := substitutionReader("consumer", "app", "ConfigMap", "settings")
	reader.Spec.SourceRef = manifesttest.GitSource("apps", "remote")
	testutil.WriteFile(t, root, "flux.yaml", manifesttest.YAML(reader))
	testutil.WriteFile(
		t,
		root,
		"source.yaml",
		manifesttest.YAML(
			&sourcev1.GitRepository{
				Name:      "remote",
				Namespace: "apps",
				Spec: sourcev1.GitRepositorySpec{
					URL:      "https://fixture.invalid/source",
					Interval: metav1.Duration{Duration: time.Hour},
				},
			},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"settings.yaml",
		manifesttest.ConfigMap("apps", "settings", map[string]string{"VALUE": "repository"}),
	)
	runs := make([]Rendered, 0, 4)
	stores := make([]*store.Store, 0, 4)
	fetchers := make([]*advisorySourceFetcher, 0, 4)
	source := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "remote",
	}
	consumer := testutil.KustomizationID("apps", "consumer")
	for _, cluster := range []manifest.ClusterID{"alpha", "omega"} {
		for _, side := range []manifest.TreeSide{manifest.TreeBase, manifest.TreeHead} {
			tree := Tree{ID: manifest.TreeID{Cluster: cluster, Side: side}, RepoRoot: root}
			o, err := newTestOrchestrator(
				t,
				tree,
				Config{
					Concurrency: 2,
					CacheDir:    t.TempDir(),
					Supply:      []store.Declaration{suppliedSubstitution("settings")},
				},
			)
			assert.NoError(t, err)
			fetcher := &advisorySourceFetcher{root: root}
			o.src.Fetchers[manifest.KindGitRepository] = fetcher
			assert.NoError(t, o.bootstrap(t.Context()))
			result, err := o.collectResult(t.Context(), o.run(t.Context()))
			t.Cleanup(result.Close)
			assert.NoError(t, err)
			assert.Equal(t, len(result.Failed), 0)
			assert.Equal(t, fetcher.calls.Load(), int64(1))
			docs := outputByParent(result.Manifests)[consumer]
			assert.FatalIf(
				t,
				len(docs) != 1 || docs[0]["data"].(map[string]any)["value"] != "repository",
				"cold render did not use repository values: %v",
				docs,
			)
			runs = append(runs, Rendered{ID: tree.ID, Orchestrator: o, Result: result})
			stores = append(stores, o.store)
			fetchers = append(fetchers, fetcher)
		}
	}
	testRenderTreesClusterAdvisoriesWarmAcquisitionTail(
		t,
		&testRenderTreesClusterAdvisoriesWarmAcquisitionTailInputs{
			runs:     &runs,
			source:   &source,
			consumer: &consumer,
			fetchers: &fetchers,
			stores:   &stores,
		},
	)
}

func testRenderTreesClusterAdvisoriesWarmAcquisitionTail(
	t *testing.T,
	tailCaseInput *testRenderTreesClusterAdvisoriesWarmAcquisitionTailInputs,
) {
	t.Helper()
	for _, phase := range []string{"cold", "warm"} {
		if phase == "warm" {
			for i := range *tailCaseInput.runs {
				o := (*tailCaseInput.runs)[i].Orchestrator
				before := outputByParent((*tailCaseInput.runs)[i].Result.Manifests)
				for _, id := range []manifest.NamedResource{(*tailCaseInput.source), (*tailCaseInput.consumer)} {
					var execution *base.Execution
					o.tasks.Go(t.Context(), "warm/"+id.String(), func(ctx context.Context) {
						execution = o.controllers.ReconcileNode(ctx, id, manifest.DrainNone, schedule.Result{})
					})
					o.tasks.BlockTillDone()
					assert.FatalIf(
						t,
						execution == nil || execution.Disposition != store.AssessmentReused || !execution.Valid(),
						"warm %s did not reuse accepted execution: %+v",
						id,
						execution,
					)
					execution.Close()
					info, ok := o.store.GetStatus(id)
					assert.FatalIf(
						t,
						!ok || info.Status != store.StatusReady,
						"warm %s is not Ready: %+v",
						id,
						info,
					)
				}
				result, err := o.collectResult(t.Context(), nil)
				t.Cleanup(result.Close)
				assert.NoError(t, err)
				assert.Diff(t, outputByParent(result.Manifests), before)
				(*tailCaseInput.runs)[i].Result = result
				assert.Equal(t, (*tailCaseInput.fetchers)[i].calls.Load(), int64(1))
			}
		}
		clusterAdvisories((*tailCaseInput.runs), (*tailCaseInput.stores))
		for _, run := range *tailCaseInput.runs {
			assert.Equal(t, len(run.Result.Warnings), 0)
			if run.ID.Side == manifest.TreeBase {
				assert.Equal(t, len(run.Result.ClusterWarnings), 0)
				continue
			}
			assert.Diff(t, run.Result.ClusterWarnings, []manifest.Warning{
				{
					Category: manifest.WarnSuppliedPrecedence,
					Message:  "repository data takes precedence over supplied data",
					Detail:   []string{"ConfigMap/apps/settings: VALUE (ci-values.yaml)"},
					Count:    1,
				},
			})
		}
	}
}

type advisorySourceFetcher struct {
	root  string
	calls atomic.Int64
}

func (f *advisorySourceFetcher) Fetch(
	context.Context,
	manifest.BaseManifest,
	*store.ReadSet,
	*sourcecache.Policy,
) (src.PreparedFetch, error) {
	return src.PreparedFetch{
		Fetch: func(ctx context.Context, local *store.SourceArtifact) (*store.SourceArtifact, error) {
			if local != nil {
				return local, ctx.Err()
			}

			f.calls.Add(1)
			return &store.SourceArtifact{
				Kind:      manifest.KindGitRepository,
				Key:       "advisory-source",
				FS:        os.DirFS(f.root),
				LocalPath: f.root,
			}, nil
		},
	}, nil
}

func TestRenderTrees_ClusterAdvisoriesDiscoveryFailure(t *testing.T) {
	t.Parallel()
	failure := errors.New("discovery failed before evidence")
	warnings := []manifest.Warning{
		{
			Category: manifest.WarnInputReadFailed,
			Message:  "input warning before discovery",
			Detail:   []string{"retained"},
			Count:    1,
		},
		{
			Category: manifest.WarnBootstrapAliases,
			Message:  "input alias evidence",
			Detail:   []string{"original scope"},
			Count:    1,
		},
	}
	input := &store.SourceArtifact{
		Provider:  store.ProviderInput,
		LocalPath: t.TempDir(),
		FS:        &joinedTreeFS{acquire: func() error { return failure }},
		Warnings:  warnings,
	}
	runs, err := renderTreesForTest(t.Context(), t,
		[]Tree{{ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}, Input: input}},
		Config{Concurrency: 2},
	)
	assert.FatalIf(
		t,
		!errors.Is(err, failure) || len(runs) != 1 || !errors.Is(runs[0].Err, failure) ||
			runs[0].Orchestrator != nil,
		"discovery failure lost original incomplete result: %+v, %v",
		runs,
		err,
	)
	assert.Equal(t, len(runs[0].Result.ClusterWarnings), 0)
	assert.Diff(t, runs[0].Result.Warnings, warnings)
}

func TestSelect_ClusterAdvisories(t *testing.T) {
	t.Parallel()
	secret := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "flux-system", Name: "settings"}
	warnings := []manifest.Warning{
		{
			Category: manifest.WarnSuppliedPrecedence,
			Message:  "repository data takes precedence over supplied data",
			Detail:   []string{fmt.Sprintf("%s: token (/supply/settings.yaml)", secret)},
			Count:    1,
		},
	}
	ordinary := manifest.Warning{
		Resource: manifest.NamedResource{
			Group:     manifest.HelmReleaseDomain,
			Kind:      manifest.KindHelmRelease,
			Namespace: "apps",
			Name:      "reader",
		},
		Category: manifest.WarnStaleValues,
		Message:  "ordinary",
		Detail:   []string{"kept"},
		Count:    4,
	}
	outside := ordinary
	outside.Resource.Namespace = "flux-system"
	for _, failedSide := range []int{-1, 0, 1} {
		t.Run(strconv.Itoa(failedSide), func(t *testing.T) {
			t.Parallel()
			runs := []Rendered{
				selectedRun(t, &Result{Warnings: []manifest.Warning{ordinary, outside}}),
				selectedRun(t, &Result{ClusterWarnings: warnings}),
			}
			failure := errors.New("original failure")
			var runErr error
			if failedSide >= 0 {
				runs[failedSide].Orchestrator = nil
				runs[failedSide].Err = failure
				runErr = failure
			}
			projectedResults0, projectionErrors0 := Select(
				runs,
				runErr,
				[]manifest.NamedResource{testutil.KustomizationID("apps", "named")},
				nil,
			)
			selected, err, diagnostic := projectedResults0, projectionErrors0.Selected, projectionErrors0.Remaining
			assert.FatalIf(t, failedSide >= 0 && (!errors.Is(err, failure) || !errors.Is(diagnostic, failure)) ||
				failedSide < 0 && err != nil, "selection changed fatal error: %v, %v", err, diagnostic)
			assert.Diff(t, selected[0].Warnings, []manifest.Warning{ordinary})
			assert.Diff(t, selected[0].ClusterWarnings, []manifest.Warning(nil))
			assert.Diff(t, selected[1].ClusterWarnings, warnings)
			if failedSide >= 0 {
				for _, side := range selected {
					assert.Equal(t, len(side.Objects)+len(side.Manifests)+len(side.Failed), 0)
				}
			}
		})
	}
}

type testRenderTreesClusterAdvisoriesWarmAcquisitionTailInputs struct {
	runs *[]Rendered

	source *manifest.
		NamedResource

	consumer *manifest.
			NamedResource

	fetchers *[]*advisorySourceFetcher

	stores *[]*store.
		Store
}
