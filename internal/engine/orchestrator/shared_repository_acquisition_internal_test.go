package orchestrator

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"testing/fstest"
	"testing/synctest"
	"time"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	src "github.com/home-operations/flate/internal/engine/source"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	"github.com/google/go-cmp/cmp"
	"github.com/opencontainers/go-digest"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/schedule"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/controllertest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type sharedRepositoryFetcher struct {
	mu    sync.Mutex
	calls map[manifest.NamedResource]int
}

func (f *sharedRepositoryFetcher) Fetch(
	_ context.Context,
	obj manifest.BaseManifest,
	_ *store.ReadSet,
	_ *sourcecache.Policy,
) (src.PreparedFetch, error) {
	return src.PreparedFetch{
		Fetch: func(ctx context.Context, local *store.SourceArtifact) (*store.SourceArtifact, error) {
			if local != nil {
				return local, ctx.Err()
			}

			f.mu.Lock()
			f.calls[obj.Named()]++
			f.mu.Unlock()
			return &store.SourceArtifact{Kind: manifest.KindHelmChart, Key: "chart", FS: fstest.MapFS{
				"chart/Chart.yaml": {Data: []byte(manifesttest.ChartMetadata("demo", "1.0.0"))},
				"chart/templates/configmap.yaml": {
					Data: []byte(manifesttest.YAML(manifesttest.ConfigMap("", "{{ .Release.Name }}-output", nil))),
				},
			}}, nil
		},
	}, nil
}

type sharedRepositoryChartFetcher struct {
	chartFetcher src.Fetcher
	entered      chan sharedRepositoryAcquisition

	mu     sync.Mutex
	calls  map[manifest.NamedResource]int
	active map[manifest.NamedResource]*manifest.HelmChartSource
	first  sync.Once
}

func (f *sharedRepositoryChartFetcher) Fetch(
	ctx context.Context,
	obj manifest.BaseManifest,
	reads *store.ReadSet,
	policy *sourcecache.Policy,
) (src.PreparedFetch, error) {
	chart, ok := obj.(*manifest.HelmChartSource)
	if !ok {
		f.mu.Lock()
		f.calls[obj.Named()]++
		f.mu.Unlock()
		return src.PreparedFetch{}, errors.New("existence-only repository reached the fetcher")
	}
	prepared, err := f.chartFetcher.Fetch(ctx, chart, reads, policy)
	if err != nil {
		return prepared, err
	}
	fetch := prepared.Fetch
	prepared.Fetch = func(ctx context.Context, local *store.SourceArtifact) (*store.SourceArtifact, error) {
		if local != nil {
			return fetch(ctx, local)
		}
		id := chart.Named()
		acquisition := sharedRepositoryAcquisition{reads: reads, id: id, chart: chart}
		f.mu.Lock()
		f.calls[id]++
		f.active[id] = chart
		f.mu.Unlock()
		f.first.Do(func() { f.entered <- acquisition })
		defer func() {
			f.mu.Lock()
			delete(f.active, id)
			f.mu.Unlock()
		}()
		return fetch(ctx, nil)
	}
	return prepared, nil
}

func (f *sharedRepositoryChartFetcher) assertOverlap(t *testing.T, first *sharedRepositoryAcquisition) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	for id, other := range f.active {
		if id != first.id && cmp.Equal(other.Content(), first.chart.Content()) {
			t.Logf("chart %s entered the same acquisition as %s while its archive response was paused", id, first.id)
			return
		}
	}
	t.Fatalf("no second chart entered the acquisition for %s before its archive response", first.id)
}

//nolint:paralleltest // The acquisition witness replaces the process-wide logger and HTTP transport.
func TestDAGDispatch_SharedHelmRepositoryAcquisition(t *testing.T) {
	for _, workers := range []int{2, 4} {
		for _, scenario := range []string{"unchanged", "effective_input_change", "withdrawal_reanchor"} {
			t.Run(fmt.Sprintf("workers=%d/%s", workers, scenario), func(t *testing.T) {
				testDAGDispatchSharedHelmRepositoryAcquisitionCase(
					t,
					testDAGDispatchSharedHelmRepositoryAcquisitionCaseInputs{workers: &workers, scenario: &scenario},
				)
			},
			)
		}
	}
}

type testDAGDispatchSharedHelmRepositoryAcquisitionCaseInputs struct {
	workers  *int
	scenario *string
}

func testDAGDispatchSharedHelmRepositoryAcquisitionCase(
	t *testing.T,
	testCaseInput testDAGDispatchSharedHelmRepositoryAcquisitionCaseInputs,
) {
	t.Helper()
	var outputs [2][][]map[string]any
	for run, arrival := range []string{"before_return", "after_acceptance"} {
		synctest.Test(t, func(t *testing.T) {
			testSharedRepositoryAcquisitionArrival(t, testCaseInput, arrival, &outputs[run])
		})
	}
	{
		diff := cmp.Diff(outputs[0], outputs[1])
		assert.ErrorIf(t, diff != "", "controlled output differs (-want +got): %s", diff)
	}
}

func testSharedRepositoryAcquisitionArrival(
	t *testing.T,
	testCaseInput testDAGDispatchSharedHelmRepositoryAcquisitionCaseInputs,
	arrival string,
	documents *[][]map[string]any,
) {
	t.Helper()
	t.Logf("arrival=%s", arrival)
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(
		slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	)
	defer slog.SetDefault(previous)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fetchPermit := make(chan struct{})
	releaseFetch := sync.OnceFunc(func() { close(fetchPermit) })
	defer releaseFetch()
	requests := serveSharedRepository(t, fetchPermit)
	dir := t.TempDir()
	o, err := newTestOrchestrator(
		t,
		Tree{Path: dir, RepoRoot: dir},
		Config{Concurrency: (*testCaseInput.workers)},
	)
	assert.FatalIf(t, err != nil, "%v", err)
	defer func() {
		o.stop()
	}()
	configureSourceFetchers(o.src, &o.cfg.Config, o.ksc.Trees)
	f := &sharedRepositoryChartFetcher{
		chartFetcher: o.src.Fetchers[manifest.KindHelmChart],
		entered:      make(chan sharedRepositoryAcquisition, 1),
		calls:        map[manifest.NamedResource]int{},
		active:       map[manifest.NamedResource]*manifest.HelmChartSource{},
	}
	o.src.Fetchers[manifest.KindHelmRepository] = f
	o.src.Fetchers[manifest.KindHelmChart] = f
	s := o.store
	p := testutil.KustomizationID("flux-system", "publisher")
	s.AddObject(&manifest.Kustomization{Name: p.Name, Namespace: p.Namespace})
	doc, children, original, repo := sharedRepositorySource(t, o, p)
	nextDoc := sharedRepositoryPublication(doc, p, testCaseInput)
	effectiveURL := nextDoc["spec"].(map[string]any)["url"].(string)
	releases := make(sharedRepositoryConsumers, 0, 3)
	charts := make([]manifest.NamedResource, 0, 3)
	permits := []chan struct{}{make(chan struct{}), make(chan struct{}), make(chan struct{})}
	releaseConsumers := make(sharedRepositoryReleases, 0, 3)
	for i := range 3 {
		hr := sharedRepositoryConsumer(i, repo)
		targets, targetErr := hr.GeneratedTargets()
		assert.NoError(t, targetErr)
		assert.FatalIf(t, len(targets) != 1, "release %s has %d generated targets, want 1", hr.Named(), len(targets))
		s.AddObject(hr)
		releases = append(releases, hr.Named())
		charts = append(charts, targets[0].NamedResource)
		releaseConsumers = append(releaseConsumers, sync.OnceFunc(func() { close(permits[i]) }))
	}
	releaseConsumers[0]()
	o.configureControllers()
	o.src.StartLifecycle()
	o.ksc.StartLifecycle()
	o.hrc.StartLifecycle()
	publishPermit, published := make(chan struct{}), make(chan struct{})
	chartPublished := make(chan struct{}, 1)
	firstChart := charts[0]
	assert.Equal(t, firstChart, manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindHelmChart, Namespace: "apps", Name: "apps-consumer-0",
	})
	unsubscribe := watchSharedRepositoryArtifact(s, repo, firstChart, chartPublished)
	defer unsubscribe()
	assessmentPermit := make(chan struct{})
	withdrawalObserved := make(chan struct{})
	releaseWithdrawal := sync.OnceFunc(func() { close(withdrawalObserved) })
	releasePublisher := sync.OnceFunc(func() { close(publishPermit) })
	releaseAssessment := sync.OnceFunc(func() { close(assessmentPermit) })
	publish := sync.OnceFunc(func() {
		_, _, next := s.GetEmission(p)
		defer next.Finish()
		parseChildrenForTestResult1 := parseChildrenForTest(
			p,
			[]map[string]any{nextDoc},
			manifest.ParseDocOptions{},
		)
		localChildren, retained := parseChildrenForTestResult1.Children, parseChildrenForTestResult1.Documents
		next.Children, next.Manifests = localChildren, testutil.DocumentOccurrences(retained)
		next.Complete = true
		controllertest.Emit(t.Context(), o.ksc.Controller, p, &next)
		s.UpdateStatus(p, store.StatusInfo{Status: store.StatusReady})
		close(published)
	})
	if (*testCaseInput.scenario) != "effective_input_change" {
		_, _, initial := s.GetEmission(p)
		initial.Children = children
		controllertest.Emit(t.Context(), o.ksc.Controller, p, &initial)
		initial.Finish()
	}

	captured := make(chan *base.Execution, 1)
	var firstRepository sync.Once
	d := dagDispatcher{o}
	dispatch := fixtureDispatcher{
		store: s,
		dispatch: func(ctx context.Context, id schedule.NodeID, level manifest.DrainLevel, previous schedule.Result) schedule.Result {
			if id == p {
				o.tasks.YieldSlot(func() {
					waitSharedRepositoryBarrier(ctx, publishPermit)
				})
				switch {
				case ctx.Err() != nil:
				case (*testCaseInput.scenario) == "withdrawal_reanchor":
					_, _, empty := s.GetEmission(p)
					defer empty.Finish()
					empty.Children, empty.Manifests, empty.Complete = nil, nil, true
					controllertest.Emit(t.Context(), o.ksc.Controller, p, &empty)
					assert.ErrorIf(
						t,
						s.GetDeclaration(repo) != nil,
						"%v",
						"withdrawal retained repository authority",
					)
					releaseWithdrawal()
				default:
					publish()
				}
				return schedule.Result{}
			}
			releases.waitFor(ctx, o.tasks, id, permits)
			hidden := hiddenSharedRepositoryDeclaration(s, id, repo)

			result := d.Dispatch(ctx, id, level, previous)
			if testCaseInput.changesRepository(id, repo) {
				firstRepository.Do(func() {
					execution := result.Assessment.(*base.Execution)
					r, ok := execution.Reads.Get[*manifest.HelmRepository](repo)
					assert.ErrorIf(
						t,
						!ok || r.URL != original.URL,
						"%v",
						"initial assessment lost the original repository URL",
					)
					captured <- execution
					o.tasks.YieldSlot(func() {
						waitSharedRepositoryBarrier(ctx, assessmentPermit)
					})
				})
			}
			if testCaseInput.reanchorsRepository(hidden) {
				o.tasks.YieldSlot(func() {
					waitSharedRepositoryBarrier(ctx, withdrawalObserved)
				})
				if ctx.Err() != nil {
					return result
				}
				publish()
			}
			return result
		},
	}
	sched := schedule.New(o.tasks, dispatch)
	unwatch := o.watchDAG(sched)
	defer unwatch()
	sched.Seed(append([]schedule.NodeID{repo, p}, releases...))
	done := make(chan struct{})
	var schedulerErr error
	go func() {
		schedulerErr = sched.Run(ctx)
		close(done)
	}()
	join := sync.OnceValue(func() error {
		<-done
		return schedulerErr
	})
	defer func() {
		cancel()
		releaseWithdrawal()
		releasePublisher()
		releaseAssessment()
		releaseFetch()
		releaseConsumers.releaseAll()
		_ = join()
		o.tasks.BlockTillDone()
	}()
	scheduler := sharedRepositoryScheduler{done: done, join: join}
	if (*testCaseInput.scenario) == "effective_input_change" {
		initial := awaitSharedRepository(t, scheduler, captured, "original URL assessment")
		synctest.Wait()
		assert.FatalIf(
			t,
			!initial.Reads.Valid(),
			"%v",
			"initial assessment was already superseded",
		)
		releasePublisher()
		awaitSharedRepository(t, scheduler, published, "repository publication")
		assert.ErrorIf(
			t,
			initial.Reads.Valid(),
			"%v",
			"changed URL retained the original captured assessment",
		)
		releaseAssessment()
	}
	first := awaitSharedRepository(t, scheduler, f.entered, "chart fetch entry")
	synctest.Wait()
	assert.Equal(t, first.id, firstChart)
	assert.FatalIf(t, !first.reads.Valid(), "%v", "initial acquisition was already superseded")
	assert.Equal(t, requests.count(effectiveURL, sharedRepositoryArchivePath), 1)
	releaseConsumers.beforeReturn(t, arrival, f, &first)
	if (*testCaseInput.scenario) != "effective_input_change" {
		releasePublisher()
		awaitSharedRepository(t, scheduler, published, "repository publication")
		synctest.Wait()
	}
	releaseFetch()
	synctest.Wait()
	if arrival == "before_return" && *testCaseInput.scenario == "effective_input_change" {
		scheduler.assertCompleted(t)
	}
	awaitSharedRepository(t, scheduler, chartPublished, "first chart artifact publication")
	firstArtifact := sharedRepositoryArtifact(s, firstChart, effectiveURL)
	assert.FatalIf(t, firstArtifact == nil, "first chart has no current artifact for %s", effectiveURL)
	releaseConsumers.afterAcceptance(arrival)
	err = join()
	o.tasks.BlockTillDone()
	assert.FatalIf(t, err != nil, "%v", err)
	final, ok := s.Get[*manifest.HelmRepository](repo)
	assert.FatalIf(t, !ok, "%v", "final repository is absent")
	assert.Equal(t, final.URL, effectiveURL)
	completions := sharedRepositoryCompletions(t, &logs, f, s)
	completions.assertFetches(t, f, repo, firstChart)
	requests.assertTransfers(t, original.URL, effectiveURL)
	for _, id := range charts {
		artifact := sharedRepositoryArtifact(s, id, effectiveURL)
		assert.FatalIf(t, artifact == nil, "missing usable artifact for %s", id)
		_, err := fs.Stat(artifact.FS, src.HelmChartArchiveFilename)
		assert.NoError(t, err)
		assert.Equal(t, artifact.Key, firstArtifact.Key)
	}
	releases.appendOutputs(t, s, documents)
}

func sharedRepositoryCompletions(
	t *testing.T,
	logs *bytes.Buffer,
	f *sharedRepositoryChartFetcher,
	s *store.Store,
) sharedRepositoryCompletionCounts {
	t.Helper()
	completions := sharedRepositoryCompletionCounts{}
	for line := range bytes.SplitSeq(logs.Bytes(), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var event struct {
			Message string `json:"msg"`
			ID      string `json:"id"`
		}
		{
			err := json.Unmarshal(line, &event)
			assert.FatalIf(t, err != nil, "%v", err)
		}
		if event.Message == "source: fetch complete" {
			for id := range f.calls {
				if manifest.DiagnosticFor(id, s.GetObject(id)).String() == event.ID {
					completions[id]++
				}
			}
		}
	}
	return completions
}

type sharedRepositoryCompletionCounts map[manifest.NamedResource]int

func (cc sharedRepositoryCompletionCounts) assertFetches(
	t *testing.T,
	f *sharedRepositoryChartFetcher,
	repo, finalChart manifest.NamedResource,
) {
	t.Helper()
	t.Logf("acquisitions=%v completions=%v", f.calls, cc)
	assert.ErrorIf(
		t,
		f.calls[repo] != 0 || cc[repo] != 0,
		"%v",
		"existence-only repository fetched",
	)
	for id, calls := range f.calls {
		if cc[id] > 1 || cc[id] > calls || calls > 2 {
			t.Errorf("%s calls=%d completions=%d", id, calls, cc[id])
		}
	}
	if cc[finalChart] != 1 {
		t.Errorf("final chart completions=%d, want 1", cc[finalChart])
	}
}

type sharedRepositoryConsumers []manifest.NamedResource

func (cs sharedRepositoryConsumers) appendOutputs(
	t *testing.T,
	s *store.Store,

	documents *[][]map[string]any,
) {
	t.Helper()
	for _, id := range cs {
		{
			info, ok := s.GetStatus(
				id,
			)
			assert.ErrorIf(t, !ok || info.Status != store.StatusReady ||
				info.Message != "", "consumer %s: %+v", id, info)
		}
		_, _, output := s.GetEmission(id)
		assert.ErrorIf(
			t,
			len(output.Manifests) != 1,
			"consumer %s emitted %d documents",
			id,
			len(output.Manifests),
		)
		*documents = append(*documents, testutil.DocumentMaps(output.Manifests))
		output.Finish()
	}
}

func waitSharedRepositoryBarrier(ctx context.Context, signal <-chan struct{}) {
	select {
	case <-signal:
	case <-ctx.Done():
	}
}

type sharedRepositoryScheduler struct {
	done <-chan struct{}
	join func() error
}

func (s sharedRepositoryScheduler) assertCompleted(t *testing.T) {
	t.Helper()
	select {
	case <-s.done:
		t.Logf("scheduler result ready after the archive response: %v", s.join())
	default:
		t.Fatal("scheduler did not converge after the archive response and release of all consumers")
	}
}

func awaitSharedRepository[T any](
	t *testing.T, scheduler sharedRepositoryScheduler, signal <-chan T, barrier string,
) T {
	t.Helper()
	synctest.Wait()
	select {
	case value := <-signal:
		return value
	default:
	}
	select {
	case <-scheduler.done:
		t.Fatalf("scheduler stopped before %s: %v", barrier, scheduler.join())
	default:
		t.Fatalf("scheduler waiting without reaching %s", barrier)
	}
	var zero T
	return zero
}

func sharedRepositorySource(
	t *testing.T,
	o *Orchestrator,
	p manifest.NamedResource,
) (map[string]any, []store.Child, *manifest.HelmRepository, manifest.NamedResource) {
	t.Helper()
	s := o.store
	doc := manifesttest.Document(
		&sourcev1.HelmRepository{
			Name:      "shared",
			Namespace: "apps",
			Spec: sourcev1.HelmRepositorySpec{
				Interval: metav1.Duration{Duration: time.Hour},
				URL:      "https://charts.example",
			},
		},
	)
	parseChildrenForTestResult2 := parseChildrenForTest(p, []map[string]any{doc}, manifest.ParseDocOptions{})
	children, _ := parseChildrenForTestResult2.Children, parseChildrenForTestResult2.Documents
	assert.FatalIf(t, len(children) != 1, "%v", "repository fixture was not parsed")
	original := children[0].Obj.(*manifest.HelmRepository)
	repo := original.Named()
	s.AddObject(original)
	o.index = &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		repo: {Productions: []manifest.Production{{Owner: p, Source: manifest.BootstrapSourceID}}},
		p:    {Productions: []manifest.Production{{Source: manifest.BootstrapSourceID}}},
	}}
	o.loader.Index = o.index
	return doc, children, original, repo
}

func sharedRepositoryConsumer(i int, repo manifest.NamedResource) *manifest.HelmRelease {
	hr := &manifest.HelmRelease{
		Name:      fmt.Sprintf("consumer-%d", i),
		Namespace: "apps",
		Chart:     manifest.HelmChart{Name: "demo", Version: "1.0.0", Source: repo},
		HelmReleaseSpec: helmv2.HelmReleaseSpec{
			Chart: &helmv2.HelmChartTemplate{
				Spec: helmv2.HelmChartTemplateSpec{
					Chart:   "demo",
					Version: "1.0.0",
					SourceRef: &helmv2.CrossNamespaceObjectReference{
						Kind:       repo.Kind,
						Name:       repo.Name,
						Namespace:  repo.Namespace,
						APIVersion: "",
					},
				},
			},
		},
	}
	return hr
}

type sharedRepositoryReleases []func()

func (rs sharedRepositoryReleases) releaseAll() {
	for _, release := range rs {
		release()
	}
}

func (rs sharedRepositoryReleases) beforeReturn(
	t *testing.T, arrival string, fetcher *sharedRepositoryChartFetcher, first *sharedRepositoryAcquisition,
) {
	t.Helper()
	if arrival == "before_return" {
		rs[1]()
		synctest.Wait()
		rs[2]()
		synctest.Wait()
		assert.ErrorIf(
			t,
			!first.reads.Valid(),
			"%v",
			"another release invalidated an independent generated chart acquisition",
		)
		fetcher.assertOverlap(t, first)
	}
}

func (rs sharedRepositoryReleases) afterAcceptance(arrival string) {
	if arrival == "after_acceptance" {
		rs[1]()
		synctest.Wait()
		rs[2]()
	}
}

func sharedRepositoryPublication(
	doc map[string]any,
	p manifest.NamedResource,
	testCaseInput testDAGDispatchSharedHelmRepositoryAcquisitionCaseInputs,
) map[string]any {
	nextDoc := manifest.DeepCopyMap(doc)
	nextDoc["metadata"].(map[string]any)["labels"] = map[string]any{
		"kustomize.toolkit.fluxcd.io/name": p.Name,
	}
	if (*testCaseInput.scenario) == "effective_input_change" {
		nextDoc["spec"].(map[string]any)["url"] = "https://changed.example"
	}
	return nextDoc
}

func (cs sharedRepositoryConsumers) waitFor(
	ctx context.Context,
	tasks *task.Service,
	id schedule.NodeID,
	permits []chan struct{},
) {
	for i, hr := range cs {
		if id == hr {
			tasks.
				YieldSlot(func() {
					waitSharedRepositoryBarrier(ctx, permits[i])
				})
		}
	}
}

func hiddenSharedRepositoryDeclaration(s *store.Store, id, repo manifest.NamedResource) bool {
	return id == repo && s.GetDeclaration(id) == nil
}

func (in testDAGDispatchSharedHelmRepositoryAcquisitionCaseInputs) changesRepository(
	id, repo manifest.NamedResource,
) bool {
	return id == repo && (*in.scenario) == "effective_input_change"
}

func (in testDAGDispatchSharedHelmRepositoryAcquisitionCaseInputs) reanchorsRepository(hidden bool) bool {
	return hidden && (*in.scenario) == "withdrawal_reanchor"
}

type sharedRepositoryAcquisition struct {
	reads *store.ReadSet
	id    manifest.NamedResource
	chart *manifest.HelmChartSource
}

const sharedRepositoryArchivePath = "/demo.tgz"

func sharedRepositoryArtifact(s *store.Store, id manifest.NamedResource, repoURL string) *store.SourceArtifact {
	artifact, _ := s.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
	if !artifact.Available() || artifact.Key == "" || artifact.URL != repoURL+sharedRepositoryArchivePath {
		return nil
	}
	return artifact
}

func watchSharedRepositoryArtifact(
	s *store.Store, repo, chart manifest.NamedResource, published chan<- struct{},
) func() {
	return s.AddListener(store.EventArtifactUpdated, func(id manifest.NamedResource, value any) {
		if id != chart {
			return
		}
		r, ok := s.Get[*manifest.HelmRepository](repo)
		artifact, _ := value.(*store.SourceArtifact)
		if !ok || artifact == nil || artifact != sharedRepositoryArtifact(s, id, r.URL) {
			return
		}
		select {
		case published <- struct{}{}:
		default:
		}
	}, false)
}

//nolint:paralleltest // These publications share one watcher and must arrive in order.
func TestWatchSharedRepositoryArtifact_RejectsInvalidPublication(t *testing.T) {
	s := store.New()
	original := &manifest.HelmRepository{Name: "shared", Namespace: "apps", URL: "https://old.example"}
	current := &manifest.HelmRepository{
		Name: original.Name, Namespace: original.Namespace, URL: "https://current.example",
	}
	repo := original.Named()
	chart := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindHelmChart,
		Namespace: "apps",
		Name:      "first",
	}
	other := chart
	other.Name = "other"
	s.AddObject(original)
	var stale store.ReadSet
	stale.Init(s, chart, nil)
	defer stale.Close()
	stale.GetDeclaration(repo)
	s.AddObject(current)
	assert.Equal(t, stale.Valid(), false)

	published := make(chan struct{}, 1)
	defer watchSharedRepositoryArtifact(s, repo, chart, published)()
	seen := 0
	defer s.AddListener(store.EventArtifactUpdated, func(manifest.NamedResource, any) { seen++ }, false)()
	url := current.URL + sharedRepositoryArchivePath
	archive := fstest.MapFS{}
	for _, tc := range []struct {
		name     string
		id       manifest.NamedResource
		artifact *store.SourceArtifact
	}{
		{"wrong chart", other, &store.SourceArtifact{Key: "other", URL: url, FS: archive}},
		{"stale URL", chart, &store.SourceArtifact{Key: "old-url", URL: original.URL + sharedRepositoryArchivePath, FS: archive}},
		{"unavailable", chart, &store.SourceArtifact{Key: "no-fs", URL: url}},
		{"stale reads", chart, &store.SourceArtifact{Key: "stale", URL: url, FS: archive, Reads: &stale}},
		{"missing key", chart, &store.SourceArtifact{URL: url, FS: archive}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := seen
			s.SetArtifact(tc.id, tc.artifact)
			assert.Equal(t, seen, before+1)
			assert.Equal(t, len(published), 0)
		})
	}
	s.SetArtifact(chart, &store.SourceArtifact{Key: "current", URL: url, FS: archive})
	assert.FatalIf(t, len(published) != 1, "valid artifact did not signal publication")
	<-published

	t.Run("withdrawal", func(t *testing.T) {
		before := seen
		s.SetArtifact(chart, nil)
		assert.Equal(t, seen, before+1)
		assert.Equal(t, len(published), 0)
	})
}

type sharedRepositoryRequests struct {
	index         []byte
	chart         []byte
	archivePermit <-chan struct{}

	mu   sync.Mutex
	hits map[string]map[string]int
}

func (r *sharedRepositoryRequests) count(url, path string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.hits[url][path]
}

func (r *sharedRepositoryRequests) assertTransfers(t *testing.T, oldURL, effectiveURL string) {
	t.Helper()
	t.Logf("HTTP requests by repository and path: %v", r.hits)
	assert.Equal(t, r.count(effectiveURL, testutil.HelmIndexPath()), 1)
	assert.Equal(t, r.count(effectiveURL, sharedRepositoryArchivePath), 1)
	if oldURL != effectiveURL {
		assert.Equal(t, r.count(oldURL, testutil.HelmIndexPath()), 0)
		assert.Equal(t, r.count(oldURL, sharedRepositoryArchivePath), 0)
	}
}

func serveSharedRepository(t *testing.T, permit <-chan struct{}) *sharedRepositoryRequests {
	t.Helper()
	chart := testutil.TarGz(t, map[string]string{
		"demo/Chart.yaml": manifesttest.ChartMetadata("demo", "1.0.0"),
		"demo/templates/configmap.yaml": manifesttest.YAML(
			manifesttest.ConfigMap("", "{{ .Release.Name }}-output", nil),
		),
	}, 0o644, gzip.DefaultCompression)
	index := []byte(
		testutil.HelmIndex(testutil.IndexedChart("demo", "1.0.0", "demo.tgz", digest.FromBytes(chart).Encoded())),
	)
	requests := &sharedRepositoryRequests{
		index:         index,
		chart:         chart,
		archivePermit: permit,
		hits:          make(map[string]map[string]int),
	}
	testutil.StubHTTPS(t, requests.serve)
	return requests
}

func (r *sharedRepositoryRequests) serve(request *http.Request) (*http.Response, error) {
	url := "https://" + request.Host
	path := request.URL.Path
	r.mu.Lock()
	if r.hits[url] == nil {
		r.hits[url] = make(map[string]int)
	}
	r.hits[url][path]++
	r.mu.Unlock()

	status := http.StatusOK
	var body []byte
	switch path {
	case testutil.HelmIndexPath():
		body = r.index
	case sharedRepositoryArchivePath:
		waitSharedRepositoryBarrier(request.Context(), r.archivePermit)
		body = r.chart
	default:
		status = http.StatusNotFound
	}
	return &http.Response{
		StatusCode: status, ProtoMajor: 1, ProtoMinor: 1,
		Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body)),
	}, nil
}
