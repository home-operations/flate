package orchestrator

import (
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/google/go-cmp/cmp"
	"oras.land/oras-go/v2/errdef"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest,tparallel // Worker cases compare the same generated name.
func TestRender_GeneratedValuesAndParentGates(t *testing.T) {
	t.Parallel()
	var generatedName string
	for _, tc := range []struct {
		workers int
	}{{2}, {4}} {
		t.Run(fmt.Sprintf("workers_%d", tc.workers), func(t *testing.T) {
			dir := t.TempDir()
			testutil.WriteGeneratedValuesCluster(t, dir)
			const cipher = "ENC[AES256_GCM,data:YWJj,iv:ZGVm,tag:Z2hp,type:str]"
			testutil.WriteManifests(
				t,
				dir,
				"charts/app/templates/secret.yaml",
				&corev1.Secret{
					Name:       "{{ .Release.Name }}-secret",
					Namespace:  "flux-system",
					StringData: map[string]string{"token": cipher},
				},
			)
			o, err := newTestOrchestrator(
				t,
				Tree{Path: dir, RepoRoot: dir},
				Config{CacheDir: t.TempDir(), Concurrency: tc.workers},
			)
			assert.FatalIf(t, err != nil, "%v", err)
			assert.FatalIf(
				t,
				o.hrc.Store != o.store || o.hrc.Tasks != o.tasks,
				"%v",
				"HelmRelease base controller wiring changed",
			)
			{
				bootstrapErr := o.bootstrap(t.Context())
				assert.FatalIf(t, bootstrapErr != nil, "%v", bootstrapErr)
			}
			a := testutil.HelmReleaseID("flux-system", "a")
			assert.FatalIf(t, o.store.GetObject(a) != nil ||
				parentsForTest(o.index)[a] != testutil.KustomizationID(
					"flux-system",
					"apps",
				), "raw HR arrived or parent gate missing: %s parent=%s", a, parentsForTest(o.index)[a])
			res, err := o.collectResult(t.Context(), o.run(t.Context()))
			t.Cleanup(res.Close)
			assert.FatalIf(
				t,
				err != nil || len(res.Failed) != 0 || len(res.Blocked) != 0,
				"Render err=%v failures=%v blockers=%v",
				err,
				res.Failed,
				res.Blocked,
			)
			generatedName = assertGeneratedValues(t, o, generatedName)
			{
				info, _ := o.store.GetStatus(
					testutil.KustomizationID("flux-system", "apps"),
				)
				assert.FatalIf(t, info.Status != store.StatusReady, "enclosing KS status=%+v", info)
			}
		})
	}
}

func TestRenderTrees_ExcludedOrderingAndPromotion(t *testing.T) {
	t.Parallel()
	for _, broken := range []bool{false, true} {
		t.Run(fmt.Sprintf("broken_source_%v", broken), func(t *testing.T) {
			t.Parallel()
			testExcludedOrderingAndPromotion(t, broken)
		})
	}
	t.Run("selected malformed reference", func(t *testing.T) {
		t.Parallel()
		testSelectedMalformedOrderingReference(t)
	})
}

func TestRenderTrees_UnknownOrderingTargetStillFails(t *testing.T) {
	t.Parallel()
	baseDir, headDir := t.TempDir(), t.TempDir()
	testutil.WriteFilteredOrderingCluster(t, baseDir, "v1", false)
	testutil.WriteFilteredOrderingCluster(t, headDir, "v2", false)
	for _, dir := range []string{baseDir, headDir} {
		testutil.WriteFile(
			t,
			dir,
			"flux/selected.yaml",
			manifesttest.YAML(dagOwner("selected", "apps/selected", "unknown")),
		)
	}
	renderedTrees2, err := renderTreesForTest(t.Context(), t,
		[]Tree{
			{RepoRoot: baseDir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeBase}},
			{RepoRoot: headDir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}},
		},
		Config{Concurrency: 2, CacheDir: t.TempDir()},
	)
	base, head := renderedTrees2[0], renderedTrees2[1]
	assert.FatalIf(t, err == nil, "%v", "selected unknown ordering target was ignored")
	for _, side := range []Rendered{base, head} {
		info := side.Result.Failed[testutil.KustomizationID("flux-system", "selected")]
		assert.FatalIf(
			t,
			info.Status != store.StatusFailed || !strings.Contains(info.String(), "unknown: dependency not found"),
			"missing target diagnosis lost: %+v",
			info,
		)
	}
}

func assertExcludedOrderingRecords(t *testing.T, side Rendered) {
	t.Helper()
	selectedKS := testutil.KustomizationID("flux-system", "selected")
	selectedHR := testutil.HelmReleaseID("flux-system", "selected")
	chart := manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindHelmChart, Namespace: "flux-system", Name: "shared-chart",
	}
	for recordIndex := range side.Result.Work {
		record := &side.Result.Work[recordIndex]
		assert.Equal(t, record.Key.Tree, side.ID)
		assert.Equal(t, record.Counts.RemoteTransfers, uint64(0))
		if record.Key.Phase == manifest.WorkCache || record.Key.Phase == manifest.WorkAcquisition {
			source := manifest.BootstrapSourceID
			switch record.Key.Owner {
			case selectedKS:
				source = manifest.NamedResource{
					Group:     manifest.SourceDomain,
					Kind:      manifest.KindGitRepository,
					Namespace: "flux-system",
					Name:      "shared",
				}
			case selectedHR:
				source = chart
			case manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindOCIRepository,
				Namespace: "flux-system",
				Name:      "selected-source",
			}:
				source = record.Key.Owner
			}
			assert.Equal(t, record.Key.Source, source)
			assert.Equal(t, record.Key.Input != "", true)
		}
	}
}

func assertExcludedOrderingWork(t *testing.T, side Rendered, probe *sourcecache.Cache, failedInput string) {
	t.Helper()
	broken := failedInput != ""
	sourceID := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindOCIRepository,
		Namespace: "flux-system",
		Name:      "selected-source",
	}
	assert.FatalIf(t, side.Result == nil, "%v", "snapshot result missing")
	assert.Diff(
		t,
		witnessWork(side.Result.Work, manifest.WorkKustomize),
		map[manifest.NamedResource]uint64{{}: 1, testutil.KustomizationID("flux-system", "selected"): 1},
	)
	helm := map[manifest.NamedResource]uint64{}
	if !broken {
		helm[testutil.HelmReleaseID("flux-system", "selected")] = 1
	}
	assert.Diff(t, witnessWork(side.Result.Work, manifest.WorkHelm), helm)
	assert.Diff(t, witnessWork(side.Result.Work, manifest.WorkEvaluation), map[manifest.NamedResource]uint64{})
	assert.Diff(t, witnessWork(side.Result.Work, manifest.WorkPostRender), map[manifest.NamedResource]uint64{})
	wantAcquisitions := map[manifest.NamedResource]manifest.WorkCounts{
		{}: {Attempts: 1, Completed: 1, LocalAcquisitions: 1},
	}
	if broken && workCounts(side.Result.Work, sourceID, manifest.WorkCache).CacheService == 0 {
		wantAcquisitions[sourceID] = manifest.WorkCounts{Attempts: 1, Failures: 1}
	}
	assert.Diff(t, witnessPhaseCounts(side.Result.Work, manifest.WorkAcquisition), wantAcquisitions)
	wantCache := excludedOrderingRenderCache(t, side.Result.Work, probe)
	if broken {
		key := manifest.WorkKey{
			Tree: side.ID, Owner: sourceID, Source: sourceID, Phase: manifest.WorkCache, Input: failedInput,
		}
		wantCache[key] = manifest.WorkCounts{
			Attempts:     1,
			Failures:     1,
			CacheService: workCounts(side.Result.Work, sourceID, manifest.WorkCache).CacheService,
		}
	}
	assert.Equal(t, excludedOrderingCacheDiff(side.Result.Work, wantCache), "")
	assertExcludedOrderingPreparation(t, side, broken, probe.CanPersistRenders())
	assertExcludedOrderingRecords(t, side)
}

func excludedOrderingRenderCache(
	t *testing.T, work manifest.WorkSummary, probe *sourcecache.Cache,
) map[manifest.WorkKey]manifest.WorkCounts {
	t.Helper()
	entry := testutil.KustomizationID("\x00", ".")
	selected := testutil.KustomizationID("flux-system", "selected")
	release := testutil.HelmReleaseID("flux-system", "selected")
	pending := map[manifest.NamedResource]manifest.WorkCounts{
		{}:       {Attempts: 1, Completed: 1},
		entry:    {Attempts: 1, Completed: 1},
		selected: {Attempts: 2, Completed: 2},
		release:  {Attempts: 1, Completed: 1},
	}
	persistent := probe.CanPersistRenders()
	if !persistent {
		pending[entry] = manifest.WorkCounts{Attempts: 1, Completed: 1, CacheService: 1}
		pending[selected] = manifest.WorkCounts{Attempts: 2, Completed: 2, CacheService: 1}
	}
	accepted := map[manifest.NamedResource]manifest.WorkCounts{
		{}:       {Attempts: 4, Completed: 1, Failures: 3},
		entry:    {Attempts: 3, Completed: 3, CacheService: 2},
		selected: {Attempts: 7, Completed: 4, Failures: 3, CacheService: 2},
		release:  {Attempts: 3, Completed: 1, Failures: 2},
	}

	lookups := []struct {
		mode   sourcecache.RenderMode
		counts map[manifest.NamedResource]manifest.WorkCounts
	}{
		{sourcecache.RenderPending, pending},
		{sourcecache.RenderAccepted, accepted},
	}
	if !persistent {
		lookups = lookups[:1]
	}
	want := make(map[manifest.WorkKey]manifest.WorkCounts)
	for i := range work {
		render := &work[i].Key
		if render.Phase != manifest.WorkKustomize && render.Phase != manifest.WorkHelm {
			continue
		}
		owners := []manifest.NamedResource{render.Owner}
		if render.Owner == (manifest.NamedResource{}) {
			// Entry reconciliation reuses the root prepared during discovery.
			owners = append(owners, entry)
		}
		for _, lookup := range lookups {
			key := orderingCacheKey(t, probe, render, lookup.mode)
			for _, owner := range owners {
				key.Owner = owner
				want[key] = lookup.counts[owner]
			}
		}
	}
	return want
}

func orderingCacheKey(
	t *testing.T, probe *sourcecache.Cache, render *manifest.WorkKey, mode sourcecache.RenderMode,
) manifest.WorkKey {
	t.Helper()
	recorder := manifest.WorkRecorder{Key: *render}
	scope := recorder.Scope()
	_, _, _, err := probe.Blob(t.Context(), sourcecache.BlobKey{Content: render.Input, Render: mode},
		&sourcecache.Policy{Work: scope.RenderWork().Pending()}, nil)
	assert.FatalIf(t, !errors.Is(err, errdef.ErrNotFound), "empty cache lookup: %v", err)
	work := scope.Snapshot(0)
	for i := range work {
		if work[i].Key.Phase == manifest.WorkCache {
			return work[i].Key
		}
	}
	t.Fatalf("missing cache address for %v", *render)
	return manifest.WorkKey{}
}

func excludedOrderingCacheDiff(work manifest.WorkSummary, want map[manifest.WorkKey]manifest.WorkCounts) string {
	var cacheRows manifest.WorkSummary
	for i := range work {
		if work[i].Key.Phase == manifest.WorkCache {
			cacheRows = append(cacheRows, work[i])
		}
	}
	cacheRows = cacheRows.Normalize()
	got := make(map[manifest.WorkKey]manifest.WorkCounts, len(cacheRows))
	for i := range cacheRows {
		got[cacheRows[i].Key] = cacheRows[i].Counts
	}
	return cmp.Diff(want, got)
}

func TestExcludedOrderingCache_RejectsDuplicateLookups(t *testing.T) {
	t.Parallel()
	key := manifest.WorkKey{
		Tree:  manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
		Owner: testutil.KustomizationID("flux-system", "selected"), Phase: manifest.WorkCache,
		Source: manifest.NamedResource{
			Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "flux-system", Name: "shared",
		},
		Input: "pending-selected",
	}
	lookup := manifest.WorkCounts{Attempts: 1, Completed: 1}
	work := manifest.WorkSummary{{Key: key, Counts: lookup}, {Key: key, Counts: lookup}}
	want := map[manifest.WorkKey]manifest.WorkCounts{key: {Attempts: 2, Completed: 2}}
	assert.Equal(t, excludedOrderingCacheDiff(work, want), "")
	assert.Equal(t, work[0].Counts, lookup)
	work[1].Counts.Add(&lookup)
	assert.Equal(t, strings.Contains(excludedOrderingCacheDiff(work, want), "Attempts:"), true)
}

func testExcludedOrderingAndPromotion(t *testing.T, broken bool) {
	t.Helper()
	reason := sourcecache.RenderPersistenceDisabledReason()
	t.Logf("render persistence: backing=disk disabled reason=%q", reason)
	baseDir, headDir := excludedOrderingFixture(t, broken)
	renderedTrees1, err := renderOrderingTreesForTest(t, baseDir, headDir)
	base, head := renderedTrees1[0], renderedTrees1[1]
	assert.FatalIf(t, (err != nil) != broken, "RenderTrees error=%v, want failure=%v", err, broken)
	sourceID := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindOCIRepository,
		Namespace: "flux-system",
		Name:      "selected-source",
	}
	probe, probeErr := sourcecache.New(t.Context(), t.TempDir())
	assert.NoError(t, probeErr)
	t.Cleanup(func() { assert.NoError(t, probe.Close()) })
	var failedInput string
	if broken {
		var produced, served manifest.WorkCounts
		for _, side := range []Rendered{base, head} {
			produced.Add(new(workCounts(side.Result.Work, sourceID, manifest.WorkAcquisition)))
			served.Add(new(workCounts(side.Result.Work, sourceID, manifest.WorkCache)))
			for i := range side.Result.Work {
				key := &side.Result.Work[i].Key
				if key.Phase == manifest.WorkAcquisition && key.Owner == sourceID {
					if failedInput == "" {
						failedInput = key.Input
					}
					assert.Equal(t, key.Input, failedInput)
				}
			}
		}
		assert.FatalIf(t, failedInput == "", "missing acquisition key for failed source")
		assert.Equal(t, produced.Attempts+served.CacheService, uint64(2))
		assert.Equal(t, produced, manifest.WorkCounts{Attempts: produced.Attempts, Failures: produced.Attempts})
		assert.Equal(t, served, manifest.WorkCounts{Attempts: 2, Failures: 2, CacheService: served.CacheService})
		assert.Equal(t, served.CacheService <= 1, true)
	}
	for _, side := range []Rendered{base, head} {
		assertExcludedOrderingWork(t, side, probe, failedInput)
		assertExcludedOrderingState(t, side, broken)
	}
	if !broken {
		for i, side := range []Rendered{base, head} {
			assertExcludedOrderingDocuments(t, side, i)
		}
	}
}

func assertExcludedOrderingState(t *testing.T, side Rendered, broken bool) {
	t.Helper()
	chart := manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindHelmChart, Namespace: "flux-system", Name: "shared-chart",
	}
	st := side.store
	selected := testutil.HelmReleaseID("flux-system", "selected")
	assertExcludedOrderingSiblings(t, side)
	if broken {
		source := manifest.NamedResource{
			Group:     sourcev1.GroupVersion.Group,
			Kind:      manifest.KindOCIRepository,
			Namespace: "flux-system",
			Name:      "selected-source",
		}
		assert.FatalIf(t, st.GetObject(source) == nil || side.Result.Failed[source].Status != store.StatusFailed ||
			side.Result.Failed[selected].Status != store.StatusFailed, "selected source failure hidden: objects=%v failures=%v", st.GetObject(source), side.Result.Failed)
		return
	}
	assert.FatalIf(
		t,
		side.Err != nil || len(side.Result.Failed) != 0 || len(side.Result.Blocked) != 0,
		"excluded chain contaminated snapshot: error=%v failures=%v",
		side.Err,
		side.Result.Failed,
	)
	assert.FatalIf(
		t,
		st.GetArtifact(testutil.KustomizationID("flux-system", "selected"), store.ArtifactContent) == nil,
		"%v",
		"selected KS was skipped instead of reconciled",
	)
	assert.FatalIf(
		t,
		st.GetObject(chart) == nil || !side.selection.Snapshot().Reconcile(chart),
		"required shared chart was not admitted: %s",
		chart,
	)
	otherSource := manifest.NamedResource{
		Group:     sourcev1.GroupVersion.Group,
		Kind:      manifest.KindOCIRepository,
		Namespace: "flux-system",
		Name:      "selected-source",
	}
	{
		projected, _ := Select([]Rendered{side}, nil, []manifest.NamedResource{otherSource}, nil)
		info, known := projected[0].Statuses[otherSource]
		assert.FatalIf(t, side.selection.Snapshot().Reconcile(otherSource) ||
			(known || st.GetObject(otherSource) != nil) &&
				info.Outcome() != store.OutcomeUnchanged, "excluded source sibling was activated: %+v", info)
	}
	assert.FatalIf(
		t,
		st.GetArtifact(otherSource, store.ArtifactContent) != nil,
		"%v",
		"excluded source sibling was fetched",
	)
	for _, id := range []manifest.NamedResource{
		selected, testutil.KustomizationID("flux-system", "selected"),
		{Group: sourcev1.GroupVersion.Group, Kind: manifest.KindGitRepository, Namespace: "flux-system", Name: "shared"},
	} {
		assert.FatalIf(
			t,
			st.GetObject(id) == nil || !side.selection.Snapshot().Reconcile(id),
			"selected source or consumer missing: %s",
			id,
		)
		{
			info, _ := st.GetStatus(id)
			assert.FatalIf(t, info.Status != store.StatusReady, "selected resource not Ready: %s %+v", id, info)
		}
	}
	assert.FatalIf(t, st.GetObject(
		manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "selected-values"},
	) == nil, "%v", "required values data was not rendered")
}

func assertExcludedOrderingDocuments(t *testing.T, side Rendered, i int) {
	t.Helper()
	batches := canonicalBatches(side.Result)
	assert.FatalIf(t, len(batches) != 3 || batches[0].Parent != testutil.HelmReleaseID("flux-system", "selected") ||
		batches[1].Parent != side.entryBinding.Producer ||
		batches[2].Parent != testutil.KustomizationID(
			"flux-system",
			"selected",
		), "unexpected selected producer batches: %+v", batches)
	var declarations []map[string]any
	for _, name := range []string{"selected", "monitor-a", "monitor-b", "source"} {
		body, err := fs.ReadFile(side.cfg.Input.FS, "flux/"+name+".yaml")
		assert.NoError(t, err)
		parsed, err := testutil.DecodeDocs(strings.NewReader(string(body)))
		assert.NoError(t, err)
		declarations = append(declarations, parsed...)
	}
	assert.Diff(t, batches[1].Documents, declarations)
	assert.FatalIf(
		t,
		len(batches[0].Documents) != 1 || len(batches[2].Documents) != 2,
		"unexpected selected document order: %+v",
		batches,
	)
	cm := batches[0].Documents[0]
	meta, _ := cm["metadata"].(map[string]any)
	data, _ := cm["data"].(map[string]any)
	want := "v1"
	if i == 1 {
		want = "v2"
	}
	assert.FatalIf(
		t,
		cm["kind"] != manifest.KindConfigMap || meta["name"] != "selected-rendered" || data["greeting"] != want,
		"rendered chart values = %+v, want %s",
		cm,
		want,
	)
	hrDoc, valuesDoc := batches[2].Documents[0], batches[2].Documents[1]
	valuesMeta, _ := valuesDoc["metadata"].(map[string]any)
	hrMeta, _ := hrDoc["metadata"].(map[string]any)
	spec, _ := hrDoc["spec"].(map[string]any)
	values, _ := spec["values"].(map[string]any)
	assert.FatalIf(t, valuesDoc["kind"] != manifest.KindConfigMap || valuesMeta["name"] != "selected-values" ||
		hrDoc["kind"] != manifest.KindHelmRelease ||
		hrMeta["name"] != "selected" ||
		values["greeting"] != want, "selected producer document order or values differ: %+v", batches[2].Documents)
}

func assertExcludedOrderingPreparation(t *testing.T, side Rendered, broken, persistent bool) {
	t.Helper()
	selectedHR := testutil.HelmReleaseID("flux-system", "selected")
	chart := manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindHelmChart, Namespace: "flux-system", Name: "shared-chart",
	}
	prepares := excludedOrderingPreparations(side, broken, persistent)
	if broken {
		source := manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindOCIRepository,
			Namespace: "flux-system",
			Name:      "selected-source",
		}
		prepares[manifest.WorkKey{Tree: side.ID, Owner: source, Source: source, Phase: manifest.WorkPreparation}] = manifest.WorkCounts{
			Attempts:       1,
			Completed:      1,
			OwnerPrepares:  1,
			FileEntries:    2,
			RawKeyPrepares: 1,
		}
		prepares[manifest.WorkKey{
			Tree: side.ID, Owner: selectedHR, Source: source, Phase: manifest.WorkPreparation,
		}] = manifest.WorkCounts{Attempts: 1, Completed: 1, OwnerPrepares: 1}
	} else {
		chartPreparation := workCounts(side.Result.Work, chart, manifest.WorkPreparation)
		assert.Equal(t, chartPreparation.Attempts, uint64(1))
		assert.Equal(t, chartPreparation.FileEntries, uint64(2))
		prepares[manifest.WorkKey{Tree: side.ID, Owner: chart, Source: chart, Phase: manifest.WorkPreparation}] = manifest.WorkCounts{
			Attempts:      1,
			Completed:     1,
			OwnerPrepares: 1,
			FileEntries:   2,
		}
		helmPreparation := manifest.WorkCounts{Attempts: 3, Completed: 3, OwnerPrepares: 3, RawKeyPrepares: 4}
		if !persistent {
			helmPreparation.RawKeyPrepares = 3
		}
		prepares[manifest.WorkKey{
			Tree: side.ID, Owner: selectedHR, Source: chart, Phase: manifest.WorkPreparation,
		}] = helmPreparation
	}
	assertWitnessPreparations(t, witnessPreparations(side.Result.Work).counts, prepares)
}

func assertGeneratedValues(t *testing.T, o *Orchestrator, generatedName string) string {
	t.Helper()
	for _, name := range []string{"a", "b"} {
		id := testutil.HelmReleaseID("flux-system", name)
		hr, ok := o.store.Get[*manifest.HelmRelease](id)
		assert.FatalIf(t, !ok, "HR missing: %s", id)
		if name == "a" {
			assert.FatalIf(
				t,
				len(hr.ValuesFrom) != 1 || !strings.HasPrefix(hr.ValuesFrom[0].Name, "generated-values-"),
				"HR did not retain rewritten reference: %+v",
				hr,
			)
			ref := hr.ValuesFrom[0].Name
			assert.FatalIf(
				t,
				generatedName != "" && ref != generatedName,
				"generated reference varies by entry or concurrency: %q != %q",
				ref,
				generatedName,
			)
			generatedName = ref
			cmID := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: id.Namespace, Name: ref}
			cm, found := o.store.Get[*manifest.ConfigMap](cmID)
			assert.FatalIf(
				t,
				!found ||
					cm.Data["values.yaml"] != manifesttest.YAML(map[string]any{"greeting": "hello", "replicas": 2}),
				"generated values unavailable: %+v",
				cm,
			)
		}
		renderedID := manifest.NamedResource{
			Kind:      manifest.KindConfigMap,
			Namespace: id.Namespace,
			Name:      name + "-rendered",
		}
		rendered, ok := o.store.Get[*manifest.ConfigMap](renderedID)
		assert.FatalIf(
			t,
			!ok || rendered.Data["greeting"] != "hello" || rendered.Data["replicas"] != "2",
			"effective chart values differ: %+v",
			rendered,
		)
		secretID := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: id.Namespace, Name: name + "-secret"}
		secret, ok := o.store.Get[*manifest.Secret](secretID)
		assert.FatalIf(t, !ok, "emitted Secret missing: %s", secretID)
		result, err := secret.Value("token")
		value, present := result.Value, result.Found
		assert.FatalIf(
			t,
			err != nil || !present || !result.Encrypted || value != "",
			"encrypted token projection: %q %t %v",
			value,
			present,
			err,
		)
		{
			info, _ := o.store.GetStatus(id)
			assert.FatalIf(t, info.Status != store.StatusReady, "HR status=%+v", info)
		}
	}
	return generatedName
}

func excludedOrderingPreparations(side Rendered, broken, persistent bool) map[manifest.WorkKey]manifest.WorkCounts {
	entry := testutil.KustomizationID("\x00", ".")
	selectedKS := testutil.KustomizationID("flux-system", "selected")
	alias := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "flux-system",
		Name:      "shared",
	}
	entryAttempts := uint64(2)
	if broken {
		entryAttempts++
	}
	bootstrapKeys, selectedKeys := uint64(4), uint64(6)
	var entryWalkFiles, entryWalkEdges uint64
	if !persistent {
		bootstrapKeys, selectedKeys = 2, 4
		// Without recorded inputs, failure checks revisit both recipes and the four Flux files.
		entryWalkFiles, entryWalkEdges = 6, 5
	}
	prepares := map[manifest.WorkKey]manifest.WorkCounts{
		{Tree: side.ID, Source: manifest.BootstrapSourceID, Phase: manifest.WorkPreparation}: {
			Attempts:       6,
			Completed:      6,
			OwnerPrepares:  6,
			RawKeyPrepares: bootstrapKeys,
			FileEntries:    153 + entryWalkFiles,
			ReaderEdges:    31 + entryWalkEdges,
		},
		{Tree: side.ID, Source: alias, Phase: manifest.WorkPreparation}: {FileEntries: 10, ReaderEdges: 7},
		{
			Tree:   side.ID,
			Owner:  manifest.BootstrapSourceID,
			Source: manifest.BootstrapSourceID,
			Phase:  manifest.WorkPreparation,
		}: {Attempts: 1, Completed: 1, OwnerPrepares: 1},
		{Tree: side.ID, Owner: alias, Source: alias, Phase: manifest.WorkPreparation}: {
			Attempts:      4,
			Completed:     4,
			OwnerPrepares: 4,
			FileEntries:   8,
			ReaderEdges:   7,
		},
		{Tree: side.ID, Owner: entry, Source: manifest.BootstrapSourceID, Phase: manifest.WorkPreparation}: {
			Attempts:       entryAttempts,
			Completed:      entryAttempts,
			OwnerPrepares:  entryAttempts,
			RawKeyPrepares: 2,
			FileEntries:    11,
		},
		{Tree: side.ID, Owner: selectedKS, Source: alias, Phase: manifest.WorkPreparation}: {
			Attempts: 3, Completed: 3, OwnerPrepares: 3, RawKeyPrepares: selectedKeys, ReaderEdges: 0,
		},
	}
	if side.ID.Side == manifest.TreeBase {
		prepares[manifest.WorkKey{
			Tree: side.ID, Source: manifest.BootstrapSourceID, Phase: manifest.WorkPreparation,
		}] = manifest.WorkCounts{
			Attempts:       6,
			Completed:      6,
			OwnerPrepares:  6,
			RawKeyPrepares: bootstrapKeys,
			FileEntries:    335 + entryWalkFiles,
			ReaderEdges:    41 + entryWalkEdges,
		}
		prepares[manifest.WorkKey{Tree: side.ID, Owner: alias, Source: alias, Phase: manifest.WorkPreparation}] = manifest.WorkCounts{
			Attempts:      4,
			Completed:     4,
			OwnerPrepares: 4,
			FileEntries:   140,
			ReaderEdges:   7,
		}
	}
	return prepares
}

func testSelectedMalformedOrderingReference(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "kustomization.yaml", manifesttest.Resources("ks.yaml", "peer.yaml", "good.yaml"))
	testutil.WriteFile(t, dir, "ks.yaml", manifesttest.YAML(dagOwner("apps", "apps", "")))
	testutil.WriteFile(t, dir, "peer.yaml", manifesttest.YAML(dagOwner("peer", "broken", "")))
	testutil.WriteFile(t, dir, "good.yaml", manifesttest.YAML(dagOwner("good", "good", "")))
	testutil.WriteFile(t, dir, "good/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, dir, "good/cm.yaml", manifesttest.ConfigMap("", "healthy", nil))
	testutil.WriteFile(
		t,
		dir,
		"broken/kustomization.yaml",
		manifesttest.Resources("missing.yaml", "../apps/invalid.yaml"),
	)
	testutil.WriteFile(t, dir, "apps/kustomization.yaml", manifesttest.Resources("invalid.yaml"))
	testutil.WriteManifests(
		t,
		dir,
		"apps/invalid.yaml",
		&fluxopv1.ResourceSet{
			Name:      "invalid",
			Namespace: "flux-system",
			Spec: fluxopv1.ResourceSetSpec{
				DependsOn: []fluxopv1.Dependency{{APIVersion: "example.test/", Kind: "Widget", Name: "missing"}},
			},
		},
	)
	renderedSingleton1, err := renderTreesForTest(t.Context(), t,
		[]Tree{{Path: dir, RepoRoot: dir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
		Config{RecordWork: true, Concurrency: 2, CacheDir: t.TempDir()},
	)
	assert.FatalIf(t, len(renderedSingleton1) != 1, "missing render: %v", err)
	o := renderedSingleton1[0].Orchestrator
	res := renderedSingleton1[0].Result
	assert.FatalIf(
		t,
		err == nil || !strings.Contains(err.Error(), "ResourceSet.fluxcd.controlplane.io/flux-system/invalid") ||
			strings.Count(
				err.Error(),
				"ResourceSet spec.dependsOn[0].apiVersion",
			) != 1,
		"selected malformed reference lost its source: %v",
		err,
	)
	{
		info := res.Failed[testutil.KustomizationID("flux-system", "peer")]
		assert.FatalIf(t, !strings.Contains(
			info.String(),
			"missing.yaml",
		), "input error overwrote the reader's render failure: %+v", info)
	}
	runs := []Rendered{{Orchestrator: o, Result: res, Err: err}}
	for _, name := range []string{"apps", "good"} {
		projectedResults0, projectionErrors0 := Select(
			runs,
			err,
			[]manifest.NamedResource{testutil.KustomizationID("flux-system", name)},
			nil,
		)
		_, selectedErr, remainder := projectedResults0, projectionErrors0.Selected, projectionErrors0.Remaining
		assert.FatalIf(
			t,
			remainder != nil || (selectedErr != nil) != (name == "apps"),
			"selection %s: error=%v remainder=%v",
			name,
			selectedErr,
			remainder,
		)
	}
}

func assertExcludedOrderingSiblings(t *testing.T, side Rendered) {
	t.Helper()
	st := side.store
	for _, id := range []manifest.NamedResource{
		testutil.KustomizationID("flux-system", "monitor-a"), testutil.KustomizationID("flux-system", "monitor-b"),
		testutil.HelmReleaseID("flux-system", "monitor-a"),
		testutil.HelmReleaseID("flux-system", "monitor-b"),
		{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "excluded-values"},
	} {
		assert.ErrorIf(
			t,
			(id.Kind != manifest.KindKustomization && st.GetObject(id) != nil) ||
				side.selection.Snapshot().Reconcile(id),
			"excluded sibling or ordering target admitted: %s",
			id,
		)
	}
	excludedSource := manifest.NamedResource{
		Group:     sourcev1.GroupVersion.Group,
		Kind:      manifest.KindGitRepository,
		Namespace: "flux-system",
		Name:      "excluded-source",
	}
	{
		projected, _ := Select([]Rendered{side}, nil, []manifest.NamedResource{excludedSource}, nil)
		info, known := projected[0].Statuses[excludedSource]
		assert.FatalIf(t, side.selection.Snapshot().Reconcile(excludedSource) ||
			(known || st.GetObject(excludedSource) != nil) &&
				info.Outcome() != store.OutcomeUnchanged, "discovered excluded source was activated: %+v", info)
	}
	assert.FatalIf(t, st.GetArtifact(excludedSource, store.ArtifactContent) != nil, "%v", "excluded source was fetched")
}
