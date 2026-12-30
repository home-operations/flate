package helm

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"maps"
	"slices"
	"testing"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	corev1 "k8s.io/api/core/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	"oras.land/oras-go/v2/errdef"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestTemplate_AcceptedHistory(t *testing.T) {
	t.Parallel()
	chartDir := t.TempDir()
	testutil.WriteFile(t, chartDir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteManifests(t, chartDir, "mychart/templates/cm.yaml", manifesttest.ConfigMap("", "original", nil))
	root := t.TempDir()
	owner := cachetest.New(t, root, cache.New)
	client := NewClient(owner, nil)
	hr := newHR()
	hr.TargetNamespace = "runtime"
	input := RenderOptions{
		SkipCRDs:  true,
		SkipKinds: []string{manifest.KindCustomResourceDefinition, manifest.KindSecret},
		Sources:   localChartResolver(t, "chart-repo", "flux-system", chartDir),
	}
	t.Run("disabled preparation", func(t *testing.T) {
		t.Parallel()
		testTemplateAcceptedHistoryDisabledPreparation(
			t,
			&testTemplateAcceptedHistoryDisabledPreparationInputs{hr: &hr, input: &input},
		)
	},
	)
	docs, receipt, err := testutil.RenderMaps(client.Template(t.Context(), hr, nil, input))
	assert.NoError(t, err)

	assert.FatalIf(t, receipt == nil, "%s", "successful raw template supplied no receipt")

	frame := receipt.Value().(renderFrame)
	frame.Rebind(frame.Inputs.Fingerprint())
	frame.Header.Analysis = (&chartDescription{chart: frame.Header.chart, analysis: frame.Header.Analysis}).analyze()
	frame.Stored, err = frame.Encode(frameDomain, frame.Header)
	assert.NoError(t, err)
	original := bytes.Clone(frame.Output)
	docs[0]["metadata"].(map[string]any)["name"] = "mutated"
	assert.Equal(t, bytes.Equal(receipt.Value().(renderFrame).Output, original), true)
	raw, err := testutil.DecodeRender(frame.Output)
	assert.NoError(t, err)
	assert.Equal(t, hasRenderField(raw, "name", "original"), true)
	key := cache.BlobKey{Content: frame.Key, Render: cache.RenderAccepted}
	{
		_, _, _, blobErr := owner.Blob(
			t.Context(),
			key,
			&cache.Policy{MaxAge: cache.Forever},
			nil,
		)
		assert.FatalIf(t, !errors.Is(
			blobErr,
			errdef.ErrNotFound,
		), "standalone template wrote durable output: %v", blobErr)
	}
	assert.NoError(
		t,
		client.cache.RecordRender(
			t.Context(),
			cache.RenderAcceptance{
				Owner:   hr.Named(),
				Receipt: receipt,
				Sources: []manifest.SourceEvidence{},
				Records: nil,
			},
		),
	)
	assert.NoError(
		t,
		client.cache.RecordRender(
			t.Context(),
			cache.RenderAcceptance{
				Owner:   hr.Named(),
				Receipt: nil,
				Sources: []manifest.SourceEvidence{},
				Records: emptyRenderInventory,
			},
		),
	)
	input.Admit = func(RenderAdmission) (bool, error) { t.Fatal("history called Admit"); return false, nil }
	{
		previous, complete := client.PreviousRender(t.Context(), hr, nil, input)
		assert.FatalIf(t, complete || previous != nil, "%s", "unaccepted template supplied history")
	}
	t.Run("durable", func(t *testing.T) {
		t.Parallel()
		testTemplateAcceptedHistoryDurable(
			t,
			&testTemplateAcceptedHistoryDurableInputs{
				root:    &root,
				client:  &client,
				hr:      &hr,
				input:   &input,
				receipt: &receipt,
				err:     &err,
				frame:   &frame,
				raw:     &raw,
				key:     &key,
			},
		)
	},
	)
}

type testTemplateAcceptedHistoryDurableInputs struct {
	root    *string
	client  **Client
	hr      **manifest.HelmRelease
	input   *RenderOptions
	receipt **manifest.RenderReceipt
	err     *error
	frame   *renderFrame
	raw     *[]map[string]any
	key     *cache.BlobKey
}

func testTemplateAcceptedHistoryDurable(t *testing.T, testCaseInput *testTemplateAcceptedHistoryDurableInputs) {
	t.Helper()

	persistent := cache.RenderPersistenceDisabledReason() == ""
	child := manifest.NamedResource{
		Group:     manifest.FluxKustomizeDomain,
		Kind:      manifest.KindKustomization,
		Namespace: "apps",
		Name:      "child",
	}
	records := map[manifest.NamedResource]manifest.DiscoveryRecord{
		child: {
			Application:  `{"kind":"Kustomization","spec":{"path":"./entry"}}`,
			Refs:         []manifest.NamedResource{manifest.BootstrapSourceID},
			ContentRoots: map[manifest.NamedResource][]string{manifest.BootstrapSourceID: {"apps/blue"}},
		},
	}
	assert.NoError(
		t, (*testCaseInput.client).cache.RecordRender(
			t.Context(),
			cache.RenderAcceptance{
				Owner:   (*testCaseInput.hr).Named(),
				Receipt: (*testCaseInput.receipt),
				Sources: []manifest.SourceEvidence{},
				Records: maps.All(records),
			},
		),
	)
	assert.NoError(t, (*testCaseInput.client).cache.RecordRender(t.Context(), cache.RenderAcceptance{
		Owner: (*testCaseInput.hr).Named(), Receipt: *testCaseInput.receipt, Records: emptyRenderInventory,
	}))
	fresh := NewClient(cachetest.New(t, (*testCaseInput.root), cache.New), nil)
	previous, complete := fresh.PreviousRender(t.Context(), (*testCaseInput.hr), nil, (*testCaseInput.input))
	assert.Equal(t, complete, persistent)
	assert.Equal(t, previous != nil, persistent)
	if persistent {
		assert.Diff(t, maps.Collect(previous), records)
	}
	equal := *testCaseInput.input
	equal.SkipKinds = slices.Clone(equal.SkipKinds)
	equalPrevious, equalComplete := fresh.PreviousRender(t.Context(), *testCaseInput.hr, nil, equal)
	assert.Equal(t, equalComplete, persistent)
	assert.Equal(t, equalPrevious != nil, persistent)
	if persistent {
		assert.Diff(t, maps.Collect(equalPrevious), records)
	}
	changed := equal
	changed.SkipKinds = []string{manifest.KindCustomResourceDefinition}
	_, changedComplete := fresh.PreviousRender(t.Context(), *testCaseInput.hr, nil, changed)
	assert.Equal(t, changedComplete, false)
	prepared, prepareErr := fresh.prepareTemplate(t.Context(), *testCaseInput.hr, nil, &changed)
	assert.NoError(t, prepareErr)
	assert.Equal(t, prepared.key, testCaseInput.frame.Key)
	observed := *testCaseInput.input
	calls := 0
	observed.Admit = func(admission RenderAdmission) (bool, error) {
		calls++
		assert.Equal(t, admission.Key, testCaseInput.frame.Key)
		assert.Equal(t, admission.Receipt != nil, true)
		wantDocuments := 0
		if persistent {
			wantDocuments = 1
		}
		assert.Equal(t, len(admission.Documents), wantDocuments)
		assert.Equal(t, admission.Accepted, persistent)
		return true, nil
	}
	_, _, admitErr := fresh.Template(t.Context(), *testCaseInput.hr, nil, observed)
	assert.NoError(t, admitErr)
	assert.Equal(t, calls, 1)

	t.Run("static output", func(t *testing.T) {
		t.Parallel()
		testTemplateAcceptedHistoryDurableStaticOutput(t, &testCaseInput, records)
	})
	t.Run("source metadata replacement", func(t *testing.T) {
		t.Parallel()
		testTemplateAcceptedHistoryDurableSourceMetadataReplacement(t, &testCaseInput, records)
	})

	t.Run("preparation", func(t *testing.T) {
		t.Parallel()
		testTemplateAcceptedHistoryDurablePreparation(t, &testCaseInput, records)
	})

	for _, tc := range []struct {
		name   string
		mutate func(*renderFrame)
	}{
		{"request key", func(h *renderFrame) { h.Key = "foreign" }},
		{"missing analysis", func(h *renderFrame) { h.Header.Analysis = nil }},
		{"malformed output", func(h *renderFrame) { h.Output = []byte("invalid output") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testTemplateAcceptedHistoryDurableName(t, &testCaseInput, &tc, records)
		})
	}
	t.Run("typed record key", func(t *testing.T) {
		t.Parallel()
		testTemplateAcceptedHistoryDurableTypedRecordKey(t, &testCaseInput, records)
	})
	t.Run("frozen preparation", func(t *testing.T) {
		t.Parallel()
		testTemplateAcceptedHistoryDurableFrozenPreparation(t, &testCaseInput, records)
	})

	t.Run("unaccepted preparation", func(t *testing.T) {
		t.Parallel()
		testTemplateAcceptedHistoryDurableUnacceptedPreparation(t, &testCaseInput, records)
	})

	t.Run("publication", func(t *testing.T) {
		t.Parallel()
		testTemplateAcceptedHistoryDurablePublication(t, &testCaseInput, records)
	})
	described, err := fresh.describeChart(
		t.Context(),
		(*testCaseInput.hr),
		testCaseInput.input.Sources.chartInput((*testCaseInput.hr)),
	)
	assert.NoError(t, err)
	assert.Equal(t, described.chart == nil, persistent)
	assert.Equal(t, described.analysis != nil && described.record != nil, true)
	for _, tc := range []struct {
		name   string
		mutate func(*RenderOptions)
	}{
		{"effective Kubernetes version", func(r *RenderOptions) { r.KubeVersion = "1.99.0" }},
		{"skip kinds", func(o *RenderOptions) { o.SkipKinds = []string{manifest.KindKustomization} }},
		{"source binding", func(o *RenderOptions) {
			changed := *o.Sources.LocalSourceArtifact((*testCaseInput.hr).ChartSource(), store.ArtifactContent)
			changed.URL = "different"
			sources := store.New()
			sources.SetArtifact((*testCaseInput.hr).ChartSource(), &changed)
			o.Sources = NewSources(sources, nil)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testTemplateAcceptedHistoryDurableName2(t, &testCaseInput, records, &tc)
		})
	}
	foreign := (*testCaseInput.hr).Clone()
	foreign.Namespace = "foreign"
	{
		_, previousRenderComplete9 := fresh.PreviousRender(
			t.Context(),
			foreign,
			nil,
			(*testCaseInput.input),
		)
		assert.FatalIf(t, previousRenderComplete9, "%s", "foreign effective owner borrowed history")
	}
	missing := (*testCaseInput.input)
	missing.Sources = NewSources(store.New(), nil)
	{
		_, previousRenderComplete10 := fresh.PreviousRender(
			t.Context(),
			(*testCaseInput.hr),
			nil,
			missing,
		)
		assert.FatalIf(t, previousRenderComplete10, "%s", "unmaterialized artifact supplied history")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	{
		err := (*testCaseInput.client).cache.RecordRender(
			canceled,
			cache.RenderAcceptance{
				Owner:   (*testCaseInput.hr).Named(),
				Receipt: (*testCaseInput.receipt),
				Sources: []manifest.SourceEvidence{},
				Records: emptyRenderInventory,
			},
		)
		assert.FatalIf(t, !errors.Is(
			err,
			context.Canceled,
		), "canceled acceptance: %v", err)
	}
	previous, complete = fresh.PreviousRender(t.Context(), (*testCaseInput.hr), nil, (*testCaseInput.input))
	assert.Equal(t, complete, persistent)
	if previous != nil {
		for id := range previous {
			assert.Equal(t, id, child)
		}
	}
	assert.NoError(
		t, (*testCaseInput.client).cache.RecordRender(
			t.Context(),
			cache.RenderAcceptance{
				Owner:   (*testCaseInput.hr).Named(),
				Receipt: (*testCaseInput.receipt),
				Sources: []manifest.SourceEvidence{},
				Records: emptyRenderInventory,
			},
		),
	)
	previous, complete = fresh.PreviousRender(t.Context(), (*testCaseInput.hr), nil, (*testCaseInput.input))
	assert.Equal(t, complete, persistent)
	assert.Equal(t, previous != nil, persistent)
	if previous != nil {
		for range previous {
			t.Fatal("empty acceptance retained previous records")
		}
	}
}

func testTemplateAcceptedHistoryDurableStaticOutput(
	t *testing.T,
	testCaseInput **testTemplateAcceptedHistoryDurableInputs,
	records map[manifest.NamedResource]manifest.DiscoveryRecord,
) {
	t.Helper()

	publisher := NewClient(cachetest.New(t, t.TempDir(), cache.New), nil)
	assert.NoError(
		t,
		publisher.cache.RecordRender(
			t.Context(),
			cache.RenderAcceptance{
				Owner:   (*(*testCaseInput).hr).Named(),
				Receipt: (*(*testCaseInput).receipt),
				Records: maps.All(records),
			},
		),
	)
	previousRenderPrevious, previousRenderErr := publisher.PreviousRender(
		t.Context(),
		(*(*testCaseInput).hr),
		nil,
		(*(*testCaseInput).input),
	)
	assert.Equal(t, previousRenderPrevious == nil, true)
	assert.Equal(t, previousRenderErr, false)
}

func testTemplateAcceptedHistoryDurableSourceMetadataReplacement(
	t *testing.T,
	testCaseInput **testTemplateAcceptedHistoryDurableInputs,
	records map[manifest.NamedResource]manifest.DiscoveryRecord,
) {
	t.Helper()
	persistent := cache.RenderPersistenceDisabledReason() == ""

	directory := t.TempDir()
	source := manifest.SourceIdentity{Root: "/history-input"}
	for _, selected := range []string{"apps/red", "apps/blue", ""} {
		sources := []manifest.SourceEvidence{}
		if selected != "" {
			sources = append(sources, manifest.SourceEvidence{Source: source, Path: selected, Subtree: true})
		}
		publisher := NewClient(cachetest.New(t, directory, cache.New), nil)
		assert.NoError(
			t,
			publisher.cache.RecordRender(
				t.Context(),
				cache.RenderAcceptance{
					Owner:   (*(*testCaseInput).hr).Named(),
					Receipt: (*(*testCaseInput).receipt),
					Records: maps.All(records),
					Sources: sources,
				},
			),
		)
		assert.NoError(t, publisher.cache.Close())
		reopened := NewClient(cachetest.New(t, directory, cache.New), nil)
		for _, candidate := range []string{"apps/red", "apps/blue"} {
			owners, producersForPathsErr := reopened.cache.ProducersForPaths(
				t.Context(),
				[]manifest.SourceEvidence{{Source: source, Path: candidate + "/cm.yaml"}},
			)
			assert.NoError(t, producersForPathsErr)
			want := map[manifest.NamedResource][]manifest.SourceEvidence{}
			if !persistent {
				want = nil
			}
			if persistent && candidate == selected {
				want[(*(*testCaseInput).hr).Named()] = []manifest.SourceEvidence{
					{Source: source, Path: candidate + "/cm.yaml"},
				}
			}
			assert.Diff(t, owners, want)
		}
		assert.NoError(t, reopened.cache.Close())
	}
}

func testTemplateAcceptedHistoryDurablePreparation(
	t *testing.T,
	testCaseInput **testTemplateAcceptedHistoryDurableInputs,
	records map[manifest.NamedResource]manifest.DiscoveryRecord,
) {
	t.Helper()
	persistent := cache.RenderPersistenceDisabledReason() == ""

	artifact := *(*testCaseInput).input.Sources.LocalSourceArtifact((*(*testCaseInput).hr).ChartSource(), store.ArtifactContent)
	counted := &historyCountingFS{FS: artifact.FS}
	artifact.FS = counted
	objects := store.New()
	objects.SetArtifact((*(*testCaseInput).hr).ChartSource(), &artifact)
	sources := &historyCountingSources{sourceReader: objects}
	observed := (*(*testCaseInput).input)
	observed.Sources, observed.Admit = NewSources(sources, nil), nil
	directory := t.TempDir()
	publisher := NewClient(cachetest.New(t, directory, cache.New), nil)
	_, pending, templateErr := publisher.Template(t.Context(), (*(*testCaseInput).hr), nil, observed)
	assert.NoError(t, templateErr)
	assert.NoError(
		t,
		publisher.cache.RecordRender(
			t.Context(),
			cache.RenderAcceptance{
				Owner:   (*(*testCaseInput).hr).Named(),
				Receipt: pending,
				Sources: []manifest.SourceEvidence{},
				Records: maps.All(records),
			},
		),
	)
	reader := NewClient(cachetest.New(t, directory, cache.New), nil)
	sources.calls.Store(0)
	counted.opens.Store(0)
	previousRenderPrevious2, previousRenderErr := reader.PreviousRender(
		t.Context(),
		(*(*testCaseInput).hr),
		nil,
		observed,
	)
	assert.Equal(t, previousRenderErr, persistent)
	assert.Equal(t, previousRenderPrevious2 != nil, persistent)
	if persistent {
		assert.Diff(t, maps.Collect(previousRenderPrevious2), records)
		assert.FatalIf(
			t,
			sources.calls.Load() == 0 || counted.opens.Load() == 0,
			"%s",
			"enabled history did not prepare chart",
		)
	} else {
		assert.Equal(t, sources.calls.Load(), 0)
		assert.Equal(t, counted.opens.Load(), int64(0))
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	sources.calls.Store(0)
	counted.opens.Store(0)
	{
		previousRenderErr, complete := reader.PreviousRender(
			canceled,
			(*(*testCaseInput).hr),
			nil,
			observed,
		)
		assert.FatalIf(t, previousRenderErr != nil ||
			complete, "%s", "canceled enabled renderer supplied history")
	}
	assert.Equal(t, sources.calls.Load(), 0)
	assert.Equal(t, counted.opens.Load(), 0)
	{
		previousRenderErr, complete := reader.PreviousRender(
			t.Context(),
			nil,
			nil,
			observed,
		)
		assert.FatalIf(t, previousRenderErr != nil ||
			complete, "%s", "nil HelmRelease supplied history")
	}
}

func testTemplateAcceptedHistoryDurableName(
	t *testing.T,
	testCaseInput **testTemplateAcceptedHistoryDurableInputs,
	tc *struct {
		name   string
		mutate func(*renderFrame)
	},
	records map[manifest.NamedResource]manifest.DiscoveryRecord,
) {
	t.Helper()

	isolated := NewClient(cachetest.New(t, t.TempDir(), cache.New), nil)
	invalid := *(*testCaseInput).frame
	invalid.Stored = nil
	tc.mutate(&invalid)
	invalidFrame, frameErr := invalid.Encode(frameDomain, invalid.Header)
	assert.NoError(t, frameErr)
	accepted, frameErr := invalidFrame.PreparePublication(t.Context(), cache.FramePublicationInput{
		Owner:    (*(*testCaseInput).hr).Named(),
		Content:  (*testCaseInput).frame.Header.content,
		Records:  maps.All(records),
		Complete: true,
	})
	assert.NoError(t, frameErr)
	_, _, _, frameErr = isolated.cache.Blob(
		t.Context(),
		(*(*testCaseInput).key),
		&cache.Policy{MaxAge: 0},
		func(_ context.Context, w cache.ProducerInput) (cache.ProducerResult, error) {
			_, copyErr := accepted.WriteTo(w)
			return cache.ProducerResult{}, copyErr
		},
	)
	assert.NoError(t, frameErr)

	prepared, frameErr := isolated.prepareTemplate(
		t.Context(),
		(*(*testCaseInput).hr),
		nil,
		(*testCaseInput).input,
	)
	assert.NoError(t, frameErr)
	defer func() {
		{
			problem := recover()
			assert.ErrorIf(
				t,
				problem != nil,
				"invalid raw metadata panicked instead of missing: %v",
				problem,
			)
		}
	}()
	found, _, frameErr := prepared.lookupRender(t.Context(), false)
	assert.NoError(t, frameErr)

	assert.FatalIf(t, found != nil, "%s", "invalid raw request metadata reused cached output")

	{
		_, previousRenderComplete := isolated.PreviousRender(
			t.Context(),
			(*(*testCaseInput).hr),
			nil,
			(*(*testCaseInput).input),
		)
		assert.FatalIf(t, previousRenderComplete, "%s", "invalid raw request metadata supplied history")
	}
	var work manifest.WorkRecorder
	release := *(*testCaseInput).hr
	work.Init(&manifest.WorkKey{Owner: release.Named()}, manifest.WorkScope{})
	input := *(*testCaseInput).input
	input.Admit, input.Work = nil, work.Scope().RenderWork()
	_, receipt, err := isolated.Template(t.Context(), release, nil, input)
	assert.NoError(t, err)
	assert.Equal(t, receipt != nil, true)
	assert.Equal(t, input.Work.Engine(manifest.WorkHelm, prepared.key).Counts.Attempts, uint64(1))
}

func testTemplateAcceptedHistoryDurableTypedRecordKey(
	t *testing.T,
	testCaseInput **testTemplateAcceptedHistoryDurableInputs,
	records map[manifest.NamedResource]manifest.DiscoveryRecord,
) {
	t.Helper()
	persistent := cache.RenderPersistenceDisabledReason() == ""

	isolated := NewClient(cachetest.New(t, t.TempDir(), cache.New), nil)
	assert.NoError(
		t,
		isolated.cache.RecordRender(
			t.Context(),
			cache.RenderAcceptance{
				Owner:   (*(*testCaseInput).hr).Named(),
				Receipt: (*(*testCaseInput).receipt),
				Sources: []manifest.SourceEvidence{},
				Records: maps.All(records),
			},
		),
	)
	prepared, prepareTemplateErr := isolated.prepareTemplate(
		t.Context(),
		(*(*testCaseInput).hr),
		nil,
		(*testCaseInput).input,
	)
	assert.NoError(t, prepareTemplateErr)
	remembered, _, prepareTemplateErr := prepared.lookupRender(t.Context(), false)
	assert.NoError(t, prepareTemplateErr)

	assert.Equal(t, remembered != nil, persistent)

	prepared.loaded.record = remembered
	reader, _, _, prepareTemplateErr := isolated.cache.Blob(
		t.Context(),
		(*(*testCaseInput).key),
		&cache.Policy{MaxAge: cache.Forever},
		nil,
	)
	var data []byte
	if persistent {
		assert.NoError(t, prepareTemplateErr)
		data, prepareTemplateErr = fs.ReadFile(reader, "content")
		assert.NoError(t, prepareTemplateErr)
	} else {
		assert.Equal(t, errors.Is(prepareTemplateErr, errdef.ErrNotFound), true)
		assert.Equal(t, reader == nil, true)
	}
	foreign := (*(*testCaseInput).key)
	foreign.Content = "foreign"
	reader, _, _, prepareTemplateErr = isolated.cache.Blob(
		t.Context(),
		foreign,
		&cache.Policy{MaxAge: 0},
		func(_ context.Context, w cache.ProducerInput) (cache.ProducerResult, error) {
			_, writeErr := w.Write(data)
			return cache.ProducerResult{}, writeErr
		},
	)
	assert.NoError(t, prepareTemplateErr)
	if persistent {
		assert.Equal(t, cache.AcquisitionIdentity(reader), remembered.identity)
	} else {
		assert.Equal(t, cache.AcquisitionIdentity(reader), "")
	}

	prepared.key, prepared.binding.Key = "foreign", "foreign"
	found, _, prepareTemplateErr := prepared.lookupRender(t.Context(), false)
	assert.NoError(t, prepareTemplateErr)

	assert.FatalIf(
		t,
		found != nil,
		"%s",
		"same acquisition identity lent a typed record to a foreign request key",
	)
}

func testTemplateAcceptedHistoryDurableFrozenPreparation(
	t *testing.T,
	testCaseInput **testTemplateAcceptedHistoryDurableInputs,
	records map[manifest.NamedResource]manifest.DiscoveryRecord,
) {
	t.Helper()
	persistent := cache.RenderPersistenceDisabledReason() == ""

	renderer := NewClient(cachetest.New(t, t.TempDir(), cache.New), nil)
	current := (*(*testCaseInput).hr).Clone()
	current.CommonMetadata = &helmv2.CommonMetadata{Annotations: map[string]string{"policy": "before"}}
	current.DependsOn = []helmv2.DependencyReference{{Name: "before"}}
	current.ValuesFrom = []helmv2.ValuesReference{{Kind: manifest.KindConfigMap, Name: "before"}}
	current.HealthCheckExprs = []fluxpatch.CustomHealthCheck{
		{APIVersion: corev1.SchemeGroupVersion.String(), Kind: "Pod", Current: "true"},
	}
	before := current.Clone()
	options := RenderOptions{Sources: (*testCaseInput).input.Sources, SkipKinds: []string{"Skipped"}}
	_, pending, renderMapsErr := testutil.RenderMaps(renderer.Template(t.Context(), current, nil, options))
	assert.NoError(t, renderMapsErr)
	current.CommonMetadata.Annotations["policy"], options.SkipKinds[0] = "after", "Different"
	current.DependsOn[0].Name, current.ValuesFrom[0].Name, current.HealthCheckExprs[0].Current = "after", "after", "false"
	assert.NoError(
		t,
		renderer.cache.RecordRender(
			t.Context(),
			cache.RenderAcceptance{
				Owner:   (*(*testCaseInput).hr).Named(),
				Receipt: pending,
				Sources: []manifest.SourceEvidence{},
				Records: maps.All(records),
			},
		),
	)
	expected := RenderOptions{Sources: (*testCaseInput).input.Sources, SkipKinds: []string{"Skipped"}}
	{
		_, previousRenderComplete2 := renderer.PreviousRender(
			t.Context(),
			before,
			nil,
			expected,
		)
		assert.Equal(t, previousRenderComplete2, persistent)
	}
	{
		_, previousRenderComplete3 := renderer.PreviousRender(
			t.Context(),
			current,
			nil,
			expected,
		)
		assert.FatalIf(t, previousRenderComplete3, "%s", "mutated declaration borrowed the prepared receipt")
	}
	{
		_, previousRenderComplete4 := renderer.PreviousRender(
			t.Context(),
			before,
			nil,
			options,
		)
		assert.FatalIf(t, previousRenderComplete4, "%s", "mutated policy borrowed the prepared receipt")
	}
}

func testTemplateAcceptedHistoryDurableUnacceptedPreparation(
	t *testing.T,
	testCaseInput **testTemplateAcceptedHistoryDurableInputs,
	records map[manifest.NamedResource]manifest.DiscoveryRecord,
) {
	t.Helper()
	persistent := cache.RenderPersistenceDisabledReason() == ""

	renderer := NewClient(cachetest.New(t, t.TempDir(), cache.New), nil)
	original := RenderOptions{Sources: (*testCaseInput).input.Sources}
	_, first, renderMapsErr2 := testutil.RenderMaps(
		renderer.Template(t.Context(), (*(*testCaseInput).hr), nil, original),
	)
	assert.NoError(t, renderMapsErr2)
	assert.NoError(
		t,
		renderer.cache.RecordRender(
			t.Context(),
			cache.RenderAcceptance{
				Owner:   (*(*testCaseInput).hr).Named(),
				Receipt: first,
				Sources: []manifest.SourceEvidence{},
				Records: maps.All(records),
			},
		),
	)
	changed := original
	changed.SkipKinds = []string{manifest.KindKustomization}
	_, pending, renderMapsErr2 := testutil.RenderMaps(
		renderer.Template(t.Context(), (*(*testCaseInput).hr), nil, changed),
	)
	assert.NoError(t, renderMapsErr2)

	assert.FatalIf(t, pending == nil, "%s", "raw successor supplied no receipt")

	{
		_, previousRenderComplete5 := renderer.PreviousRender(
			t.Context(),
			(*(*testCaseInput).hr),
			nil,
			original,
		)
		assert.Equal(t, previousRenderComplete5, persistent)
	}
	{
		_, previousRenderComplete6 := renderer.PreviousRender(
			t.Context(),
			(*(*testCaseInput).hr),
			nil,
			changed,
		)
		assert.ErrorIf(t, previousRenderComplete6, "%s", "unaccepted preparation became durable history authority")
	}
}

func testTemplateAcceptedHistoryDurableName2(
	t *testing.T,
	testCaseInput **testTemplateAcceptedHistoryDurableInputs,
	records map[manifest.NamedResource]manifest.DiscoveryRecord,
	tc *struct {
		name   string
		mutate func(*RenderOptions)
	},
) {
	t.Helper()

	isolated := NewClient(cachetest.New(t, t.TempDir(), cache.New), nil)
	assert.NoError(
		t,
		isolated.cache.RecordRender(
			t.Context(),
			cache.RenderAcceptance{
				Owner:   (*(*testCaseInput).hr).Named(),
				Receipt: (*(*testCaseInput).receipt),
				Sources: []manifest.SourceEvidence{},
				Records: maps.All(records),
			},
		),
	)
	changed := (*(*testCaseInput).input)
	tc.mutate(&changed)
	{
		_, previousRenderComplete8 := isolated.PreviousRender(
			t.Context(),
			(*(*testCaseInput).hr),
			nil,
			changed,
		)
		assert.FatalIf(t, previousRenderComplete8, "%s", "incompatible emission policy borrowed history")
	}
	changed.Admit = nil
	out, _, err := testutil.RenderMaps(isolated.Template(t.Context(), (*(*testCaseInput).hr), nil, changed))
	assert.NoError(t, err)
	assert.Diff(t, out, (*(*testCaseInput).raw))
}
