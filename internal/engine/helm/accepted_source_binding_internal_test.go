package helm

import (
	"bytes"
	"context"
	"testing"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestPreviousRender_SourceBinding(t *testing.T) {
	t.Parallel()
	t.Logf("render persistence reason=%q backing=disk", cache.RenderPersistenceDisabledReason())
	persistent := cache.RenderPersistenceDisabledReason() == ""
	root := t.TempDir()
	testutil.WriteFile(t, root, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteManifests(t, root, "mychart/templates/cm.yaml", manifesttest.ConfigMap("", "original", nil))
	hr := newHR()
	input := RenderOptions{Sources: localChartResolver(t, "chart-repo", "flux-system", root)}
	for _, tc := range []struct {
		name   string
		mutate func(*manifest.HelmRelease, *store.SourceArtifact)
	}{
		{"source name", func(h *manifest.HelmRelease, _ *store.SourceArtifact) { h.Chart.Source.Name = "foreign" }},
		{"source namespace", func(h *manifest.HelmRelease, _ *store.SourceArtifact) { h.Chart.Source.Namespace = "foreign" }},
		{"source group", func(h *manifest.HelmRelease, _ *store.SourceArtifact) { h.Chart.Source.Group = "foreign" }},
		{"source kind", func(h *manifest.HelmRelease, _ *store.SourceArtifact) { h.Chart.Source.Kind = manifest.KindBucket }},
		{"artifact kind", func(_ *manifest.HelmRelease, a *store.SourceArtifact) { a.Kind = "foreign" }},
		{"url", func(_ *manifest.HelmRelease, a *store.SourceArtifact) { a.URL = "foreign" }},
		{"path", func(_ *manifest.HelmRelease, a *store.SourceArtifact) { a.LocalPath = "foreign" }},
		{"origin", func(_ *manifest.HelmRelease, a *store.SourceArtifact) { a.LocalRoot = "foreign" }},
		{"key", func(_ *manifest.HelmRelease, a *store.SourceArtifact) { a.Key = "foreign" }},
		{"revision", func(_ *manifest.HelmRelease, a *store.SourceArtifact) { a.Revision = "foreign" }},
		{"digest", func(_ *manifest.HelmRelease, a *store.SourceArtifact) { a.Digest = "foreign" }},
		{"alias", func(_ *manifest.HelmRelease, a *store.SourceArtifact) {
			a.Provider = store.ProviderAlias
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			renderer := NewClient(cachetest.New(t, t.TempDir(), cache.New), nil)
			_, receipt, err := testutil.RenderMaps(renderer.Template(t.Context(), hr, nil, input))
			assert.NoError(t, err)
			assert.NoError(
				t,
				renderer.cache.RecordRender(
					t.Context(),
					cache.RenderAcceptance{
						Owner:   hr.Named(),
						Receipt: receipt,
						Sources: []manifest.SourceEvidence{},
						Records: emptyRenderInventory,
					},
				),
			)
			{
				var work manifest.WorkRecorder
				work.Init(&manifest.WorkKey{Owner: hr.Named()}, manifest.WorkScope{})
				observed := input
				observed.Work = work.Scope().RenderWork()
				_, complete := renderer.PreviousRender(t.Context(), hr, nil, observed)
				assert.Equal(t, complete, persistent)
				var lookup manifest.WorkCounts
				for _, row := range work.Scope().Snapshot(0) {
					if row.Key.Phase == manifest.WorkCache {
						lookup.Add(&row.Counts)
					}
				}
				wantLookup := manifest.WorkCounts{}
				if persistent {
					wantLookup = manifest.WorkCounts{Attempts: 2, Completed: 2, CacheService: 1}
				}
				assert.Equal(t, lookup, wantLookup)
			}
			changed := hr.Clone()
			source := *input.Sources.LocalSourceArtifact(hr.ChartSource(), store.ArtifactContent)
			tc.mutate(changed, &source)
			objects := store.New()
			objects.SetArtifact(changed.ChartSource(), &source)
			current := input
			current.Sources = NewSources(objects, nil)
			prepared, err := renderer.prepareTemplate(t.Context(), changed, nil, &current)
			assert.NoError(t, err)
			frame := receipt.Value().(renderFrame)
			binding := frame.Inputs
			binding.Policy = prepared.binding.Policy
			header := frame.Header
			frame.Key = prepared.key
			frame.Stored = nil
			frame.Rebind(binding.Fingerprint())
			header.Analysis = (&chartDescription{chart: frame.Header.chart, analysis: frame.Header.Analysis}).analyze()
			stored, err := frame.Encode(frameDomain, header)
			assert.NoError(t, err)
			accepted, err := stored.PreparePublication(t.Context(), cache.FramePublicationInput{
				Owner: changed.Named(), Content: prepared.content, Records: emptyRenderInventory, Complete: true,
			})
			assert.NoError(t, err)
			_, _, _, err = renderer.cache.Blob(
				t.Context(),
				cache.BlobKey{Content: prepared.key, Render: cache.RenderAccepted},
				&cache.Policy{MaxAge: 0},
				func(_ context.Context, w cache.ProducerInput) (cache.ProducerResult, error) {
					_, copyErr := accepted.WriteTo(w)
					return cache.ProducerResult{}, copyErr
				},
			)
			assert.NoError(t, err)

			{
				_, complete := renderer.PreviousRender(t.Context(), changed, nil, current)
				assert.FatalIf(t, complete, "%s", "foreign source coordinate borrowed history")
			}
		})
	}
	for _, field := range []string{"revision", "url"} {
		t.Run("reuse_"+field, func(t *testing.T) {
			t.Parallel()
			testPreviousRenderSourceBindingReuse(t, hr, &input, field)
		})
	}
}

func testPreviousRenderSourceBindingReuse(t *testing.T, hr *manifest.HelmRelease, input *RenderOptions, field string) {
	t.Helper()
	persistent := cache.RenderPersistenceDisabledReason() == ""
	for _, lifetime := range []string{"retained", "transferred"} {
		t.Run(lifetime, func(t *testing.T) {
			t.Parallel()
			renderer := NewClient(cachetest.New(t, t.TempDir(), cache.New), nil)
			var preparation, successor Preparation
			t.Cleanup(func() { preparation = Preparation{} })
			t.Cleanup(func() { successor = Preparation{} })
			var work manifest.WorkRecorder
			work.Init(&manifest.WorkKey{Owner: hr.Named()}, manifest.WorkScope{})
			source := *input.Sources.LocalSourceArtifact(hr.ChartSource(), store.ArtifactContent)
			source.Content, source.Revision = "equal-chart-content", "before"
			objects := store.New()
			objects.SetArtifact(hr.ChartSource(), &source)
			current := RenderOptions{
				Sources: NewSources(objects, nil), Preparation: &preparation, Work: work.Scope().RenderWork(),
			}
			docs, receipt, err := renderer.Template(t.Context(), hr, nil, current)
			assert.NoError(t, err)
			output, err := manifest.EncodeRender(docs)
			assert.NoError(t, err)
			prior := receipt.Value().(renderFrame)
			priorOutput := bytes.Clone(prior.Output)
			binding, key := preparation.binding, preparation.key
			assert.NoError(t, renderer.cache.RecordRender(t.Context(), cache.RenderAcceptance{
				Owner:   hr.Named(),
				Receipt: receipt,
				Sources: []manifest.SourceEvidence{},
				Records: emptyRenderInventory,
			}))
			history, complete := renderer.PreviousRender(t.Context(), hr, nil, current)
			assert.Equal(t, complete, persistent)
			assert.Equal(t, history == nil, !persistent)
			if lifetime == "transferred" {
				assert.Equal(t, preparation.Matches(renderer, hr, &current), true)
				successor, preparation = preparation, Preparation{}
				assert.Equal(t, preparation.complete || preparation.source != nil, false)
				current.Preparation = &successor
			}
			replacement := source
			if field == "revision" {
				replacement.Revision = "after"
			} else {
				replacement.URL = "https://example.test/current-chart"
			}
			objects.SetArtifact(hr.ChartSource(), &replacement)
			_, complete = renderer.PreviousRender(t.Context(), hr, nil, current)
			assert.Equal(t, complete, false)
			changed, rebound, err := renderer.Template(t.Context(), hr, nil, current)
			assert.NoError(t, err)
			encoded, err := manifest.EncodeRender(changed)
			assert.NoError(t, err)
			assert.Equal(t, bytes.Equal(encoded, output), true)
			frame := rebound.Value().(renderFrame)
			assert.Equal(t, bytes.Equal(frame.Output, priorOutput), true)
			assert.Equal(t, frame.Inputs.Artifact.Revision, replacement.Revision)
			assert.Equal(t, frame.Inputs.Artifact.URL, replacement.URL)
			assert.Equal(t, current.Preparation.key, key)
			assert.Equal(t, current.Preparation.source, &replacement)
			assert.NoError(t, renderer.cache.RecordRender(t.Context(), cache.RenderAcceptance{
				Owner:   hr.Named(),
				Receipt: rebound,
				Sources: []manifest.SourceEvidence{},
				Records: emptyRenderInventory,
			}))
			history, complete = renderer.PreviousRender(t.Context(), hr, nil, current)
			assert.Equal(t, complete, persistent)
			assert.Equal(t, history == nil, !persistent)
			unchanged := receipt.Value().(renderFrame)
			assert.Equal(t, unchanged.Inputs.Equal(&binding, equalTemplatePolicy), true)
			assert.Equal(t, bytes.Equal(unchanged.Output, priorOutput), true)
			assert.Equal(t, source.Revision, "before")
			assert.Equal(t, source.URL, binding.Artifact.URL)
			var engine manifest.WorkCounts
			rows := work.Scope().Snapshot(0)
			for i := range rows {
				row := &rows[i]
				if row.Key.Phase == manifest.WorkHelm {
					engine.Add(&row.Counts)
				}
			}
			assert.Equal(t, engine, manifest.WorkCounts{Attempts: 1, Completed: 1})
		})
	}
}
