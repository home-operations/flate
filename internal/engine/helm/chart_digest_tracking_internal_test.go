package helm

import (
	"os"
	"testing"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/pkg/manifest"
)

type chartRevisionStep struct {
	revision, version string
	disable           bool
}

func TestTemplateCache_ChartDigestTrackingOptions(t *testing.T) {
	t.Parallel()
	const revision = "6.15.0@sha256:ff3d3e14728f75476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8"
	const trackedVersion = "6.15.0+ff3d3e14728f"
	for _, tc := range []struct {
		kind  string
		steps []chartRevisionStep
	}{
		{manifest.KindOCIRepository, []chartRevisionStep{
			{revision, trackedVersion, false},
			{revision, "6.15.0", true},
			{revision, trackedVersion, false},
			{revision, "6.15.0", true},
			{revision, trackedVersion, false},
		}},
		{manifest.KindExternalArtifact, []chartRevisionStep{
			{"plain", "6.15.0", false},
			{revision, trackedVersion, false},
			{revision, "6.15.0", true},
			{revision, trackedVersion, false},
			{"plain", "6.15.0", false},
		}},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			t.Parallel()
			testChartRevisionSteps(t, tc.kind, tc.steps)
		})
	}
}

func testChartRevisionSteps(t *testing.T, kind string, steps []chartRevisionStep) {
	t.Helper()
	st, hr, dir := ociRenderFixture(t)
	hr = hr.Clone()
	hr.ChartRef.Kind, hr.Chart.Source.Kind = kind, kind
	root := t.TempDir()
	owner := cachetest.New(t, root, cache.New)
	input := acquireChartFS(t, owner, chartFixtureFS(hr, os.DirFS(dir)))
	client := NewClient(owner, nil)
	var preparation Preparation
	options := RenderOptions{Sources: NewSources(st, nil), Preparation: &preparation}
	for _, step := range steps {
		st.SetArtifact(hr.ChartSource(), &store.SourceArtifact{
			Kind: kind, FS: input, Content: cache.AcquisitionIdentity(input), Revision: step.revision,
		})
		options.DisableChartDigestTracking = step.disable
		out, receipt, err := testutil.RenderMaps(client.Template(t.Context(), hr, nil, options))
		assert.NoError(t, err)
		assert.FatalIf(t, !hasRenderField(out, "version", step.version),
			"revision=%q disable=%t: want version %q, got %v", step.revision, step.disable, step.version, out)
		assert.FatalIf(t, receipt == nil, "revision %q supplied no receipt", step.revision)

		fresh := NewClient(cachetest.New(t, "", cache.New), nil)
		freshOptions := options
		freshOptions.Preparation = nil
		freshOut, _, err := testutil.RenderMaps(fresh.Template(t.Context(), hr, nil, freshOptions))
		assert.NoError(t, err)
		assert.Diff(t, out, freshOut)

		assert.NoError(t, owner.RecordRender(t.Context(), cache.RenderAcceptance{
			Owner: hr.Named(), Receipt: receipt, Records: emptyRenderInventory, Sources: []manifest.SourceEvidence{},
		}))
		restored := NewClient(cachetest.New(t, root, cache.New), nil)
		var previous RenderAdmission
		freshOptions.Previous = &previous
		_, complete := restored.PreviousRender(t.Context(), hr, nil, freshOptions)
		assert.Equal(t, complete, owner.CanPersistRenders())
		if complete {
			restoredOut, _, err := testutil.RenderMaps(previous.Documents, previous.Receipt, nil)
			assert.NoError(t, err)
			assert.Diff(t, restoredOut, out)
		}
	}
}
