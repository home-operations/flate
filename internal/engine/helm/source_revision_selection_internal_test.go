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

func TestSources_SelectedRevision(t *testing.T) {
	t.Parallel()
	const digest = "sha256:ff3d3e14728f75476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8"
	for _, tc := range []struct {
		kind, initial, next, later string
		tracked                    bool
	}{
		{manifest.KindOCIRepository, "6.15.0@" + digest, "6.16.0", "6.17.0", true},
		{manifest.KindHelmChart, "6.15.0@" + digest, "6.16.0", "6.17.0", false},
		{manifest.KindExternalArtifact, "plain", "6.15.0@" + digest, "plain", true},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			t.Parallel()
			st, hr, dir := ociRenderFixture(t)
			hr = hr.Clone()
			hr.ChartRef.Kind = tc.kind
			if tc.kind == manifest.KindExternalArtifact {
				hr.Chart.Source.Kind = tc.kind
			}
			owner := cachetest.New(t, "", cache.New)
			client := NewClient(owner, nil)
			input := acquireChartFS(t, owner, chartFixtureFS(hr, os.DirFS(dir)))
			artifact := &store.SourceArtifact{
				Kind:     hr.ChartSource().Kind,
				FS:       input,
				Key:      "chart",
				Content:  cache.AcquisitionIdentity(input),
				Digest:   digest,
				Revision: tc.initial,
			}
			st.SetArtifact(hr.ChartSource(), artifact)
			var reads store.ReadSet
			reads.Init(st, hr.Named(), nil)
			defer reads.Close()
			_, _, err := testutil.RenderMaps(
				client.Template(t.Context(), hr, nil, RenderOptions{Sources: NewSources(&reads, nil)}),
			)
			assert.NoError(t, err)
			next := *artifact
			next.Revision = tc.next
			next.Metadata = map[string]string{"org.opencontainers.image.revision": "next"}
			st.SetArtifact(hr.ChartSource(), &next)
			assert.Equal(t, reads.Valid(), !tc.tracked)
			var fresh store.ReadSet
			fresh.Init(st, hr.Named(), nil)
			defer fresh.Close()
			loaded, err := client.describeChart(t.Context(), hr, NewSources(&fresh, nil).chartInput(hr))
			assert.NoError(t, err)
			assert.Equal(t, loaded.artifact.Revision, next.Revision)
			later := next
			later.Revision = tc.later
			st.SetArtifact(hr.ChartSource(), &later)
			assert.Equal(t, fresh.Valid(), !tc.tracked)
		})
	}
}
