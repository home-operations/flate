package helm

import (
	"testing"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestTemplate_CurrentRenderAdmission(t *testing.T) {
	t.Parallel()
	root := testutil.WriteTree(t, map[string]string{
		"mychart/Chart.yaml": manifesttest.ChartMetadata("mychart", "0.1.0"),
		"mychart/templates/cm.yaml": manifesttest.YAML(
			manifesttest.ConfigMap("", "demo", map[string]string{"value": "{{ .Values.value }}"}),
		),
	})
	input := RenderOptions{Sources: localChartResolver(t, "chart-repo", "flux-system", root)}
	for _, tc := range []struct {
		name, value, revision string
		warm, reusable        bool
	}{
		{name: "cold", value: "first"},
		{name: "pending replay", value: "first", warm: true, reusable: true},
		{name: "source refresh", value: "first", revision: "refreshed", warm: true, reusable: true},
		{name: "supplied values", value: "changed", warm: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := NewClient(cachetest.New(t, t.TempDir(), cache.New), nil)
			hr := newHR()
			var initial *manifest.RenderReceipt
			if tc.warm {
				_, receipt, err := client.Template(t.Context(), hr, map[string]any{"value": "first"}, input)
				assert.NoError(t, err)
				initial = receipt
			}
			current := input
			artifact := *input.Sources.LocalSourceArtifact(hr.ChartSource(), store.ArtifactContent)
			artifact.Revision = tc.revision
			sources := store.New()
			sources.SetArtifact(hr.ChartSource(), &artifact)
			current.Sources = NewSources(sources, nil)
			var observed RenderAdmission
			calls := 0
			current.Admit = func(admission RenderAdmission) (bool, error) {
				calls++
				observed = admission
				return tc.reusable, nil
			}
			values := map[string]any{"value": tc.value}
			_, receipt, err := client.Template(t.Context(), hr, values, current)
			assert.NoError(t, err)
			assert.Equal(t, calls, 1)
			assert.Equal(t, observed.Key != "", true)
			assert.Equal(t, observed.Receipt != nil, tc.reusable)
			assert.Equal(t, observed.Accepted, false)
			assert.Equal(t, observed.Documents == nil, true)
			if !tc.reusable {
				assert.Equal(t, receipt != nil, true)
				return
			}
			frame := observed.Receipt.Value().(renderFrame)
			assert.Equal(t, frame.Lookup != "", client.cache.CanPersistRenders())
			accepted := false
			if frame.Stored != nil {
				_, accepted = frame.Stored.History(hr.Named(), frame.Header.content)
			}
			assert.Equal(t, accepted, false)
			prepared, err := client.prepareTemplate(t.Context(), hr, values, &current)
			assert.NoError(t, err)
			assert.Equal(t, frame.Inputs.Equal(&prepared.binding, equalTemplatePolicy), true)
			assert.Equal(t, observed.Receipt.Equal(initial), tc.revision == "")
		})
	}
}
