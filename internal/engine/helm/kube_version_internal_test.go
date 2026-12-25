package helm

import (
	"testing"

	chartcommon "helm.sh/helm/v4/pkg/chart/common"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

func TestTemplate_KubeVersion(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteFile(
		t,
		dir,
		"mychart/templates/cm.yaml",
		manifesttest.YAML(
			manifesttest.ConfigMap(
				"",
				"capabilities",
				map[string]string{"version": "{{ .Capabilities.KubeVersion.Version }}"},
			),
		),
	)
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)

	for _, tc := range []struct {
		name, version, want string
		fail                bool
	}{
		{name: "default", want: chartcommon.DefaultCapabilities.KubeVersion.Version},
		{name: "override", version: "1.30.2", want: "v1.30.2"},
		{name: "invalid", version: "invalid", fail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			docs, _, err := testutil.RenderMaps(
				cli.Template(
					t.Context(),
					newHR(),
					nil,
					RenderOptions{
						KubeVersion: tc.version,
						Sources:     localChartResolver(t, "chart-repo", "flux-system", dir),
					},
				),
			)
			if tc.fail {
				assert.FatalIf(t, err == nil, "%s", "invalid override accepted")
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, docs[0]["data"].(map[string]any)["version"], any(tc.want))
		})
	}
}
