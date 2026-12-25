package helm

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/home-operations/flate/internal/testutil/assert"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type renderGate func() string

func (renderGate) MarshalJSON() ([]byte, error) { return []byte(`"rendered"`), nil }

func (g renderGate) String() string { return g() }

func TestTemplate_ConcurrentUncacheableRender(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteFile(t, dir, "mychart/crds/bad.yaml", "apiVersion: [\n")
	testutil.WriteManifests(t, dir, "mychart/templates/cm.yaml", manifesttest.ConfigMap("", "{{ .Values.gate }}", nil))
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	hr := newHR()
	hr.Install = &helmv2.Install{DisableSchemaValidation: true}
	sources := localChartResolver(t, "chart-repo", "flux-system", dir)
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		var calls atomic.Int32
		gate := renderGate(func() string {
			calls.Add(1)
			once.Do(func() { close(entered); <-release })
			return "rendered"
		})
		{
			prepared, err := cli.prepareTemplate(
				t.Context(),
				hr,
				map[string]any{"gate": gate}, &RenderOptions{Sources: sources},
			)
			assert.FatalIf(t, err != nil ||
				prepared.key == "", "render gate has no cache identity: %v", err)
		}
		done := make(chan error, 2)
		render := func() {
			_, _, err := testutil.RenderMaps(
				cli.Template(t.Context(), hr, map[string]any{"gate": gate}, RenderOptions{Sources: sources}),
			)
			done <- err
		}
		go render()
		select {
		case <-entered:
		case err := <-done:
			t.Fatalf("render completed before its template gate: %v", err)
		}
		go render()
		synctest.Wait()
		close(release)
		for range 2 {
			{
				err := <-done
				assert.ErrorIf(
					t,
					!errors.Is(err, manifest.ErrInput),
					"overlapping render lost malformed CRD failure: %v",
					err,
				)
			}
		}
		assert.ErrorIf(t, calls.Load() != 2, "uncacheable render calls=%d, want 2", calls.Load())
	})
}
