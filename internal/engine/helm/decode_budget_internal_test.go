package helm

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	chartv2 "helm.sh/helm/v4/pkg/chart/v2"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestDecodeChart_PreparationBudget(t *testing.T) {
	t.Parallel()
	chartDir := t.TempDir()
	testutil.WriteFile(t, chartDir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "1.0.0"))
	testutil.WriteFile(
		t,
		chartDir,
		"mychart/requirements.yaml",
		manifesttest.YAML(map[string][]chartv2.Dependency{"dependencies": {}}),
	)
	testutil.WriteManifests(t, chartDir, "mychart/templates/cm.yaml", manifesttest.ConfigMap("", "output", nil))
	owner := cachetest.New(t, t.TempDir(), cache.New)
	persistent := cache.RenderPersistenceDisabledReason() == ""
	assert.Equal(t, owner.CanPersistRenders(), persistent)
	client := NewClient(owner, nil)
	hr := newHR()
	input := RenderOptions{Sources: localChartResolver(t, "chart-repo", "flux-system", chartDir)}
	_, receipt, err := client.Template(t.Context(), hr, nil, input)
	assert.NoError(t, err)
	assert.NoError(

		t,

		client.cache.RecordRender(
			t.Context(),
			cache.RenderAcceptance{
				Owner:   hr.Named(),
				Receipt: receipt,
				Records: emptyRenderInventory,
			},
		),
	)
	synctest.Test(t, func(t *testing.T) {
		client := NewClient(owner, nil)
		tasks := task.NewBounded(2)
		entered, release := make(chan struct{}, 2), make(chan struct{})
		for range 2 {
			tasks.Go(t.Context(), "occupied", func(context.Context) {
				entered <- struct{}{}
				<-release
			})
		}
		for range 2 {
			<-entered
		}
		ctx := t.Context()
		var recorder manifest.WorkRecorder
		accounting := manifest.RenderWork{Scope: recorder.Scope()}
		input.Work, input.PreparationTasks = &accounting, tasks
		prepared, err := client.prepareTemplate(ctx, hr, nil, &input)
		assert.NoError(t, err)
		work := accounting.Decode(prepared.loaded.key)
		joined := make(chan error, 1)
		var found *renderRecord
		go func() {
			var err error
			found, _, err = prepared.lookupRender(ctx, false)
			joined <- err
		}()
		synctest.Wait()
		before := atomic.LoadUint64(&work.Counts.Attempts)
		close(release)
		assert.NoError(t, <-joined)
		tasks.BlockTillDone()
		assert.Equal(t, before, uint64(0))
		wantDecode := manifest.WorkCounts{Attempts: 1, Completed: 1, PeakConcurrent: 1}
		assert.Equal(t, work.Counts, wantDecode)
		assert.FatalIf(
			t,
			found == nil || !found.Analysis.RequiresLoader,
			"%v",
			"accepted history did not decode the required chart",
		)
		assert.Equal(t, prepared.loaded.chart.Metadata.Name, "mychart")
		entered, release = make(chan struct{}, 2), make(chan struct{})
		for range 2 {
			tasks.Go(t.Context(), "occupied", func(context.Context) {
				entered <- struct{}{}
				<-release
			})
		}
		for range 2 {
			<-entered
		}
		go func() {
			_, _, err := prepared.lookupRender(ctx, false)
			joined <- err
		}()
		synctest.Wait()
		served := len(joined)
		close(release)
		assert.NoError(t, <-joined)
		tasks.BlockTillDone()
		assert.Equal(t, served, 1)
		assert.Equal(t, work.Counts, wantDecode)
	})
}
