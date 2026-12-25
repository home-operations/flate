package discovery

import (
	"path/filepath"
	"testing"
	"testing/fstest"
	"time"

	"github.com/home-operations/flate/internal/testutil"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRun_AnonymousAdmissionPreparation(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	app := testutil.HelmRelease("app", "apps", "charts/demo", manifest.BootstrapSourceID)
	app.Spec.Interval.Duration = time.Hour
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, LocalRoot: root, FS: fstest.MapFS{
		"entry/release.yaml": manifesttest.ManifestFile(app),
	}}
	var work manifest.WorkRecorder
	st := store.New()
	st.SetWorkTree(manifest.TreeID{}, work.Scope())
	l := loader.New(st)
	l.Options.Changes = detectChanges(t, []string{"entry/release.yaml"}, []string{"entry/release.yaml"})
	request := selection.Request{Changed: true}
	configureSelection(t, l, request)
	session, err := beginTest(t.Context(), testConfig(t, Config{
		Input: input, Path: filepath.Join(root, "entry"), Store: st, Loader: l,
		Work: work.Scope(), Selection: request,
	}))
	assert.NoError(t, err)
	defer session.Close()
	preparation := session.prepareRequest(&selection.PrepareRequest{Invocation: true})
	proposal, err := admitSelection(t.Context(), t, l, preparation)
	assert.NoError(t, err)
	advanced, err := session.Advance(t.Context(), proposal)
	assert.NoError(t, err)
	assert.Equal(t, advanced, false)
	assert.Equal(t, st.GetDeclaration(manifest.NamedResource{
		Group: manifest.HelmReleaseDomain, Kind: manifest.KindHelmRelease, Namespace: "apps", Name: "app",
	}) != nil, true)
	var counts manifest.WorkCounts
	snapshot := work.Scope().Snapshot(0)
	for i := range snapshot {
		row := &snapshot[i]
		if row.Key.Owner == (manifest.NamedResource{}) && row.Key.Phase == manifest.WorkPreparation &&
			row.Key.Input == "admission" {
			counts.Add(&row.Counts)
		}
	}
	assert.Equal(t, counts.OwnerPrepares, uint64(1))
}
