package loader

import (
	"context"
	"iter"
	"slices"
	"testing"
	"testing/fstest"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_EffectiveProviderHistory(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, child                        string
		complete, missing, invalid, needed bool
	}{
		{name: "complete unrelated", child: "unrelated", complete: true},
		{name: "matching", child: "wanted", complete: true, needed: true},
		{name: "complete empty", complete: true},
		{name: "incomplete", child: "unrelated", needed: true},
		{name: "missing", missing: true, needed: true},
		{name: "invalid roots", child: "unrelated", complete: true, invalid: true, needed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			l, owner := effectiveProviderHistoryLoader(t)
			var records iter.Seq2[manifest.NamedResource, manifest.DiscoveryRecord]
			if !tc.missing {
				records = func(yield func(manifest.NamedResource, manifest.DiscoveryRecord) bool) {
					if tc.child == "" {
						return
					}
					id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: tc.child}
					record := manifest.DiscoveryRecord{Parent: owner}
					if tc.invalid {
						record.ContentRoots = map[manifest.NamedResource][]string{
							manifest.BootstrapSourceID: {"../outside"},
						}
					}
					yield(id, record)
				}
			}
			history := map[manifest.NamedResource]struct {
				Records  iter.Seq2[manifest.NamedResource, manifest.DiscoveryRecord]
				Complete bool
			}{owner: {Records: records, Complete: tc.complete}}
			proposal, err := prepareSelection(
				t.Context(),
				t,
				l,
				selection.PrepareRequest{Changes: l.Options.Changes, History: history, Invocation: true},
			)
			assert.NoError(t, err)
			assert.Equal(t, slices.Contains(proposal.Needed, owner), tc.needed)
			assert.Equal(t, l.Options.Session.Snapshot().Reconcile(owner), false)
			objectsBeforeCommit := slices.Clone(proposal.Objects)
			_, committed, err := l.commitSelection(t.Context(), t, proposal, selection.Execution)
			assert.NoError(t, err)
			assert.Equal(t, committed, true)
			_ = objectsBeforeCommit
			assert.Equal(t, l.Options.Session.Snapshot().Reconcile(owner), tc.needed)
			assert.Equal(
				t,
				slices.ContainsFunc(
					objectsBeforeCommit,
					func(
						child store.Child,
					) bool {
						return child.Obj.Named() ==
							owner
					},
				),
				tc.needed,
			)
		})
	}
	t.Run("invalidated before publication", func(t *testing.T) {
		t.Parallel()
		l, owner := effectiveProviderHistoryLoader(t)
		var reads store.ReadSet
		reads.Init(l.Store, testutil.KustomizationID("apps", "consumer"), nil)
		defer reads.Retire()
		reads.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent)
		history := map[manifest.NamedResource]struct {
			Records  iter.Seq2[manifest.NamedResource, manifest.DiscoveryRecord]
			Complete bool
		}{owner: {Records: func(func(manifest.NamedResource, manifest.DiscoveryRecord) bool) {}, Complete: true}}
		lookedUp, invalidated := make(chan struct{}), make(chan struct{})
		tasks := task.NewBounded(2)
		tasks.Go(t.Context(), "lookup", func(ctx context.Context) {
			proposal, err := prepareSelection(
				ctx,
				t,
				l,
				selection.PrepareRequest{Changes: l.Options.Changes, Reads: &reads, History: history},
			)
			assert.NoError(t, err)
			assert.Equal(t, slices.Contains(proposal.Needed, owner), false)
			close(lookedUp)
			<-invalidated
			assert.Equal(t, reads.Valid(), false)
			assert.Equal(t, l.Options.Session.Snapshot().Reconcile(owner), false)
			proposal, err = prepareSelection(
				ctx,
				t,
				l,
				selection.PrepareRequest{Changes: l.Options.Changes, Invocation: true},
			)
			assert.NoError(t, err)
			objectsBeforeCommit := slices.Clone(proposal.Objects)
			_, committed, err := l.commitSelection(t.Context(), t, proposal, selection.Execution)
			assert.NoError(t, err)
			assert.Equal(t, committed, true)
			_ = objectsBeforeCommit
			assert.Equal(t, l.Options.Session.Snapshot().Reconcile(owner), true)
		})
		tasks.Go(t.Context(), "invalidate", func(context.Context) {
			<-lookedUp
			input := *l.Store.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
			input.Content = "changed"
			l.Store.SetArtifact(manifest.BootstrapSourceID, &input)
			close(invalidated)
		})
		tasks.BlockTillDone()
		assert.Equal(t, tasks.Failures(), int64(0))
	})
}

func effectiveProviderHistoryLoader(t *testing.T) (*Loader, manifest.NamedResource) {
	t.Helper()
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"consumer.yaml": manifesttest.ManifestFile(
				&kustomizev1.Kustomization{
					Name:      "consumer",
					Namespace: "apps",
					Spec: kustomizev1.KustomizationSpec{
						Path: "./payload",
						PostBuild: &kustomizev1.PostBuild{
							SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "ConfigMap", Name: "wanted"}},
						},
					},
				},
			),
			"producer.yaml": manifesttest.ManifestFile(
				&helmv2.HelmRelease{
					Name:      "producer",
					Namespace: "apps",
					Spec: helmv2.HelmReleaseSpec{
						Interval: metav1.Duration{Duration: time.Minute},
						Chart: &helmv2.HelmChartTemplate{
							Spec: helmv2.HelmChartTemplateSpec{
								Chart: "demo",
								SourceRef: &helmv2.CrossNamespaceObjectReference{
									Kind: sourcev1.GitRepositoryKind,
									Name: "charts",
								},
							},
						},
					},
				},
			),
		}},
	)
	input := st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
	files := input.FS.(fstest.MapFS)
	files["demo/Chart.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.ChartMetadata("demo", "0.1.0"))}
	files["demo/templates/cm.yaml"] = manifesttest.ManifestFile(manifesttest.ConfigMap("apps", "wanted", nil))
	charts := &manifest.GitRepository{Name: "charts", Namespace: "apps"}
	st.AddObject(charts)
	st.SetArtifact(charts.Named(), input)
	l := New(st)
	l.SourceRoot = root

	configureSelection(t, l, selection.Request{
		Roots: []manifest.NamedResource{testutil.KustomizationID("apps", "consumer")},
	})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	owner := testutil.HelmReleaseID("apps", "producer")
	assert.Equal(t, st.GetObject(owner) == nil, true)
	assert.Equal(t, l.IsFileIndexed(owner), true)
	return l, owner
}
