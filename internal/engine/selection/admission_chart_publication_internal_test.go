package selection

import (
	"testing"
	"testing/fstest"
	"testing/synctest"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_ChartRetryReusesReaderProductions(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := store.New()
		source := manifest.BootstrapSourceID
		st.SetArtifact(source, &store.SourceArtifact{Provider: store.ProviderInput, FS: fstest.MapFS{}})
		chart := &manifest.HelmChartSource{Name: "apps-release", Namespace: "apps"}
		chart.Chart = "charts/demo"
		chart.SourceRef.Kind, chart.SourceRef.Name = source.Kind, source.Name
		release := &manifest.HelmRelease{
			Name: "release", Namespace: chart.Namespace,
			Chart: manifest.HelmChart{Source: chart.Named()},
		}
		release.ChartRef = &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindHelmChart, Name: chart.Name}
		entry := manifest.NewEntryKustomization(source, "flux", manifest.NamedResource{})
		st.AddObject(entry)
		st.RecordEmitted(entry.Named(), &store.Emission{Children: []store.Child{{Obj: release}}, Complete: true}, nil)
		chartChild := store.Child{Obj: chart, Generated: true}
		st.RecordEmitted(release.Named(), &store.Emission{Children: []store.Child{chartChild}}, nil)

		session := newSolverSession(t, st, nil, Request{Roots: []manifest.NamedResource{release.Named()}})
		facts := session.facts.(*solverFacts)
		facts.context.Frozen = true
		facts.context.InputReaders = map[manifest.NamedResource][]manifest.NamedResource{
			chart.Named(): {release.Named()},
		}
		ids := []manifest.NamedResource{chart.Named(), release.Named()}
		_, retry := publishDecision(
			t,
			session,
			&Admission{Needed: ids, Ordinary: ids, Dirty: ids, Selected: ids},
			session.Snapshot().version(),
		)
		assert.Equal(t, retry, false)
		session.PublishEntry(new(EntryRoute))

		var work manifest.WorkRecorder
		var reads store.ReadSet
		reads.Init(st, chart.Named(), nil)
		defer reads.Retire()
		reads.SetWork(&work)
		var preparation *Preparation
		defer func() { preparation.Retire() }()
		request := PrepareRequest{Generation: []store.Child{chartChild}, Reads: &reads, Preparation: &preparation}
		first, err := session.prepareTest(t.Context(), request)
		assert.NoError(t, err)
		defer first.Retire()
		assert.Equal(t, first.reads.Valid(), true)
		assert.Equal(t, work.Scope().Admission().Counts.OwnerPrepares, uint64(1))

		published := make(chan struct{})
		go func() {
			st.RecordEmitted(release.Named(), &store.Emission{Children: []store.Child{chartChild}, Complete: true}, nil)
			close(published)
		}()
		<-published
		assert.Equal(t, first.reads.Valid(), false)
		_, accepted, err := session.publishProposal(t.Context(), first, Execution)
		assert.NoError(t, err)
		assert.Equal(t, accepted, false)

		var fresh store.ReadSet
		fresh.Init(st, chart.Named(), nil)
		defer fresh.Retire()
		fresh.SetWork(&work)
		request.Reads = &fresh
		second, err := session.prepareTest(t.Context(), request)
		assert.NoError(t, err)
		defer second.Retire()
		_, accepted, err = session.publishProposal(t.Context(), second, Execution)
		assert.NoError(t, err)
		assert.Equal(t, accepted, true)
		assert.Equal(t, work.Scope().Admission().Counts.Attempts, uint64(1))
		assert.Equal(t, work.Scope().Admission().Counts.OwnerPrepares, uint64(1))
	})
}
