package selection

import (
	"slices"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestDecision_IndexedAssessments(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		suspended bool
	}{
		{name: "active"},
		{name: "suspended", suspended: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			reader := &manifest.HelmRelease{
				Name: "web", Namespace: "web",
				Suspend:   tc.suspended,
				DependsOn: []helmv2.DependencyReference{{Name: "db"}},
			}
			id := reader.Named()
			session := newPublicationSession(t)
			mount := &store.SourceArtifact{Content: "current"}
			session.store.SetArtifact(manifest.BootstrapSourceID, mount)
			var arrived []manifest.NamedResource
			defer session.store.AddListener(store.EventObjectAdded, func(added manifest.NamedResource, obj any) {
				assert.Equal(t, obj, nil)
				arrived = append(arrived, added)
			}, false)()
			_, retry := publishDecision(t, session, &Admission{
				Fatal: []manifest.NamedResource{id},
				orderingDeclarations: map[manifest.NamedResource]orderingDeclaration{id: {
					object:              reader,
					source:              manifest.BootstrapSourceID,
					declarationIdentity: declarationIdentity{artifact: mount},
				}},
			}, session.Snapshot().version())
			assert.Equal(t, retry, false)
			decision := session.Snapshot()
			assert.Diff(t, arrived, []manifest.NamedResource{id})
			assert.Diff(t, slices.Collect(decision.IndexedAssessments()), []manifest.NamedResource{id})

			var reads store.ReadSet
			reads.Init(session.store, id, nil)
			defer reads.Close()
			assert.Equal(t, decision.EvaluationOnly(id), true)
			assert.Equal(t, reads.ControllerDemand(id), false)
			assert.Equal(t, reads.GetObject(id), nil)
			object := decision.OrderingDeclaration(&reads, id, false)
			assert.Equal(t, object, manifest.BaseManifest(reader))
			deps := store.OrderingGates(reader, &reads)
			if tc.suspended {
				assert.Equal(t, len(deps), 0)
			} else {
				assert.Equal(t, len(deps), 1)
				assert.Equal(t, deps[0].Name, "db")
			}

			refreshed := *reader
			refreshed.Suspend = !reader.Suspend
			qualified := decision.orderingDeclarations[id]
			qualified.object = &refreshed
			_, retry = publishDecision(t, session, &Admission{
				orderingDeclarations: map[manifest.NamedResource]orderingDeclaration{id: qualified},
			}, decision.version())
			assert.Equal(t, retry, false)
			assert.Equal(t, reads.Valid(), false)
			assert.Diff(t, arrived, []manifest.NamedResource{id, id})

			var after store.ReadSet
			after.Init(session.store, id, nil)
			defer after.Close()
			current := session.Snapshot()
			assert.Equal(t, current.OrderingDeclaration(&after, id, false), manifest.BaseManifest(&refreshed))
			_, retry = publishDecision(t, session, &Admission{
				orderingDeclarations: map[manifest.NamedResource]orderingDeclaration{id: {}},
			}, current.version())
			assert.Equal(t, retry, false)
			assert.Equal(t, session.Snapshot().IndexedAssessment(id), false)
			assert.Equal(t, session.Snapshot().EvaluationOnly(id), true)
			assert.Equal(t, after.Valid(), false)
			assert.Diff(t, arrived, []manifest.NamedResource{id, id, id})
		})
	}
}
