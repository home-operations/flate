package kustomization

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/home-operations/flate/internal/engine/schedule"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestController_RemoteValidationSlots(t *testing.T) {
	t.Parallel()
	c, s, root := newControllerWithFixture(t)
	entered, release := make(chan struct{}, 2), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		entered <- struct{}{}
		<-release
		_, _ = fmt.Fprint(w, manifesttest.YAML(manifesttest.ConfigMap("", "remote-"+r.URL.Path[1:], nil)))
	}))
	t.Cleanup(srv.Close)
	ready, begin := make(chan struct{}, 2), make(chan struct{})
	ids := make([]manifest.NamedResource, 0, 2)
	for _, name := range []string{"a", "b"} {
		testutil.WriteFile(t, root, name+"/kustomization.yaml", manifesttest.Resources(srv.URL+"/"+name))
		ks := &manifest.Kustomization{
			Name: name, Namespace: "flux-system", Path: name,
			SourceRef: kustomizev1.CrossNamespaceSourceReference{
				Kind: manifest.KindGitRepository, Name: "flux-system", Namespace: "flux-system",
			},
		}
		s.AddObject(ks)
		ids = append(ids, ks.Named())
		c.Tasks.Go(t.Context(), name, func(ctx context.Context) {
			ready <- struct{}{}
			<-begin
			{
				blocked := c.ReconcileNode(ctx, ks.Named(), manifest.DrainNone, schedule.Result{}).Blocked
				assert.ErrorIf(t, len(blocked) != 0, "unexpected blocked dependencies: %v", blocked)
			}
		})
	}
	<-ready
	<-ready
	close(begin)
	<-entered
	<-entered
	unblock()
	c.Tasks.BlockTillDone()
	assert.Equal(t, c.Tasks.Failures(), int64(0))
	assert.Equal(t, requests.Load(), int32(2))
	for _, id := range ids {
		status, _ := s.GetStatus(id)
		assert.Equal(t, status.Status, store.StatusReady)
		_, _, artifact := s.GetEmission(id)
		assert.FatalIf(t, len(artifact.Manifests) != 1, "missing rendered artifact for %s", id)
		metadata := manifest.DocMetadata(artifact.Manifests[0].Document)
		name := metadata.Name
		assert.Equal(t, name, "remote-"+id.Name)
		assert.Equal(t, manifest.DocKind(artifact.Manifests[0].Document), "ConfigMap")
	}
}
