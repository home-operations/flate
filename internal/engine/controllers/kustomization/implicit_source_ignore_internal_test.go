package kustomization

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/yaml"

	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/schedule"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/controllertest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestReconcile_ImplicitSourceIgnore(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		ignore  string
		exclude bool
	}{
		{name: "included", ignore: "# no exclusions\n"},
		{name: "excluded", ignore: "apps/cm.yaml\n", exclude: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, st, root := newControllerWithFixture(t)
			testutil.WriteFile(t, root, ".sourceignore", tc.ignore)
			source := *st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
			source.FS, source.Content, source.Provider = os.DirFS(root), "snapshot", store.ProviderInput
			st.SetArtifact(manifest.BootstrapSourceID, &source)
			freezeSourceForTest(t, st)
			owner := &manifest.Kustomization{Name: "apps", Namespace: "flux-system", Path: "./apps"}
			st.AddObject(owner)
			c.Tasks.Go(t.Context(), owner.Named().String(), func(ctx context.Context) {
				result := c.ReconcileNode(ctx, owner.Named(), manifest.DrainNone, schedule.Result{})
				defer result.Close()
			})
			c.Tasks.BlockTillDone()
			assert.Equal(t, c.Tasks.Failures(), 0)
			info, _ := st.GetStatus(owner.Named())
			if tc.exclude {
				assert.Equal(t, info.Status, store.StatusFailed)
				assert.Equal(t, strings.Contains(info.Message, "cm.yaml"), true)
				assert.Equal(t, strings.Contains(info.Message, "file does not exist"), true)
				assert.Equal(t, st.GetArtifact(owner.Named(), store.ArtifactContent), nil)
				return
			}
			assert.FatalIf(t, info.Status != store.StatusReady, "status = %+v", info)
			emission, _ := st.GetArtifact(owner.Named(), store.ArtifactContent).(*store.Emission)
			assert.FatalIf(t, emission == nil || len(emission.Manifests) != 1, "missing complete rendered output")
			assert.Equal(t, emission.Complete, true)
			output, err := yaml.Marshal(emission.Manifests[0].Document)
			assert.NoError(t, err)
			assert.Equal(
				t,
				string(output),
				manifesttest.YAML(
					&corev1.ConfigMap{
						Name:      "hello",
						Namespace: "default",
						Data:      map[string]string{"greeting": "hi"},
						Labels: map[string]string{
							kustomizev1.GroupVersion.Group + "/name":      "apps",
							kustomizev1.GroupVersion.Group + "/namespace": "flux-system",
						},
					},
				),
			)
		})
	}
}

func TestPreviousRender_ImplicitSourceIgnore(t *testing.T) {
	t.Parallel()
	for _, replacement := range []string{"source", "ignore policy"} {
		t.Run(replacement, func(t *testing.T) {
			t.Parallel()
			testPreviousRenderImplicitSourceIgnore(t, replacement)
		})
	}
}

func testPreviousRenderImplicitSourceIgnore(t *testing.T, replacement string) {
	t.Helper()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	var first []byte
	for run := range 2 {
		fixture, st, root := newControllerWithFixture(t)
		cacheOwner := cachetest.New(t, t.TempDir(), sourcecache.New)
		trees := kustomize.NewTreeCache(cacheOwner, nil, fixture.Tasks)
		c := New(st, fixture.Tasks, trees)
		c.Configure(Options{Cache: cacheOwner}, sourcecache.RetryConfig{})
		c.StartLifecycle()
		testutil.WriteFile(t, root, ".sourceignore", "# included\n")
		freezeSourceForTest(t, st)
		source := st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
		assert.Equal(t, source.Content != "", true)
		assert.Equal(t, (source.Provider == store.ProviderAlias), false)
		owner := &manifest.Kustomization{Name: "apps", Namespace: "flux-system", Path: "./apps"}
		st.AddObject(owner)
		info := controllertest.DispatchToFixpoint(t.Context(), t, controllertest.Dispatch{
			Tasks: c.Tasks, Store: st, ID: owner.Named(), ReconcileNode: c.ReconcileNode,
		})
		assert.Equal(t, info.Status, store.StatusReady)
		emission := st.GetArtifact(owner.Named(), store.ArtifactContent).(*store.Emission)
		assert.Equal(t, emission.Complete, true)
		assert.Equal(t, len(emission.Manifests), 1)
		body, err := json.Marshal(emission.Manifests)
		assert.NoError(t, err)
		if run == 0 {
			first = body
		} else {
			assert.Equal(t, string(body), string(first))
		}
		footprint := maps.Collect(st.ChildFootprint(owner.Named(), emission.Children, nil))
		for range 2 {
			history := c.PreviousRender(t.Context(), owner, schedule.Result{})
			assert.Equal(t, history.Complete, persistent)
			assert.Equal(t, history.Records != nil, persistent)
			if history.Records != nil {
				assert.Diff(t, maps.Collect(history.Records), footprint)
			}
			assert.FatalIf(t, history.Assessment == nil, "missing history assessment")
			history.Assessment.Close()
		}

		if replacement == "source" {
			testutil.WriteManifests(
				t,
				root,
				"apps/cm.yaml",
				manifesttest.ConfigMap("default", "hello", map[string]string{"greeting": "changed"}),
			)
		} else {
			testutil.WriteFile(t, root, ".sourceignore", "apps/cm.yaml\n")
		}
		updated := *source
		updated.FS = os.DirFS(root)
		st.SetArtifact(manifest.BootstrapSourceID, &updated)
		freezeSourceForTest(t, st)
		history := c.PreviousRender(t.Context(), owner, schedule.Result{})
		assert.Equal(t, history.Complete, false)
		assert.Equal(t, history.Records == nil, true)
		assert.FatalIf(t, history.Assessment == nil, "missing replacement assessment")
		history.Assessment.Close()
	}
}
