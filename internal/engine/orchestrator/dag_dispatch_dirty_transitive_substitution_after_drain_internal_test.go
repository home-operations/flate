package orchestrator

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/controllertest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestDAGDispatch_DirtyTransitiveSubstitutionAfterDrain(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"kustomization.yaml",
		manifesttest.Resources("consumer.yaml", "bridge.yaml", "pin.yaml"),
	)
	consumerInput := dagOwner("consumer", "consumer", "")
	consumerInput.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "ConfigMap", Name: "bridge-settings", Optional: true}},
	}
	testutil.WriteFile(t, root, "consumer.yaml", manifesttest.YAML(consumerInput))
	testutil.WriteFile(t, root, "consumer/kustomization.yaml", manifesttest.Resources("../shared/consumer.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"shared/consumer.yaml",
		manifesttest.ConfigMap("flux-system", "consumer", map[string]string{"value": "${value}", "mode": "dirty"}),
	)
	bridgeInput := dagOwner("bridge", "bridge", "")
	bridgeInput.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "ConfigMap", Name: "hello", Optional: true}},
	}
	testutil.WriteFile(t, root, "bridge.yaml", manifesttest.YAML(bridgeInput))
	testutil.WriteFile(t, root, "bridge/kustomization.yaml", manifesttest.Resources("settings.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"bridge/settings.yaml",
		manifesttest.ConfigMap("flux-system", "bridge-settings", map[string]string{"value": "${value}"}),
	)
	testutil.WriteFile(t, root, "pin.yaml", manifesttest.YAML(dagOwner("pin", "pin", "")))
	testutil.WriteFile(t, root, "pin/kustomization.yaml", manifesttest.Resources("hello.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"pin/hello.yaml",
		manifesttest.ConfigMap("flux-system", "hello", map[string]string{"value": "provisional"}),
	)
	o, err := newTestOrchestrator(
		t,
		Tree{
			Path:            root,
			RepoRoot:        root,
			ExternalChanges: detectChanges(t, []string{"shared/consumer.yaml"}, []string{"shared/consumer.yaml"}),
		},
		Config{CacheDir: t.TempDir(), Concurrency: 2},
	)
	assert.FatalIf(t, err != nil, "%v", err)
	t.Cleanup(func() {
		o.stop()
	})
	{
		err := o.bootstrap(t.Context())
		assert.FatalIf(t, err != nil, "%v", err)
	}
	reconcileEntryForTest(t, o)
	o.configureControllers()
	o.src.StartLifecycle()
	o.ksc.StartLifecycle()
	o.hrc.StartLifecycle()
	o.rsc.StartLifecycle()
	consumer, pin := testutil.KustomizationID("flux-system", "consumer"), testutil.KustomizationID("flux-system", "pin")
	var blocked, settled atomic.Bool
	dispatch := fixtureDispatcher{
		store: o.store,
		dispatch: func(ctx context.Context, id schedule.NodeID, level manifest.DrainLevel, _ schedule.Result) schedule.Result {
			if id != pin {
				result := (dagDispatcher{o}).Dispatch(ctx, id, level, schedule.Result{})
				if id == consumer && result.Assessment.Outcome() == schedule.Blocked {
					blocked.Store(true)
				}
				return result
			}
			run := controllertest.NewExecution(o.ksc.Controller, id)
			run.Dispatch(
				ctx,
				level,
				run,
				func(run *base.Execution, _ context.Context, _ *manifest.Kustomization, level manifest.DrainLevel) error {
					if level == manifest.DrainNone {
						return &depwait.BlockedError{Deps: []manifest.NamedResource{consumer}}
					}
					assert.ErrorIf(
						t,
						!blocked.Load(),
						"%v",
						"producer settled before the transitive consumer parked",
					)
					settled.Store(true)
					obj := &manifest.ConfigMap{
						Name:      "hello",
						Namespace: "flux-system",
						Data:      map[string]any{"value": "pinned"},
					}
					configMap := manifesttest.Document(&corev1.ConfigMap{Name: "hello", Namespace: "flux-system"})
					configMap["data"] = obj.Data
					run.Emit(
						t.Context(),
						id,
						&store.Emission{
							Children: []store.Child{{Obj: obj}},
							Manifests: testutil.DocumentOccurrences(
								[]map[string]any{
									configMap,
								},
							),
							Complete: true,
						},
						nil,
					)
					return nil
				},
			)
			return schedule.Result{Assessment: run}
		},
	}
	scheduler := schedule.New(o.tasks, dispatch)
	unsubscribe := o.watchDAG(scheduler)
	defer unsubscribe()
	seeds, seedErr := o.seedNodes()
	assert.NoError(t, seedErr)
	scheduler.Seed(seeds)
	{
		err := scheduler.Run(t.Context())
		assert.FatalIf(t, err != nil, "%v", err)
	}
	output, ok := o.store.GetArtifact(consumer, store.ArtifactContent).(*store.Emission)
	assert.FatalIf(t, !blocked.Load() || !settled.Load() || !ok || len(output.Manifests) != 1 ||
		output.Manifests[0].Document["data"].(map[string]any)["value"] != "pinned",

		"after-drain transitive output: blocked=%t settled=%t output=%+v",
		blocked.Load(),
		settled.Load(),
		output)
}

func TestDAGDispatch_CanceledCommittedNotificationHarvest(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := store.New()
		tasks := task.NewBounded(2)
		publisher, child := testutil.KustomizationID("apps", "publisher"), testutil.KustomizationID("apps", "child")
		s.AddObject(&manifest.Kustomization{Name: publisher.Name, Namespace: publisher.Namespace})
		s.RecordEmitted(
			publisher,
			captureEmission(
				s,
				publisher,
				&store.Emission{
					Children: []store.Child{
						{Obj: &manifest.Kustomization{Name: child.Name, Namespace: child.Namespace}},
					},
					Complete: true,
				},
			),
			nil,
		)
		doc := manifesttest.Document(manifesttest.ConfigMap("apps", "withdrawn", nil))
		_, _, accepted := s.GetEmission(child)
		parsedChildren1 := (&base.Execution{Controller: base.New(s, tasks)}).ParseChildren(
			s.GetObject(child),
			testutil.DocumentOccurrences([]map[string]any{doc}),
			manifest.ParseDocOptions{},
		)
		if err := manifest.DocumentFailure(parsedChildren1.Failures); err != nil {
			panic(err)
		}
		children, retained := parsedChildren1.Children, testutil.DocumentMaps(parsedChildren1.Visible)
		accepted.Children, accepted.Manifests = children, testutil.DocumentOccurrences(retained)
		accepted.Complete = true
		s.RecordEmitted(child, &accepted, nil)
		accepted.Finish()
		o := &Orchestrator{store: s}
		assert.FatalIf(
			t,
			len(outputByParent(o.collectManifests())[child]) != 1,
			"%v",
			"fixture has no accepted child output",
		)
		entered, release, harvested := make(chan struct{}), make(chan struct{}), make(chan struct{})
		resume := sync.OnceFunc(func() { close(release) })
		defer resume()
		unsubBarrier := s.AddListener(store.EventObjectAdded, func(id manifest.NamedResource, payload any) {
			if id == child && payload == nil {
				close(entered)
				tasks.YieldSlot(func() { <-release })
			}
		}, false)
		defer unsubBarrier()
		dispatch := fixtureDispatcher{
			store: s,
			dispatch: func(context.Context, schedule.NodeID, manifest.DrainLevel, schedule.Result) schedule.Result {
				s.RecordEmitted(publisher, captureEmission(s, publisher, &store.Emission{Complete: true}), nil)
				return schedule.Result{}
			},
		}
		scheduler := schedule.New(tasks, dispatch)
		unsubscribe := o.watchDAG(scheduler)
		defer unsubscribe()
		scheduler.Seed([]schedule.NodeID{publisher})
		var output map[manifest.NamedResource][]map[string]any
		done := make(chan error, 1)
		go func() {
			err := scheduler.Run(ctx)
			close(harvested)
			output = outputByParent(o.collectManifests())
			done <- err
		}()
		<-entered
		assert.FatalIf(
			t,
			s.GetObject(child) != nil || s.GetObject(accepted.Children[0].Obj.Named()) != nil,
			"%v",
			"paused notification precedes the withdrawal commit",
		)
		cancel()
		synctest.Wait()
		select {
		case <-harvested:
			t.Fatal("cancellation harvested before committed notification delivery")
		default:
		}
		resume()
		{
			err := <-done
			assert.FatalIf(t, !errors.Is(err, context.Canceled), "got %v, want cancellation", err)
		}
		assert.FatalIf(t, len(output) != 0 || tasks.Failures() != 0,
			"withdrawn output survived final harvest: %v; task failures=%d", output, tasks.Failures())
	})
}
