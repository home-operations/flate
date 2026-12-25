package artifactgenerator

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"testing/synctest"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/controllers/kustomization"
	sourcecontroller "github.com/home-operations/flate/internal/engine/controllers/source"
	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/schedule"
	sources "github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/external"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest,tparallel // The first and second subtests must set both publication results before the parent compares them.
func TestArtifactGenerator_PartialSourceConvergence(t *testing.T) {
	t.Parallel()

	var first, second []map[string]any
	t.Run("first", func(t *testing.T) {
		first = partialSourcePublication(t)
	})
	t.Run("second", func(t *testing.T) {
		second = partialSourcePublication(t)
	})
	assert.Diff(t, second, first)
}

func partialSourcePublication(t *testing.T) []map[string]any {
	t.Helper()
	var output []map[string]any
	// A real krusty build must not wait on BuildMutex held outside its synctest bubble.
	synctest.Test(t, func(t *testing.T) {
		partialSourcePublicationCase(t, &output)
	},
	)
	return output
}

func partialSourcePublicationCase(t *testing.T, output *[]map[string]any) {
	t.Helper()
	const unrelated = 40
	st, bodies := store.New(), task.NewBounded(2)
	owner, err := cache.New(t.Context(), "")
	assert.FatalIf(t, err != nil, "%v", err)
	defer func() {
		{
			localErr := owner.Close()
			assert.ErrorIf(t, localErr != nil, "%v", localErr)
		}
	}()
	outputs := make([]any, 0, unrelated+1)
	partialPublicationOutputs(&outputs)
	generatorForTestResult1 := generatorForTest(t, outputs)
	generatorDoc := generatorForTestResult1.document
	spec := generatorDoc["spec"].(map[string]any)
	spec["sources"] = append([]any{map[string]any{
		"alias": "unused", "kind": manifest.KindGitRepository, "name": "unused", "namespace": "apps",
	}}, spec["sources"].([]any)...)
	parsedGenerator, err := manifest.ParseDoc(generatorDoc, manifest.ParseDocOptions{})
	assert.NoError(t, err)
	generator, generatorDoc := parsedGenerator.Object.(*manifest.RawObject), parsedGenerator.Document
	st.AddObject(generator, generatorDoc)
	st.SetArtifact(
		manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindGitRepository,
			Namespace: "apps",
			Name:      "unused",
		},
		&store.SourceArtifact{Key: "unused", Content: "unused", FS: fstest.MapFS{"file": {Data: []byte("unused")}}},
	)
	consumerOwner := manifesttest.KustomizationFrom(
		"apps",
		"consumer",
		"./app",
		kustomizev1.CrossNamespaceSourceReference{Kind: manifest.KindExternalArtifact, Name: "input"},
	)
	consumerOwner.Spec.Interval.Duration = time.Minute
	consumerDoc := manifesttest.Document(consumerOwner)
	parsed, err := manifest.ParseDoc(consumerDoc, manifest.ParseDocOptions{})
	consumer, authoritative := parsed.Object, parsed.Document
	assert.FatalIf(t, err != nil, "%v", err)
	st.AddObject(consumer, authoritative)
	repo := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "repo",
	}
	st.SetArtifact(repo, &store.SourceArtifact{Key: "stable", Content: "stable", FS: fstest.MapFS{
		"app/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
		"app/cm.yaml": manifesttest.ManifestFile(
			manifesttest.ConfigMap("apps", "rendered", map[string]string{"value": "stable"}),
		),
	}})
	gen := New(st, bodies, owner)
	gen.StartLifecycle()
	trees := kustomize.NewTreeCache(owner, nil, bodies)
	ks := kustomization.New(st, bodies, trees)
	ks.Controller.Configure(base.Options{Cache: owner})
	ks.StartLifecycle()
	src := sourcecontroller.New(st, bodies, owner)
	src.Fetchers[manifest.KindExternalArtifact] = sources.Wrap(manifest.KindExternalArtifact, &external.Fetcher{})
	src.StartLifecycle()
	var work generatorWork
	d := &convergenceDispatcher{generator: gen, id: generator.Named(), consumer: ks, source: src, work: &work}
	s := schedule.New(bodies, d)
	committed := make(chan bool, 1)
	advance, captured, resume := make(chan struct{}), make(chan struct{}, 1), make(chan struct{})
	var captures, publications atomic.Int64
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	defer st.AddListener(
		store.EventObjectAdded,
		func(id manifest.NamedResource, _ any) { s.OnArrival(id, id.KindInfo().Runnable) },
		false,
	)()
	defer st.AddListener(store.EventStatusUpdated, func(manifest.NamedResource, any) { s.OnPublication() }, false)()
	defer st.AddListener(store.EventArtifactUpdated, func(manifest.NamedResource, any) { s.OnPublication() }, false)()
	defer st.AddListener(store.EventArtifactUpdated, func(id manifest.NamedResource, value any) {
		if id != generator.Named() {
			return
		}
		complete := value.(*store.Emission).Complete
		committed <- complete
		if !complete && publications.Add(1) > 1 {
			bodies.YieldSlot(func() {
				select {
				case <-advance:
				case <-ctx.Done():
				}
			})
		}
	}, false)()
	defer st.AddListener(store.EventStatusUpdated, func(id manifest.NamedResource, value any) {
		if id != consumer.Named() || value.(store.StatusInfo).Message != "resolving source artifact" {
			return
		}
		inventory, _ := st.GetArtifact(generator.Named(), store.ArtifactContent).(*store.Emission)
		if inventory == nil || inventory.Complete {
			return
		}
		captures.Add(1)
		captured <- struct{}{}
		bodies.YieldSlot(func() {
			select {
			case <-resume:
			case <-ctx.Done():
			}
		})
	}, false)()
	s.Seed([]schedule.NodeID{generator.Named(), consumer.Named()})
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	defer func() {
		cancel()
		bodies.BlockTillDone()
	}()
	checkPartialPublication(
		t,
		&partialPublicationChecks{
			output:       &output,
			st:           &st,
			consumer:     &consumer,
			dispatcher:   d,
			committed:    &committed,
			advance:      &advance,
			captured:     &captured,
			resume:       &resume,
			captures:     &captures,
			publications: &publications,
			cancel:       &cancel,
			done:         &done,
		},
	)
}

type partialPublicationChecks struct {
	output       **[]map[string]any
	st           **store.Store
	consumer     *manifest.BaseManifest
	dispatcher   *convergenceDispatcher
	committed    *chan bool
	advance      *chan struct{}
	captured     *chan struct{}
	resume       *chan struct{}
	captures     *atomic.Int64
	publications *atomic.Int64
	cancel       *context.CancelFunc
	done         *chan error
}

func checkPartialPublication(t *testing.T, statementInput *partialPublicationChecks) {
	t.Helper()
	const unrelated = 40
	firstComplete := <-(*statementInput.committed)
	assert.FatalIf(
		t,
		firstComplete || <-(*statementInput.committed),
		"%v",
		"generator completed before its first partial publication",
	)
	input := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindExternalArtifact,
		Namespace: "apps",
		Name:      "input",
	}
	var runErr error
	for publication := 2; publication <= unrelated+1; publication++ {
		synctest.Wait()
		select {
		case runErr = <-(*statementInput.done):
			t.Fatalf(
				"convergent generator exhausted consumer budget: captures=%d unrelated=%d error=%v",
				statementInput.captures.Load(),
				publication-1,
				runErr,
			)
		default:
		}
		paused := false
		select {
		case <-(*statementInput.captured):
			paused = true
		default:
			status, _ := (*statementInput.st).GetStatus((*statementInput.consumer).Named())
			if status.Status != store.StatusReady {
				(*statementInput.cancel)()
				runErr = <-(*statementInput.done)
				t.Fatalf(
					"consumer neither captured nor accepted: captures=%d publications=%d status=%+v error=%v",
					statementInput.captures.Load(),
					statementInput.publications.Load(),
					status,
					runErr,
				)
			}
		}
		before := (*statementInput.st).GetArtifact(input, store.ArtifactContent)
		(*statementInput.advance) <- struct{}{}
		complete := <-(*statementInput.committed)
		assert.FatalIf(
			t,
			before != (*statementInput.st).GetArtifact(input, store.ArtifactContent),
			"unrelated publication %d changed the consumed source",
			publication,
		)
		if paused {
			(*statementInput.resume) <- struct{}{}
		}
		if complete {
			break
		}
	}
	{
		err := <-(*statementInput.done)
		assert.FatalIf(t, err != nil, "%v", err)
	}
	status, _ := (*statementInput.st).GetStatus((*statementInput.consumer).Named())
	inventory, ok := (*statementInput.st).GetArtifact((*statementInput.consumer).Named(), store.ArtifactContent).(*store.Emission)
	accepted, present := statementInput.dispatcher.executions.Load((*statementInput.consumer).Named())
	assert.FatalIf(t, !ok || !inventory.Complete || len(inventory.Manifests) != 1 ||
		inventory.Manifests[0].Document["data"].(map[string]any)["value"] != "stable" ||
		status.Status != store.StatusReady ||
		!present || accepted.(schedule.Result).Assessment.Outcome() == schedule.Blocked ||
		!accepted.(schedule.Result).Assessment.Valid(), "unaccepted stable consumer: status=%+v inventory=%+v", status, inventory)
	assert.Equal(t, statementInput.captures.Load(), int64(1))
	(*(*statementInput.output)) = testutil.DocumentMaps(inventory.Manifests)
}

func partialPublicationOutputs(outputs *[]any) {
	const unrelated = 40
	for i := range unrelated + 1 {
		name := "input"
		if i != 0 {
			name = fmt.Sprintf("unrelated-%02d", i)
		}
		(*outputs) = append(
			(*outputs),
			map[string]any{
				"name": name,
				"copy": []any{map[string]any{"from": "@repo/app/", "to": "@artifact/app/"}},
			},
		)
	}
}
