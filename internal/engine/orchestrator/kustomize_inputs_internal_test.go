package orchestrator

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"testing/synctest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/controllers/kustomization"
	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/kustomize/kustomizeinput"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/admissiontest"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/controllertest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestKustomizeInputPair_CatalogAndIncomingAdmission(t *testing.T) {
	t.Parallel()
	for _, changed := range []string{"previous", "next"} {
		t.Run(changed, func(t *testing.T) {
			t.Parallel()
			owners, changes := pairedCatalogReaders(t, changed)
			before, head := owners[0], owners[1]
			id := testutil.KustomizationID("apps", "reader")
			record, found := head.index.Lookup(id)
			occurrence, _ := head.loader.Occurrence(id)
			assert.Equal(t, found, true)
			assert.Equal(t, occurrence.Located, true)
			assert.Equal(t, record.Declaration, manifest.BaseManifest(nil))
			assert.Equal(t, head.loader.AdmissionCandidate(id).Obj, manifest.BaseManifest(nil))
			assert.Equal(t, head.store.GetObject(id), manifest.BaseManifest(nil))

			head.bindReferenceReads(t.Context(), before, changes)
			previous := head.loader.CatalogObject(id)
			reader, ok := previous.(*manifest.Kustomization)
			assert.FatalIf(t, !ok, "catalog did not supply a Kustomization for %v", id)
			assert.Equal(t, reader.Path, "previous")
			_, snapshots, _ := changes.ForSource(reader.EffectiveSourceID())
			for ref := range manifest.References(reader, manifest.ReferenceRelations) {
				capture := before.loader.ReadReference(t.Context(), &selection.SourceReadRequest{
					Reader: id, Reference: &ref, Input: snapshots[manifest.TreeHead], Peer: true,
				})
				assert.Equal(t, capture.Complete, true)
				assert.Diff(t, capture.Files, []string{"inputs/previous.yaml", "previous/kustomization.yaml"})
			}

			successor := reader.Clone()
			successor.Path = "next"
			parent := &manifest.Kustomization{Name: "parent", Namespace: "apps"}
			head.store.AddObject(parent)
			controller := base.New(head.store, nil)
			controller.Configure(base.Options{Session: head.selection, Loader: head.loader, Index: head.index})
			assert.NoError(t, controllertest.Emit(t.Context(), controller, parent.Named(), &store.Emission{
				Complete: true, Children: []store.Child{{Obj: successor}},
			}))
			assert.Equal(t, head.selection.Snapshot().Changed(id), changed == "next")
			assert.Equal(t, head.store.GetObject(id), manifest.BaseManifest(successor))
		})
	}
	t.Run("missing_peer", func(t *testing.T) {
		t.Parallel()
		owners, changes := pairedCatalogReaders(t, "next")
		head := owners[manifest.TreeHead]
		head.cfg.ExternalChanges = changes
		assert.NoError(t, head.qualifyDeclarationPair(t.Context(), nil, nil, false))
		assert.Equal(t, head.cfg.ExternalChanges.Paired(), false)
		id := testutil.KustomizationID("apps", "reader")
		reader := head.loader.CatalogObject(id).(*manifest.Kustomization)
		_, snapshots, _ := changes.ForSource(reader.EffectiveSourceID())
		for ref := range manifest.References(reader, manifest.ReferenceRelations) {
			got := head.loader.ReadReference(t.Context(), &selection.SourceReadRequest{
				Reader: id, Reference: &ref, Input: snapshots[manifest.TreeHead], Peer: true,
			})
			assert.Equal(t, got.Handled, true)
			assert.Equal(t, got.Complete, false)
			assert.Equal(t, len(got.Files), 0)
		}
	})
}

func pairedCatalogReaders(t *testing.T, changed string) ([2]*Orchestrator, *change.Set) {
	t.Helper()
	generator := &manifest.RawObject{
		APIVersion: manifest.SourceExtensionsDomain + "/v1beta1",
		Kind:       manifest.KindArtifactGenerator, Name: "generator", Namespace: "apps",
	}
	artifact := generator.ExternalArtifact(metav1.ObjectMeta{Name: "generated", Namespace: "apps"})
	var owners [2]*Orchestrator
	var pair change.SourcePair
	for i, path := range []string{"base", "previous"} {
		root := t.TempDir()
		st := store.New()
		l := loader.New(st)
		selected, err := selection.New(st, l, selection.Request{Changed: true})
		assert.NoError(t, err)
		l.SourceRoot, l.Options.Session = root, selected
		testutil.WriteManifests(
			t,
			root,
			"flux/reader.yaml",
			manifesttest.KustomizationFrom(
				"apps",
				"reader",
				path,
				kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.ExternalArtifactKind, Name: "generated"},
			),
		)
		_, err = l.Load(t.Context(), filepath.Join(root, "flux"), manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		st.AddObject(generator)
		st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{FS: fstest.MapFS{}, Content: "bootstrap"})
		files := fstest.MapFS{}
		for _, pkg := range []string{"base", "previous", "next"} {
			files[pkg+"/kustomization.yaml"] = &fstest.MapFile{
				Data: []byte(manifesttest.Resources("../inputs/" + pkg + ".yaml")),
			}
			files["inputs/"+pkg+".yaml"] = &fstest.MapFile{Data: []byte("same")}
		}
		if i == 1 {
			files["inputs/"+changed+".yaml"] = &fstest.MapFile{Data: []byte("changed")}
		}
		st.RecordEmitted(generator.Named(), &store.Emission{Complete: true, Children: []store.Child{{Obj: artifact}}},
			map[manifest.NamedResource]*store.SourceArtifact{
				artifact.Named(): {FS: &catalogReaderFiles{MapFS: files}, Key: "apps/generated", Content: path},
			},
		)
		side := manifest.TreeSide(i)
		owners[i] = &Orchestrator{store: st, loader: l, index: l.Index, selection: selected, cfg: treeConfig{
			ID: manifest.TreeID{Cluster: ".", Side: side},
		}}
		pair.Stores[i], pair.Indexes[i] = st, l.Index
	}
	changes, err := change.Qualify(t.Context(), nil, pair, manifest.WorkScope{})
	assert.NoError(t, err)
	for _, owner := range owners {
		owner.loader.Options.Changes = changes
	}
	return owners, changes
}

func TestInvocation_QualifyReadersReturnsCancellation(t *testing.T) {
	t.Parallel()
	id := manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}
	invocation := Invocation{results: []Rendered{{ID: id, Orchestrator: &Orchestrator{cfg: treeConfig{ID: id}}}}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.Equal(t, invocation.qualifyReaders(ctx, 0), context.Canceled)
}

type catalogReaderFiles struct {
	fstest.MapFS

	cancel context.CancelFunc
}

func (f *catalogReaderFiles) ReadFile(name string) ([]byte, error) {
	if name == "base/kustomization.yaml" && f.cancel != nil {
		f.cancel()
	}
	return f.MapFS.ReadFile(name)
}

func TestOrchestrator_QualifyDeclarationPairReturnsCancellation(t *testing.T) {
	t.Parallel()
	owners, changes := pairedCatalogReaders(t, "next")
	artifact := (&manifest.ExternalArtifact{Name: "generated", Namespace: "apps"}).Named()
	_, snapshots, _ := changes.ForSource(artifact)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	snapshots[manifest.TreeBase].FS.(*catalogReaderFiles).cancel = cancel

	err := owners[1].bindDeclaredReaders(ctx, owners[0], changes)
	assert.Equal(t, ctx.Err(), context.Canceled)
	assert.Equal(t, err, context.Canceled)
}

func TestKustomizeInputPair_AdmissionWalksUseIndependentSlots(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		construction bool
	}{
		{name: "execution"},
		{name: "construction", construction: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testAdmissionWalksUseIndependentSlots(t, tc.construction)
		})
	}
}

func testAdmissionWalksUseIndependentSlots(t *testing.T, construction bool) {
	t.Helper()
	owners, changes := pairedCatalogReaders(t, "next")
	before, head := owners[0], owners[1]
	defer before.loader.Close()
	defer head.loader.Close()
	id := testutil.KustomizationID("apps", "reader")
	reader, ok := head.loader.CatalogObject(id).(*manifest.Kustomization)
	assert.FatalIf(t, !ok, "missing catalog reader %v", id)
	reader = reader.Clone()
	reader.Path = "next"
	_, inputs, _ := changes.ForSource(reader.EffectiveSourceID())
	parents := [2]*manifest.Kustomization{
		{Name: "first-parent", Namespace: "apps"},
		{Name: "second-parent", Namespace: "apps"},
	}
	for _, parent := range parents {
		head.store.AddObject(parent)
	}
	admissiontest.Require(t, head.store, head.selection, []manifest.NamedResource{
		parents[0].Named(), parents[1].Named(),
	}, false)
	synctest.Test(t, func(t *testing.T) {
		controller := base.New(head.store, task.NewBounded(2))
		controller.Configure(base.Options{
			Construction: construction, Session: head.selection, Loader: head.loader, Index: head.index,
		})
		var walks atomic.Int32
		release := make(chan struct{})
		loader.BindReferenceReads(t.Context(), [2]*loader.Loader{before.loader, head.loader}, changes,
			func(
				ctx context.Context, input *store.SourceArtifact, spec *manifest.Kustomization, root string,
			) *kustomizeinput.LocalInputs {
				if spec.Path == reader.Path && input == inputs[manifest.TreeHead] {
					walks.Add(1)
					<-release
				}
				return kustomize.CaptureInputs(ctx, input, spec, root)
			},
		)

		workers := controller.Tasks
		if construction {
			workers = workers.Fork()
		}
		results := make(chan error, len(parents))
		var runs [2]base.Execution
		var captures [2]int32
		var completed [2]int
		for i, parent := range parents {
			workers.Go(t.Context(), parent.Name, func(ctx context.Context) {
				run := &runs[i]
				run.Init(controller, parent.Named())
				err := run.Emit(ctx, parent.Named(), &store.Emission{
					Complete: true, Children: []store.Child{{Obj: reader}},
				}, nil)
				if err == nil {
					run.Reads.Accept(store.AssessmentReconciled)
				}
				results <- err
			})
			synctest.Wait()
			captures[i], completed[i] = walks.Load(), len(results)
		}
		queued := make(chan struct{}, 1)
		workers.Go(t.Context(), "queued", func(context.Context) { queued <- struct{}{} })
		synctest.Wait()
		queuedBeforeRelease := len(queued)
		close(release)
		workers.BlockTillDone()
		defer runs[0].Retire()
		defer runs[1].Retire()

		assert.Equal(t, workers.Failures(), 0)
		assert.Equal(t, captures, [2]int32{1, 2})
		assert.Equal(t, completed, [2]int{0, 0})
		assert.Equal(t, queuedBeforeRelease, 0)
		assert.Equal(t, len(queued), 1)
		assert.Equal(t, walks.Load(), int32(2))
		assert.Equal(t, len(results), len(parents))
		close(results)
		for err := range results {
			assert.NoError(t, err)
		}
		assert.Equal(t, head.store.GetDeclaration(id), manifest.BaseManifest(reader))
	})
}

func TestDagDispatcher_AdmitsRawRootWithoutWorker(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	source := &manifest.GitRepository{Name: "repo", Namespace: "apps"}
	input := &store.SourceArtifact{
		Provider: store.ProviderInput, LocalPath: root, LocalRoot: root,
		FS: fstest.MapFS{
			"declarations/reader.yaml": manifesttest.ManifestFile(
				manifesttest.KustomizationFrom("apps", "reader", "./payload", manifesttest.GitSource("", "repo")),
			),
			"payload/kustomization.yaml": {Data: []byte(manifesttest.Resources())},
		},
	}
	st.AddObject(source)
	st.SetArtifact(source.Named(), input)
	st.SetArtifact(manifest.BootstrapSourceID, input)
	l := loader.New(st)
	defer l.Close()
	l.SourceRoot = root
	id := testutil.KustomizationID("apps", "reader")
	session, err := selection.New(st, l, selection.Request{Roots: []manifest.NamedResource{id}})
	assert.NoError(t, err)
	l.Options.Session = session
	_, err = l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	tasks := task.NewBounded(2)
	controller := kustomization.New(st, tasks, nil)
	controller.Controller.Configure(base.Options{Session: session, Loader: l, Index: l.Index})
	_, committed, err := session.Admit(t.Context(), selection.AdmissionOptions{
		Request: selection.PrepareRequest{Invocation: true, Missing: controller.Missing},
		Stage:   selection.Execution,
	})
	assert.NoError(t, err)
	assert.Equal(t, committed, true)
	assert.Equal(t, session.Snapshot().Output(id), true)
	assert.Equal(t, st.DeleteObject(id), true)
	assert.Equal(t, st.GetDeclaration(id), nil)

	o := &Orchestrator{ksc: controller, loader: l, store: st, selection: session, tasks: tasks}
	assert.Equal(t, (dagDispatcher{o: o}).admitRawRoots(t.Context()), true)
	assert.NoError(t, o.entryFailure)
	defer o.admissionPreparation.Retire()
	assert.ErrorIf(t, st.GetDeclaration(id) == nil, "raw root %v was not restored", id)
}
