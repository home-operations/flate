package orchestrator

import (
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	"helm.sh/helm/v4/pkg/chart/common"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type admissionPeerFS struct {
	fs.FS

	armed            atomic.Bool
	once             sync.Once
	entered, release chan struct{}
	failure          error
}

func (f *admissionPeerFS) Open(name string) (fs.File, error) {
	if name == "peer/cm.yaml" && f.armed.Load() {
		f.once.Do(func() {
			close(f.entered)
			<-f.release
		})
		if f.failure != nil {
			return nil, f.failure
		}
	}
	return f.FS.Open(name)
}

func TestRenderTrees_IndependentAdmissionAfterPreparation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name              string
		peer              manifest.TreeSide
		failure, headOnly bool
	}{
		{name: "held_base", peer: manifest.TreeBase},
		{name: "held_head", peer: manifest.TreeHead},
		{name: "failed_base", peer: manifest.TreeBase, failure: true},
		{name: "failed_head", peer: manifest.TreeHead, failure: true},
		{name: "head_only", peer: manifest.TreeBase, headOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testRenderTreesIndependentAdmissionAfterPreparationCase(
				t,
				&tc,
			)
		},
		)
	}
}

func testRenderTreesIndependentAdmissionAfterPreparationCase(
	t *testing.T,
	testCaseInput *struct {
		name string

		peer     manifest.TreeSide
		failure  bool
		headOnly bool
	},
) {
	t.Helper()

	synctest.Test(t, func(t *testing.T) {
		roots := [2]string{t.TempDir(), t.TempDir()}
		for side, root := range roots {
			values := manifesttest.YAML(common.Values{"value": []string{"before", "after"}[side]})
			testutil.WriteManifests(
				t,
				root,
				"flux/set.yaml",
				&fluxopv1.ResourceSet{
					Name:      "selected",
					Namespace: "apps",
					Spec: fluxopv1.ResourceSetSpec{
						Inputs: []fluxopv1.ResourceSetInput{{"name": manifesttest.JSON("values")}},
						ResourcesTemplate: manifesttest.Manifests(
							manifesttest.ConfigMap("apps", "values", map[string]string{"values.yaml": values}),
						),
					},
				},
			)
			waitingRelease := testutil.HelmRelease("waiting", "apps", "charts/demo", manifest.BootstrapSourceID)
			waitingRelease.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: "ConfigMap", Name: "values"}}
			testutil.WriteManifests(t, root, "flux/release.yaml", waitingRelease)
			testutil.WriteFile(
				t,
				root,
				"charts/demo/Chart.yaml",
				manifesttest.ChartMetadata("demo", "0.1.0"),
			)
			testutil.WriteManifests(
				t,
				root,
				"charts/demo/templates/cm.yaml",
				manifesttest.ConfigMap("", "settled", map[string]string{"value": "{{ .Values.value }}"}),
			)
		}
		testutil.WriteManifests(
			t,
			roots[testCaseInput.peer],
			"flux/parent.yaml",
			manifesttest.Kustomization("apps", "peer", "./peer"),
		)
		testutil.WriteFile(t, roots[testCaseInput.peer], "peer/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			roots[testCaseInput.peer],
			"peer/cm.yaml",
			manifesttest.ConfigMap("", "peer-output", nil),
		)
		peer := &admissionPeerFS{
			FS:      os.DirFS(roots[testCaseInput.peer]),
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		if testCaseInput.failure {
			peer.failure = manifest.NewError(manifest.ErrInput, nil, "peer proof failed")
		}
		var released sync.Once
		release := func() { released.Do(func() { close(peer.release) }) }
		defer release()
		if testCaseInput.failure {
			release()
		}
		selected := manifest.NamedResource{
			Group:     manifest.FluxOperatorDomain,
			Kind:      manifest.KindResourceSet,
			Namespace: "apps",
			Name:      "selected",
		}
		waiting := testutil.HelmReleaseID("apps", "waiting")
		var mu sync.Mutex
		ready := map[manifest.NamedResource]bool{}
		settled := make(chan struct{})
		cfg := Config{
			RecordWork:  true,
			Concurrency: 2,
			HeadOnly:    testCaseInput.headOnly,
			StatusListener: func(tree manifest.TreeID, subject manifest.DiagnosticIdentity, info store.StatusInfo) {
				id := subject.ID
				if tree.Side == testCaseInput.peer && id == testutil.KustomizationID("apps", "peer") &&
					info.Message == "resolving dependencies" {
					peer.armed.Store(true)
				}
				if tree.Side == testCaseInput.peer || id != selected && id != waiting ||
					info.Outcome() != store.OutcomePassed {
					return
				}
				recordAdmissionReady(&mu, ready, settled, id)
			},
		}
		inputs := [2]fs.FS{os.DirFS(roots[0]), os.DirFS(roots[1])}
		inputs[testCaseInput.peer] = peer
		local := manifest.TreeHead - testCaseInput.peer
		var rendered []Rendered
		var renderErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			changes := detectChanges(
				t,
				[]string{"flux/set.yaml", "flux/parent.yaml"},
				[]string{"flux/set.yaml", "flux/parent.yaml"},
			)
			rendered, renderErr = renderTreesForTest(t.Context(), t, []Tree{
				{
					ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
					Path:     filepath.Join(roots[0], "flux"),
					RepoRoot: roots[0],
					Input: &store.SourceArtifact{
						Provider:  store.ProviderInput,
						LocalPath: roots[0],
						LocalRoot: roots[0],
						FS:        inputs[0],
					},
					ExternalChanges: changes,
				},
				{
					ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
					Path:     filepath.Join(roots[1], "flux"),
					RepoRoot: roots[1],
					Input: &store.SourceArtifact{
						Provider:  store.ProviderInput,
						LocalPath: roots[1],
						LocalRoot: roots[1],
						FS:        inputs[1],
					},
					ExternalChanges: changes,
				},
			}, cfg)
		}()
		if !testCaseInput.headOnly {
			<-peer.entered
		}
		synctest.Wait()
		localSettled := false
		select {
		case <-settled:
			localSettled = true
		default:
		}
		assert.Equal(t, t.Context().Err() == nil, true)
		release()
		<-done
		assert.Equal(t, localSettled, true)
		assert.Equal(t, renderErr != nil, testCaseInput.failure)
		assert.FatalIf(t, len(rendered) != 2, "rendered %d sides: %v", len(rendered), renderErr)
		assert.NoError(t, rendered[local].Err)
		documents := outputByParent(rendered[local].Result.Manifests)[waiting]
		assert.FatalIf(t, len(documents) != 1, "local output=%v, want one document", documents)
		assert.Diff(t, documents[0]["data"], map[string]any{"value": []string{"before", "after"}[local]})
		assertIndependentAdmissionWork(t, rendered, local, &[2]manifest.NamedResource{selected, waiting})
	})
}

func recordAdmissionReady(
	mu *sync.Mutex,
	ready map[manifest.NamedResource]bool,
	settled chan struct{},
	id manifest.NamedResource,
) {
	mu.Lock()
	if !ready[id] {
		ready[id] = true
		if len(ready) == 2 {
			close(settled)
		}
	}
	mu.Unlock()
}

func assertIndependentAdmissionWork(
	t *testing.T,
	rendered []Rendered,
	local manifest.TreeSide,
	ids *[2]manifest.NamedResource,
) {
	t.Helper()
	selected, waiting := ids[0], ids[1]
	assert.Equal(
		t,
		workCounts(
			rendered[local].Result.Work,
			selected,
			manifest.WorkEvaluation,
		),
		manifest.WorkCounts{
			Attempts:  1,
			Completed: 1,
		},
	)
	assert.Equal(
		t,
		workCounts(
			rendered[local].Result.Work,
			waiting,
			manifest.WorkHelm,
		),
		manifest.WorkCounts{
			Attempts:  1,
			Completed: 1,
		},
	)
	for _, side := range rendered {
		for recordIndex := range side.Result.Work {
			record := &side.Result.Work[recordIndex]
			assert.Equal(t, record.Key.Tree, side.ID)
		}
	}
}
