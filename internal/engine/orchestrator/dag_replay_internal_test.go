package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/google/go-cmp/cmp"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/admissiontest"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestDAG_ParallelRenderedReplayConverges(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "kustomization.yaml", manifesttest.Resources("flux/source.yaml", "flux/ks.yaml"))
	app := testutil.HelmRelease("app", "flux-system", "charts/app", manifest.BootstrapSourceID)
	app.Spec.Interval.Duration = 10 * time.Minute
	app.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: "ConfigMap", Name: "shared-values-aaaaaaaaaa"}}
	hr := manifesttest.YAML(app)
	testutil.WriteFile(
		t,
		dir,
		"flux/source.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository("flux-system", "flux-system", "https://example.test/cluster.git"),
		),
	)
	appsInput := dagOwner("apps", "apps", "")
	appsInput.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"GREETING": "hello"}}
	testutil.WriteFile(t, dir, "flux/ks.yaml", manifesttest.YAML(appsInput))
	testutil.WriteFile(t, dir, "apps/kustomization.yaml", manifesttest.Resources("hr.yaml", "values.yaml"))
	testutil.WriteFile(t, dir, "apps/hr.yaml", hr)
	testutil.WriteManifests(
		t,
		dir,
		"apps/values.yaml",
		manifesttest.ConfigMap(
			"flux-system",
			"shared-values-aaaaaaaaaa",
			map[string]string{"values.yaml": manifesttest.YAML(map[string]string{"greeting": "${GREETING}"})},
		),
	)
	testutil.WriteFile(t, dir, "charts/app/Chart.yaml", manifesttest.ChartMetadata("app", "0.1.0"))
	// A chart may emit Flux resources; replaying its own unchanged HR
	// must not request another reconcile while that HR is running.
	testutil.WriteFile(t, dir, "charts/app/templates/hr.yaml", hr)
	testutil.WriteFile(
		t,
		dir,
		"charts/app/templates/cm.yaml",
		manifesttest.YAML(
			manifesttest.ConfigMap("flux-system", "greeting", map[string]string{"greeting": "{{ .Values.greeting }}"}),
		),
	)
	testutil.WriteManifests(
		t,
		dir,
		"charts/app/templates/bare.yaml",
		manifesttest.ConfigMap("", "bare", map[string]string{"value": "retained"}),
	)
	o, err := newTestOrchestrator(
		t,
		Tree{Path: dir, RepoRoot: dir, SelfURLs: []string{"https://example.test/cluster.git"}},
		Config{CacheDir: t.TempDir(), Concurrency: 2},
	)
	assert.FatalIf(t, err != nil, "%v", err)
	res, err := o.render(t.Context(), t)
	assert.FatalIf(t, err != nil, "Render must converge: %v", err)
	assert.FatalIf(t, len(res.Failed) != 0, "Render failures: %v", res.Failed)

	for _, id := range []manifest.NamedResource{testutil.KustomizationID("flux-system", "apps"), testutil.HelmReleaseID("flux-system", "app")} {
		info, ok := o.store.GetStatus(id)
		assert.FatalIf(
			t,
			!ok || info.Status != store.StatusReady,
			"%s status = (%+v, %v), want Ready",
			id,
			info,
			ok,
		)
	}
	cm, ok := o.store.Get[*manifest.ConfigMap](
		manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "greeting"},
	)
	assert.FatalIf(t, !ok || cm.Data["greeting"] != "hello", "shared values were not rendered: %+v", cm)
	ksArt := o.store.GetArtifact(testutil.KustomizationID("flux-system", "apps"), store.ArtifactContent).(*store.Emission)
	var originalValues map[string]any
	var childDoc map[string]any
	for i, doc := range ksArt.Manifests {
		if manifest.DocKind(doc.Document) == manifest.KindHelmRelease {
			childDoc = doc.Document
		}
		if manifest.DocMetadata(doc.Document).Name == "shared-values-aaaaaaaaaa" {
			originalValues = ksArt.Originals[i]
		}
	}
	assert.Diff(
		t,
		originalValues["data"],
		map[string]any{"values.yaml": manifesttest.YAML(map[string]string{"greeting": "${GREETING}"})},
	)
	assert.FatalIf(t, childDoc == nil, "%v", "bare release document missing")
	metadata := manifest.DocMetadata(childDoc)
	ns := metadata.Namespace
	assert.FatalIf(t, ns != "flux-system", "release document namespace = %q", ns)
	hrID := testutil.HelmReleaseID("flux-system", "app")
	childBefore := manifest.DeepCopyMap(childDoc)
	hrArt := o.store.GetArtifact(hrID, store.ArtifactContent).(*store.Emission)
	retained := make([]map[string]any, len(hrArt.Manifests))
	for i, doc := range hrArt.Manifests {
		retained[i] = manifest.DeepCopyMap(doc.Document)
		{
			metadata2 := manifest.DocMetadata(doc.Document)
			name, localNs := metadata2.Name, metadata2.Namespace
			assert.FatalIf(
				t,
				name == "bare" && localNs != hrID.Namespace,
				"bare chart namespace = %q, want %q",
				localNs,
				hrID.Namespace,
			)
		}
	}
	bare := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: hrID.Namespace, Name: "bare"}
	assert.FatalIf(t, o.store.GetObject(bare) == nil, "%v", "bare chart child lost release namespace identity")
	o.store.DeleteObject(bare)
	publishDocuments(
		o.ksc.Controller,
		testutil.KustomizationID("flux-system", "apps"),
		testutil.DocumentMaps(ksArt.Manifests),
		manifest.ParseDocOptions{DefaultNamespace: "flux-system"},
	)
	publishDocumentsResult1 := publishDocuments(
		o.hrc.Controller,
		hrID,
		testutil.DocumentMaps(hrArt.Manifests),
		manifest.ParseDocOptions{DefaultNamespace: hrID.Namespace},
	)
	_, replay := publishDocumentsResult1.Children, publishDocumentsResult1.Documents
	assert.FatalIf(t, o.store.GetObject(bare) == nil, "%v", "replay lost release namespace identity")
	next, err := testutil.DecodeDocs(
		strings.NewReader(manifesttest.YAML(manifesttest.ConfigMap("other", "next", nil))),
	)
	assert.FatalIf(t, err != nil, "%v", err)
	_, err = manifest.ParseDoc(next[0], manifest.ParseDocOptions{DefaultNamespace: ""})
	assert.FatalIf(t, err != nil, "%v", err)
	manifest.ReleaseDoc(next[0])
	{
		delta := cmp.Diff(childBefore, childDoc)
		assert.FatalIf(t, delta != "", "replay changed bare release (-want +got):\n%s", delta)
	}
	{
		delta := cmp.Diff(retained, replay)
		assert.FatalIf(t, delta != "", "replay changed retained documents (-want +got):\n%s", delta)
	}
	metadata3 := manifest.DocMetadata(childDoc)
	ns = metadata3.Namespace
	assert.FatalIf(t, ns != "flux-system", "replay release namespace %q", ns)
}

func dagOwner(name, path, dependency string) *kustomizev1.Kustomization {
	owner := manifesttest.KustomizationFrom(
		"flux-system",
		name,
		"./"+path,
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	if dependency != "" {
		owner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: dependency}}
	}
	return owner
}

// TestDAG_RenderEmittedDependencyResolves is the KS-A2 scenario: a consumer
// dependsOn a Kustomization that does not exist on disk but is emitted by
// another KS's render of a REMOTE resources: URL. The dag scheduler must
// discover the render-emitted dependency and resolve the consumer Ready —
// exactly the case a static dangling-dep oracle could not see.
func TestDAG_RenderEmittedDependencyResolves(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	producedOwner := dagOwner("produced", "produced", "")
	producedOwner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "ready", Namespace: "${TEAM}"}}
	produced := manifesttest.YAML(producedOwner)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(produced))
	}))
	t.Cleanup(srv.Close)
	producerInput := dagOwner("producer", "producer", "")
	producerInput.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"TEAM": "shared"}}
	testutil.WriteFile(t, dir, "flux/producer.yaml", manifesttest.YAML(producerInput))
	testutil.WriteFile(t, dir, "flux/consumer.yaml", manifesttest.YAML(dagOwner("consumer", "consumer", "produced")))
	testutil.WriteFile(t, dir, "producer/kustomization.yaml", manifesttest.Resources(srv.URL+"/produced.yaml"))
	testutil.WriteFile(t, dir, "consumer/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		t,
		dir,
		"consumer/cm.yaml",
		manifesttest.ConfigMap("", "consumer", map[string]string{"k": "v"}),
	)
	testutil.WriteFile(t, dir, "produced/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		t,
		dir,
		"produced/cm.yaml",
		manifesttest.ConfigMap("", "produced", map[string]string{"k": "v"}),
	)

	testutil.WriteManifests(t, dir, "flux/ready.yaml", manifesttest.Kustomization("shared", "ready", "./ready"))
	testutil.WriteFile(t, dir, "ready/kustomization.yaml", manifesttest.Resources())
	o, err := newTestOrchestrator(t, Tree{Path: dir}, Config{Concurrency: 4})
	assert.FatalIf(t, err != nil, "New: %v", err)
	{
		err := o.bootstrap(t.Context())
		assert.FatalIf(t, err != nil, "Bootstrap: %v", err)
	}
	{
		msg, ok := capturedPreflight(o.store, testutil.KustomizationID("flux-system", "consumer"))
		assert.FatalIf(t, ok, "consumer should wait for rendered dependency, not fail preflight: %s", msg)
	}
	{
		err := o.run(t.Context())
		assert.FatalIf(t, err != nil, "Run: %v", err)
	}
	for _, name := range []string{"produced", "consumer", "producer"} {
		info, ok := o.store.GetStatus(testutil.KustomizationID("flux-system", name))
		assert.FatalIf(
			t,
			!ok || info.Status != store.StatusReady,
			"%s status = (%+v, %v), want Ready under dag",
			name,
			info,
			ok,
		)
	}
	ready, ok := o.store.GetStatus(testutil.KustomizationID("shared", "ready"))
	assert.Equal(t, ok, true)
	assert.Equal(t, ready.Status, store.StatusReady)
	child := o.store.GetObject(testutil.KustomizationID("flux-system", "produced")).(*manifest.Kustomization)
	assert.Equal(t, child.DependsOn[0].Name, "ready")
	assert.Equal(t, child.DependsOn[0].Namespace, "shared")

	t.Run("escaped namespace", func(t *testing.T) {
		t.Parallel()
		escapedRoot := t.TempDir()
		testutil.CopyTree(t, dir, escapedRoot)
		escapedBody := strings.Replace(produced, "${TEAM}", "$${TEAM}", 1)
		escapedServer := httptest.NewServer(
			http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(escapedBody)) }),
		)
		t.Cleanup(escapedServer.Close)
		testutil.WriteFile(
			t,
			escapedRoot,
			"producer/kustomization.yaml",
			manifesttest.Resources(escapedServer.URL+"/produced.yaml"),
		)
		escaped, err := newTestOrchestrator(t, Tree{Path: escapedRoot}, Config{Concurrency: 2})
		assert.NoError(t, err)
		result, _ := escaped.render(t.Context(), t)
		id := testutil.KustomizationID("flux-system", "produced")
		child := escaped.store.GetObject(id).(*manifest.Kustomization)
		assert.Equal(t, child.DependsOn[0].Namespace, "${TEAM}")
		assert.Equal(t, result.Failed[id].Status, store.StatusFailed)
		assert.Equal(t, strings.Contains(result.Failed[id].String(), "${TEAM}/ready"), true)
	})
}

// TestDAG_DanglingDependencyCascadesAndTerminates verifies the structural
// fixpoint terminator: a chain leaf→(absent) fails "dependency not found" and
// its consumer cascades with the leaf's terminal message — without riding any
// timeout. The bounded context proves termination is structural, not timed.
func TestDAG_DanglingDependencyCascadesAndTerminates(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// leaf dependsOn a Kustomization that is never defined or emitted; mid
	// dependsOn leaf.
	testutil.WriteFile(t, dir, "flux/leaf.yaml", manifesttest.YAML(dagOwner("leaf", "leaf", "ghost")))
	testutil.WriteFile(t, dir, "flux/mid.yaml", manifesttest.YAML(dagOwner("mid", "mid", "leaf")))
	testutil.WriteFile(t, dir, "leaf/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, dir, "leaf/cm.yaml", manifesttest.ConfigMap("", "leaf", map[string]string{"k": "v"}))
	testutil.WriteFile(t, dir, "mid/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, dir, "mid/cm.yaml", manifesttest.ConfigMap("", "mid", map[string]string{"k": "v"}))

	o, err := newTestOrchestrator(t, Tree{Path: dir}, Config{Concurrency: 4})
	assert.FatalIf(t, err != nil, "New: %v", err)
	// A short bounded context: the structural fixpoint must terminate well
	// within it. A regression that reintroduces a
	// blocking wait would hit this deadline.
	ctx, cancel := context.WithTimeout(context.Background(), 20_000_000_000) // 20s ceiling
	defer cancel()
	res, _ := o.render(ctx, t)
	assert.FatalIf(t, res == nil, "%v", "Render returned nil result")
	leafInfo, ok := res.Failed[testutil.KustomizationID("flux-system", "leaf")]
	assert.FatalIf(
		t,
		!ok || !strings.Contains(leafInfo.String(), "dependency not found"),
		"leaf: want FAILED 'dependency not found', got %+v (ok=%v)",
		leafInfo,
		ok,
	)
	midInfo, ok := res.Failed[testutil.KustomizationID("flux-system", "mid")]
	assert.FatalIf(
		t,
		!ok || !strings.Contains(midInfo.String(), "leaf"),
		"mid: want FAILED cascading leaf's failure, got %+v (ok=%v)",
		midInfo,
		ok,
	)
}

func TestDAG_SelectorResourceSetChain(t *testing.T) {
	t.Parallel()

	const depth = 40
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "ks.yaml", manifesttest.YAML(dagOwner("apps", "apps", "")))
	testutil.WriteFile(t, dir, "apps/kustomization.yaml", manifesttest.Resources("sets.yaml", "seed.yaml"))
	provider := func(stage int) *fluxopv1.ResourceSetInputProvider {
		return &fluxopv1.ResourceSetInputProvider{
			Name:      fmt.Sprintf("provider-%02d", stage),
			Namespace: "flux-system",
			Labels:    map[string]string{"stage": strconv.Itoa(stage)},
			Spec: fluxopv1.ResourceSetInputProviderSpec{
				Type:          fluxopv1.InputProviderStatic,
				DefaultValues: manifesttest.SetInput(map[string]any{"value": "ready"}),
			},
		}
	}
	testutil.WriteManifests(t, dir, "apps/seed.yaml", provider(0))
	widget := func(name string) *metav1.PartialObjectMetadata {
		return &metav1.PartialObjectMetadata{APIVersion: "example.com/v1", Kind: "Widget", Name: name}
	}
	foreign := []fluxopv1.InputProviderReference{
		{APIVersion: "example.test/v1"},
		{APIVersion: corev1.SchemeGroupVersion.String()},
		{Kind: manifest.KindResourceSet},
	}
	sets := make([]runtime.Object, 0, depth+len(foreign))
	for i := range depth {
		proof := widget(fmt.Sprintf("proof-%02d", i+1))
		proof.Namespace = "flux-system"
		set := selectedResources(
			proof.Namespace,
			fmt.Sprintf("stage-%02d", i),
			provider(i).Labels,
			provider(i+1),
			proof,
		)
		ref := &set.Spec.InputsFrom[0]
		if i == 0 {
			ref.Kind = ""
		} else {
			ref.APIVersion = fluxopv1.GroupVersion.String()
		}
		sets = append(sets, set)
	}
	for i, ref := range foreign {
		set := selectedResources(
			"flux-system",
			fmt.Sprintf("foreign-%d", i),
			provider(0).Labels,
			widget(fmt.Sprintf("forbidden-%d", i)),
		)
		ref.Selector = set.Spec.InputsFrom[0].Selector
		set.Spec.InputsFrom[0] = ref
		sets = append(sets, set)
	}
	testutil.WriteManifests(t, dir, "apps/sets.yaml", sets...)
	var previous []byte
	for range 2 {
		renderedSingleton1, err := renderTreesForTest(t.Context(), t,
			[]Tree{{Path: dir, RepoRoot: dir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
			Config{CacheDir: t.TempDir(), Concurrency: 2},
		)
		assert.FatalIf(t, len(renderedSingleton1) != 1, "missing render: %v", err)
		o := renderedSingleton1[0].Orchestrator
		res := renderedSingleton1[0].Result
		assert.FatalIf(t, err != nil || len(res.Failed) != 0,
			"selector chain failed: error=%v failures=%v", err, res.Failed)

		for i := range depth + 1 {
			nid := manifest.NamedResource{
				Group:     fluxopv1.GroupVersion.Group,
				Kind:      manifest.KindResourceSetInputProvider,
				Namespace: "flux-system",
				Name:      fmt.Sprintf("provider-%02d", i),
			}
			{
				_, ok := o.store.Get[*manifest.ResourceSetInputProvider](nid)
				assert.FatalIf(t, !ok, "missing chain output %s", nid)
			}
		}
		{
			count := len(
				o.store.ListObjects(manifest.FluxOperatorDomain, manifest.KindResourceSetInputProvider),
			)
			assert.FatalIf(t, count != depth+1, "provider count=%d, want %d", count, depth+1)
		}
		proofs := 0
		for _, doc := range outputByParent(res.Manifests)[testutil.KustomizationID("flux-system", "apps")] {
			if doc["kind"] == "Widget" {
				proofs++
			}
		}
		assert.FatalIf(t, proofs != depth, "rendered provider proofs=%d, want %d", proofs, depth)
		output, err := json.Marshal(outputByParent(res.Manifests)[testutil.KustomizationID("flux-system", "apps")])
		assert.FatalIf(t, err != nil, "%v", err)
		assert.FatalIf(t, previous != nil && !bytes.Equal(previous, output), "%v", "repeated render bytes differ")
		previous = output
	}
}

func TestDAG_SeedAdmissionPreservesSourceReaders(t *testing.T) {
	t.Parallel()
	for _, supplied := range []bool{false, true} {
		t.Run(fmt.Sprintf("supplied_%t", supplied), func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			o, err := newTestOrchestrator(
				t,
				Tree{Path: root, RepoRoot: root},
				Config{RecordWork: true, CacheDir: t.TempDir(), Concurrency: 2},
			)
			assert.FatalIf(t, err != nil, "%s", err)

			t.Cleanup(func() {
				o.stop()
			})
			source := &manifest.GitRepository{Name: "ignored", Namespace: "flux-system"}
			consumer := &manifest.Kustomization{Name: "consumer", Namespace: "flux-system"}
			o.store.AddObject(consumer)
			if supplied {
				o.store.AddDeclaration(store.Declaration{Obj: source, Role: store.SuppliedDeclaration})
			} else {
				o.store.AddObject(source)
			}
			index := &manifest.DiscoveryIndex{
				Records: map[manifest.NamedResource]manifest.DiscoveryRecord{consumer.Named(): {File: "consumer.yaml"}},
			}
			if supplied {
				index.Records[source.Named()] = manifest.DiscoveryRecord{
					Declaration: source,
					Origin:      manifest.SuppliedDeclaration,
				}
			}
			o.loader, o.selection = admissiontest.New(t,
				admissiontest.Config{
					Changes:   detectChanges(t, []string{"consumer.yaml"}, []string{"consumer.yaml"}),
					Index:     index,
					Inventory: o.store,
					Root:      root,
				})
			admissiontest.Commit(t, o.selection, nil)

			o.configureControllers()
			_, err = o.seedNodes()
			assert.NoError(t, err)
			var reads store.ReadSet
			reads.Init(o.store, consumer.Named(), nil)
			defer reads.Close()
			assert.FatalIf(t, reads.GetObject(source.Named()) != source, "%s", "source metadata is unavailable")

			var execution base.Execution
			execution.Init(o.src.Controller, source.Named())
			defer execution.Close()
			assert.FatalIf(t, execution.Reads.Admitted(), "%s", "unchanged source was admitted")
			assert.FatalIf(
				t,
				!reads.Valid(),
				"%s",
				"initial source admission invalidated a consumer that already captured its metadata",
			)
		})
	}
}

func selectedResources(
	namespace, name string,
	selector map[string]string,
	objects ...runtime.Object,
) *fluxopv1.ResourceSet {
	set := &fluxopv1.ResourceSet{Name: name, Namespace: namespace}
	set.Spec.InputsFrom = []fluxopv1.InputProviderReference{
		{Kind: manifest.KindResourceSetInputProvider, Selector: &metav1.LabelSelector{MatchLabels: selector}},
	}
	set.Spec.ResourcesTemplate = "<< if inputs >>\n" + manifesttest.Manifests(objects...) + "\n<< end >>"
	return set
}
