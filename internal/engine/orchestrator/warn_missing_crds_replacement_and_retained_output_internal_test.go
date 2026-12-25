package orchestrator

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	resourcesetctrl "github.com/home-operations/flate/internal/engine/controllers/resourceset"
	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/admissiontest"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestWarnMissingCRDs_ReplacementAndRetainedOutput(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"unchanged", "remove", "add", "failed gate", "filter remove", "filter add", "dedup"} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			testWarnMissingCRDsReplacementAndRetainedOutputCase(
				t,
				&state,
			)
		},
		)
	}
}

func TestMissingCRDs_SharedWarningsAndOutput(t *testing.T) {
	t.Parallel()

	var first *Result
	cache := t.TempDir()
	dir := t.TempDir()
	testutil.GitInit(t, dir)
	for range 2 {
		testutil.WriteFile(t, dir, "flux/ks.yaml", manifesttest.YAML(dagOwner("apps", "apps", "")))
		testutil.WriteFile(t, dir, "apps/kustomization.yaml", manifesttest.Resources("sets.yaml"))
		names := []string{"z", "a", "unrelated"}
		sets := make([]runtime.Object, 0, len(names))
		for _, name := range names {
			widget := &unstructured.Unstructured{
				Object: manifesttest.Document(
					&metav1.PartialObjectMetadata{
						APIVersion: "example.com/v1",
						Kind:       "Widget",
						Name:       name,
						Namespace:  "flux-system",
					},
				),
			}
			assert.NoError(t, unstructured.SetNestedField(widget.Object, name, "spec", "value"))
			set := &fluxopv1.ResourceSet{Name: name, Namespace: "flux-system"}
			set.Spec.Resources = []*apix.JSON{manifesttest.JSON(widget)}
			if name != "unrelated" {
				for _, dep := range []string{"z.example.com", "a.example.com", "a.example.com"} {
					set.Spec.DependsOn = append(
						set.Spec.DependsOn,
						fluxopv1.Dependency{
							APIVersion: apix.SchemeGroupVersion.String(),
							Kind:       manifest.KindCustomResourceDefinition,
							Name:       dep,
						},
					)
				}
			}
			sets = append(sets, set)
		}
		testutil.WriteManifests(t, dir, "apps/sets.yaml", sets...)
		renderedSingleton2, err := renderTreesForTest(t.Context(), t,
			[]Tree{{Path: dir, RepoRoot: dir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
			Config{CacheDir: cache, Concurrency: 2, AllowMissingKinds: []string{manifest.KindCustomResourceDefinition}},
		)
		assert.FatalIf(t, len(renderedSingleton2) != 1, "missing render: %v", err)
		o := renderedSingleton2[0].Orchestrator
		res := renderedSingleton2[0].Result
		assert.FatalIf(t, err != nil, "%v", err)
		want := slices.Grow([]manifest.Warning{}, 2-0)
		for _, name := range []string{"a.example.com", "z.example.com"} {
			crd := manifest.NamedResource{
				Group: apix.GroupName,
				Kind:  manifest.KindCustomResourceDefinition,
				Name:  name,
			}
			want = append(
				want,
				manifest.Warning{
					Resource: crd,
					Subject:  manifest.DiagnosticFor(crd, nil),
					Related: []manifest.NamedResource{
						{
							Group:     fluxopv1.GroupVersion.Group,
							Kind:      manifest.KindResourceSet,
							Namespace: "flux-system",
							Name:      "a",
						},
						{
							Group:     fluxopv1.GroupVersion.Group,
							Kind:      manifest.KindResourceSet,
							Namespace: "flux-system",
							Name:      "z",
						},
					},
					Category: manifest.WarnMissingCRD,
					Count:    1,
					Message:  "CRD " + crd.String() + " absent from offline inputs; accepted for ResourceSet.fluxcd.controlplane.io/flux-system/a, ResourceSet.fluxcd.controlplane.io/flux-system/z",
				},
			)
		}
		assert.Diff(t, res.Warnings, want)
		for _, name := range []string{"a", "z", "unrelated"} {
			id := manifest.NamedResource{
				Group:     fluxopv1.GroupVersion.Group,
				Kind:      manifest.KindResourceSet,
				Namespace: "flux-system",
				Name:      name,
			}
			status, ok := o.store.GetStatus(id)
			assert.Equal(t, ok, true)
			assert.Equal(t, status.Status, store.StatusReady)
			art, ok := o.store.GetArtifact(id, store.ArtifactContent).(*store.Emission)
			assert.FatalIf(t, !ok || len(art.Manifests) != 1, "%s artifact=%+v", id, art)
			raw, ok := o.store.GetObject(manifest.NamedResource{Group: "example.com", Kind: "Widget", Namespace: "flux-system", Name: name}).(*manifest.RawObject)
			assert.FatalIf(t, !ok, "missing emitted Widget/%s", name)
			assert.Diff(t, raw.Spec, map[string]any{"value": name})
		}
		if first == nil {
			first = res
		} else {
			assert.Diff(t, outputByParent(res.Manifests), outputByParent(first.Manifests))
			assert.Diff(t, res.Warnings, first.Warnings)
		}
	}
}

func testWarnMissingCRDsReplacementAndRetainedOutputCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	s := store.New()
	tasks := task.NewBounded(2)
	o := &Orchestrator{
		store: s,
		cfg: treeConfig{
			Config: Config{missing: depwait.NewMissingPolicy([]string{manifest.KindCustomResourceDefinition})},
			Tree:   Tree{},
		},
	}
	parent := testutil.KustomizationID("flux-system", "parent")
	s.UpdateStatus(parent, store.StatusInfo{Status: store.StatusReady, Reason: "", Message: ""})
	opts := base.Options{Missing: o.cfg.missing}
	c := resourcesetctrl.New(s, tasks, nil)
	c.Configure(opts)
	c.StartLifecycle()

	t.Cleanup(tasks.BlockTillDone)
	crd := fluxopv1.Dependency{
		APIVersion: apix.SchemeGroupVersion.String(),
		Kind:       manifest.KindCustomResourceDefinition,
		Name:       "widgets.example.com",
	}
	widget := &unstructured.Unstructured{
		Object: manifesttest.Document(
			&metav1.PartialObjectMetadata{APIVersion: "example.com/v1", Kind: "Widget", Name: "old"},
		),
	}
	widget.Object["spec"] = map[string]any{"value": "old"}
	rs := &manifest.ResourceSet{
		Name:              "app",
		Namespace:         "ns",
		ResourcesTemplate: manifesttest.YAML(widget),
	}
	if (*testCaseInput) != "add" && (*testCaseInput) != "filter add" {
		rs.DependsOn = []fluxopv1.Dependency{crd}
	}
	for _, dep := range rs.DependsOn {
		manifest.KindOf(&manifest.RawObject{APIVersion: dep.APIVersion, Kind: dep.Kind}).Namespaced()
	}
	s.AddObject(rs)
	initial := c.ReconcileNode(t.Context(), rs.Named(), manifest.DrainCascade, schedule.Result{})
	assert.FatalIf(t, initial.Outcome() == schedule.Blocked,
		"initial render blocked: %v", initial.Blocked)

	t.Cleanup(initial.Close)
	before := s.GetArtifact(rs.Named(), store.ArtifactContent)
	fresh := *rs
	fresh.ResourceSetSpec = *rs.DeepCopy()
	switch *testCaseInput {
	case "remove", "filter remove":
		fresh.DependsOn = nil
	case "add", "filter add":
		fresh.DependsOn = []fluxopv1.Dependency{crd}
	case "failed gate":
		fresh.DependsOn = append(
			fresh.DependsOn,
			fluxopv1.Dependency{
				APIVersion: manifest.CoreAPIVersion,
				Kind:       manifest.KindConfigMap,
				Name:       "missing",
			},
		)
	}
	if (*testCaseInput) == "remove" || (*testCaseInput) == "add" {
		fresh.ResourcesTemplate = strings.ReplaceAll(rs.ResourcesTemplate, "old", "new")
	}
	for _, dep := range fresh.DependsOn {
		manifest.KindOf(&manifest.RawObject{APIVersion: dep.APIVersion, Kind: dep.Kind}).Namespaced()
	}
	s.AddObject(&fresh)
	if strings.HasPrefix((*testCaseInput), "filter") {
		opts.Loader, opts.Session = admissiontest.New(
			t,
			admissiontest.Config{Changes: detectChanges(t, nil, nil), Index: indexForTest(nil), Inventory: s, Root: ""},
		)
		admissiontest.Commit(t, opts.Session, nil)

		c = resourcesetctrl.New(s, tasks, nil)
		c.Configure(opts)
		c.StartLifecycle()

		s.SetIncluded(rs.Named(), false, 0)
	}
	publications := 0
	u := s.AddListener(store.EventArtifactUpdated, func(manifest.NamedResource, any) { publications++ }, false)
	defer u()
	current := c.ReconcileNode(t.Context(), rs.Named(), manifest.DrainCascade, schedule.Result{})
	assert.FatalIf(t, current.Outcome() == schedule.Blocked,
		"final render blocked: %v", current.Blocked)

	initial.Retire()
	t.Cleanup(current.Close)
	info, _ := s.GetStatus(rs.Named())
	wantStatus := store.StatusReady
	if (*testCaseInput) == "failed gate" {
		wantStatus = store.StatusFailed
		assert.FatalIf(
			t,
			!strings.Contains(info.Message, "dependency not found"),
			"primary error missing: %+v",
			info,
		)
	}
	assert.Equal(t, info.Status, wantStatus)
	if (*testCaseInput) == "dedup" {
		accepted := s.GetArtifact(rs.Named(), store.ArtifactContent).(*store.Emission)
		assert.Diff(t, accepted.Manifests, before.(*store.Emission).Manifests)
	}
	wantPublications := 1
	if (*testCaseInput) == "unchanged" || (*testCaseInput) == "dedup" {
		wantPublications = 0
	}
	o.warnMissingCRDs()
	assert.Equal(t, publications, wantPublications)
	wantWarnings := 1
	if (*testCaseInput) == "remove" || strings.HasPrefix((*testCaseInput), "filter") ||
		(*testCaseInput) == "failed gate" {
		wantWarnings = 0
	}
	assert.Equal(t, len(s.Warnings()), wantWarnings)
	if wantWarnings == 1 {
		assert.Equal(t, s.Warnings()[0].Count, 1)
	}
	var wantRequired []manifest.NamedResource
	if (*testCaseInput) == "unchanged" || (*testCaseInput) == "add" || (*testCaseInput) == "dedup" {
		wantRequired = []manifest.NamedResource{{Group: apix.GroupName, Kind: crd.Kind, Name: crd.Name}}
	}
	if (*testCaseInput) == "failed gate" {
		wantRequired = []manifest.NamedResource{
			{Kind: manifest.KindConfigMap, Namespace: "ns", Name: "missing"},
			{Group: apix.GroupName, Kind: crd.Kind, Name: crd.Name},
		}
	}
	assert.Diff(
		t,
		slices.SortedFunc(maps.Keys(maps.Collect(s.RequiredInputs(rs.Named()))), manifest.NamedResource.Compare),
		wantRequired,
	)
	assertRetainedCRDManifests(t, s, rs, testCaseInput)
}

func assertRetainedCRDManifests(t *testing.T, s *store.Store, rs *manifest.ResourceSet, testCaseInput *string) {
	t.Helper()
	_, _, accepted := s.GetEmission(rs.Named())
	raw := accepted.Manifests
	wantNames := []string{"old"}
	if strings.HasPrefix((*testCaseInput), "filter") || (*testCaseInput) == "failed gate" {
		wantNames = []string{}
	}
	if (*testCaseInput) == "remove" || (*testCaseInput) == "add" {
		wantNames = []string{"new"}
	}
	names := slices.Grow([]string{}, len(raw)-0)
	for _, doc := range raw {
		metadata := manifest.DocMetadata(doc.Document)
		name, ns := metadata.Name, metadata.Namespace
		names = append(names, name)
		assert.Equal(t, ns, "")
		assert.Equal(t, doc.Document["spec"].(map[string]any)["value"].(string), name)
	}
	slices.Sort(names)
	slices.Sort(wantNames)
	assert.Diff(t, names, wantNames)
}
