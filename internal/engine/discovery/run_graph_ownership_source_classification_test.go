package discovery_test

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/google/go-cmp/cmp"

	"github.com/home-operations/flate/internal/engine/discovery"
	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/admissiontest"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRun_GraphOwnershipSourceClassification(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"bootstrap", "self", "self_unavailable", "external", "external_ancestor", "missing_oci", "missing_bucket", "declared_oci", "declared_bucket"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			testRunGraphOwnershipSourceClassificationCase(
				t,
				&scenario,
			)
		},
		)
	}
}

func TestRun_ValuesFromOnlyChangeSelectsConsumer(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ namespace, apiVersion string }{
		{"apps", "v1"}, {"other", "v1"}, {"apps", "foreign.example/v1"},
	} {
		t.Run(tc.namespace+"/"+tc.apiVersion, func(t *testing.T) {
			t.Parallel()
			ns := tc.namespace
			root := t.TempDir()
			for _, file := range []struct{ path, body string }{
				{"flux/producer.yaml", manifesttest.YAML(manifesttest.Kustomization("flux-system", "producer", "./producer"))},
				{"flux/consumer.yaml", manifesttest.YAML(manifesttest.Kustomization("flux-system", "consumer", "./consumer"))},
				{"producer/kustomization.yaml", manifesttest.YAML(types.Kustomization{Namespace: "apps", Resources: []string{"values.yaml"}})},
				{"producer/values.yaml", manifesttest.YAML(&corev1.ConfigMap{APIVersion: tc.apiVersion, Kind: manifest.KindConfigMap, Name: "values", Data: map[string]string{"values.yaml": "fixture"}})},
				{"consumer/kustomization.yaml", manifesttest.YAML(types.Kustomization{Namespace: ns, Resources: []string{"hr.yaml"}})},
				{"consumer/hr.yaml", manifesttest.YAML(&helmv2.HelmRelease{Name: "consumer", Spec: helmv2.HelmReleaseSpec{ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "chart", Namespace: "flux-system"}, ValuesFrom: []helmv2.ValuesReference{{Kind: "ConfigMap", Name: "values"}}}})},
			} {
				testutil.WriteFile(t, root, file.path, file.body)
			}
			st := store.New()
			res, err := discovery.Run(
				t.Context(),
				testConfig(t, discovery.Config{Path: filepath.Join(root, "flux"), RepoRoot: root, Store: st}),
			)
			assert.FatalIf(t, err != nil, "%v", err)
			filter := admissiontest.Decision(
				t,
				admissiontest.Config{
					Changes:   detectChanges(t, []string{"producer/values.yaml"}, []string{"producer/values.yaml"}),
					Index:     res.Index,
					Inventory: st,
					Root:      "",
				},
			)
			id := testutil.HelmReleaseID(ns, "consumer")
			{
				got := filter.Reconcile(id)
				assert.FatalIf(t, got != (ns == "apps" && tc.apiVersion == "v1"), "consumer %s selected=%t", id, got)
			}
		})
	}
}

func TestRun_SubstituteFromOnlyChangeSelectsConsumer(t *testing.T) {
	t.Parallel()
	for _, optional := range []bool{false, true} {
		t.Run(strconv.FormatBool(optional), func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			for _, file := range []struct{ path, body string }{
				{"flux/producer.yaml", manifesttest.YAML(manifesttest.Kustomization("apps", "producer", "./producer"))},
				{"flux/consumer.yaml", manifesttest.YAML(&kustomizev1.Kustomization{Namespace: "apps", Name: "consumer", Spec: kustomizev1.KustomizationSpec{Path: "./consumer", PostBuild: &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: "values", Optional: optional}}}}})},
				{"producer/kustomization.yaml", manifesttest.YAML(types.Kustomization{Namespace: "apps", Resources: []string{"values.yaml"}})},
				{"producer/values.yaml", manifesttest.YAML(manifesttest.ConfigMap("", "values", map[string]string{"VALUE": "fixture"}))},
				{"consumer/kustomization.yaml", manifesttest.Resources()},
			} {
				testutil.WriteFile(t, root, file.path, file.body)
			}
			st := store.New()
			res, err := discovery.Run(
				t.Context(),
				testConfig(t, discovery.Config{Path: filepath.Join(root, "flux"), RepoRoot: root, Store: st}),
			)
			assert.FatalIf(t, err != nil, "%v", err)
			filter := admissiontest.Decision(
				t,
				admissiontest.Config{
					Changes:   detectChanges(t, []string{"producer/values.yaml"}, []string{"producer/values.yaml"}),
					Index:     res.Index,
					Inventory: st,
					Root:      "",
				},
			)
			id := testutil.KustomizationID("apps", "consumer")
			{
				got := filter.Reconcile(id)
				assert.FatalIf(t, !got, "optional=%t consumer selected=%t", optional, got)
			}
		})
	}
}

func TestRun_SourceValuesReaders(t *testing.T) {
	t.Parallel()
	for _, form := range []string{"inline", "chartRef"} {
		t.Run(form, func(t *testing.T) {
			t.Parallel()
			testRunSourceValuesReadersCase(t, &form)
		},
		)
	}
}

//nolint:gocritic // Test configuration MUST share its cache owner with its renderer.
func testConfig(t *testing.T, cfg discovery.Config) discovery.Config {
	t.Helper()
	cfg.Cache = cachetest.New(t, "", cache.New)
	cfg.Trees = kustomize.NewTreeCache(cfg.Cache, nil, task.NewBounded(2))

	return cfg
}

func TestRun_ListOwnedChildren(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "app/kustomization.yaml", manifesttest.Resources("bundle.yaml"))
	demo := testutil.HelmRelease("demo", "apps", "charts/demo", manifest.BootstrapSourceID)
	demo.Spec.Interval.Duration = 0
	testutil.WriteFile(
		t,
		dir,
		"app/bundle.yaml",
		manifesttest.YAML(
			manifesttest.List(
				manifesttest.KustomizationFrom(
					"flux-system",
					"owner",
					"./app",
					manifesttest.GitSource("", "flux-system"),
				),
				demo,
			),
		),
	)
	st := store.New()
	result, err := discovery.Run(
		t.Context(),
		testConfig(t, discovery.Config{Path: filepath.Join(dir, "app"), RepoRoot: dir, Store: st}),
	)
	assert.NoError(t, err)
	id := testutil.HelmReleaseID("apps", "demo")
	owner := testutil.KustomizationID("flux-system", "owner")
	assert.FatalIf(t, !result.Binding.Producer.ReportHidden() || st.GetObject(result.Binding.Producer) == nil,
		"list member replaced the literal entry: %+v",
		result.Binding)

	for _, member := range []manifest.NamedResource{id, owner} {
		record, ok := result.Index.Lookup(member)
		assert.FatalIf(t, !ok || record.Builder != "app/kustomization.yaml" || record.File != record.Builder ||
			record.BuilderOwner != result.Binding.Producer ||
			record.Parent != result.Binding.Producer, "list member lacks entry ownership: %s: %+v", member, record)
		assert.FatalIf(
			t,
			record.Path != "" || record.Authored != (manifest.NamedResource{}) || record.Declaration == nil ||
				record.Declaration.Named() != member,
			"list member lost its prepared declaration provenance: %s: %+v",
			member,
			record,
		)
		assert.FatalIf(t, !slices.ContainsFunc(record.Productions, func(p manifest.Production) bool {
			return p.Owner == result.Binding.Producer && p.Source == result.Binding.Source && p.File == record.Builder
		}), "list member lacks its ordinary entry production: %s: %+v", member, record)
		assert.FatalIf(
			t,
			st.GetObject(member) != nil || st.EmissionOwner(member) != (manifest.NamedResource{}),
			"list member was promoted as an orphan before runtime emission: %s",
			member,
		)
	}
}

func TestRun_StandaloneListPackage(t *testing.T) {
	t.Parallel()
	for _, invalid := range []bool{false, true} {
		t.Run(strconv.FormatBool(invalid), func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			testutil.WriteFile(
				t,
				dir,
				"app/kustomization.yaml",
				manifesttest.YAML(types.Kustomization{Namespace: "apps", Resources: []string{"bundle.yaml"}}),
			)
			body := manifesttest.YAML(
				manifesttest.List(
					manifesttest.KustomizationFrom(
						"",
						"child",
						"./missing",
						manifesttest.GitSource("flux-system", "flux-system"),
					),
				),
			)
			if invalid {
				malformedList := &unstructured.Unstructured{Object: manifesttest.Document(&corev1.List{})}
				malformedList.Object["items"] = []any{"invalid"}
				body = manifesttest.YAML(malformedList)
			}
			testutil.WriteFile(t, dir, "app/bundle.yaml", body)
			st := store.New()
			result, err := discovery.Run(
				t.Context(),
				testConfig(t, discovery.Config{Path: filepath.Join(dir, "app"), RepoRoot: dir, Store: st}),
			)
			if invalid {
				assert.FatalIf(
					t,
					err != nil || result == nil || st.GetObject(result.Binding.Producer) == nil,
					"invalid standalone package = %v, %v",
					result,
					err,
				)
				return
			}
			assert.NoError(t, err)
			id := testutil.KustomizationID("apps", "child")
			record, ok := result.Index.Lookup(id)
			assert.FatalIf(
				t,
				!ok || record.Builder != "app/kustomization.yaml" || record.Parent != result.Binding.Producer,
				"prepared member lacks producer ownership: %+v",
				record,
			)
			assert.FatalIf(
				t,
				st.GetObject(id) != nil || st.EmissionOwner(id) != (manifest.NamedResource{}),
				"%v",
				"preparation published a child before its ordinary producer",
			)
		})
	}
}

func testRunGraphOwnershipSourceClassificationCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	dir := t.TempDir()
	sourceName := "flux-system"
	kind := manifest.KindGitRepository
	if strings.HasSuffix((*testCaseInput), "oci") {
		kind = manifest.KindOCIRepository
	} else if strings.HasSuffix((*testCaseInput), "bucket") {
		kind = manifest.KindBucket
	}
	external := strings.HasPrefix((*testCaseInput), "external") ||
		(*testCaseInput) == "self_unavailable" ||
		strings.HasPrefix((*testCaseInput), "declared_")
	if strings.HasPrefix((*testCaseInput), "self") ||
		strings.HasPrefix((*testCaseInput), "external") {
		sourceName = "source"
		testutil.WriteFile(
			t,
			dir,
			"flux/source.yaml",
			manifesttest.YAML(
				manifesttest.GitRepository("flux-system", "source", "https://example.invalid/cluster.git"),
			),
		)
	}
	ownerPath := "./apps"
	if (*testCaseInput) == "external_ancestor" {
		ownerPath = "."
	}
	testutil.WriteManifests(
		t,
		dir,
		"flux/ks.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"owner",
			ownerPath,
			kustomizev1.CrossNamespaceSourceReference{Kind: kind, Name: sourceName},
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"apps/kustomization.yaml",
		manifesttest.Resources("cm.yaml", "child.yaml", "hr.yaml", "repositories"),
	)
	testutil.WriteFile(
		t,
		dir,
		"apps/repositories/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "repositories", Resources: []string{"repository.yaml"}}),
	)
	testutil.WriteFile(
		t,
		dir,
		"apps/repositories/repository.yaml",
		manifesttest.YAML(
			&sourcev1.HelmRepository{
				Name: "additional",
				Spec: sourcev1.HelmRepositorySpec{URL: "https://fixture.invalid/charts"},
			},
		),
	)

	testutil.WriteManifests(
		t,
		dir,
		"apps/child.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"child",
			"./apps/leaf",
			kustomizev1.CrossNamespaceSourceReference{Kind: kind, Name: sourceName},
		),
	)
	testutil.WriteFile(t, dir, "apps/leaf/kustomization.yaml", manifesttest.Resources())
	testutil.WriteManifests(
		t,
		dir,
		"apps/hr.yaml",
		&helmv2.HelmRelease{
			Name:      "release",
			Namespace: "flux-system",
			Spec: helmv2.HelmReleaseSpec{
				ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "chart"},
			},
		},
	)
	testutil.WriteManifests(
		t,
		dir,
		"apps/cm.yaml",
		manifesttest.ConfigMap("flux-system", "config", map[string]string{"value": "fixture"}),
	)
	cfg := testConfig(t, discovery.Config{
		Path:     filepath.Join(dir, "flux"),
		RepoRoot: dir,
		Store:    store.New(),
	})
	var authored manifest.BaseManifest
	if strings.HasPrefix((*testCaseInput), "declared_") {
		spec := map[string]any{
			"url":    "oci://registry.invalid/artifact",
			"ignore": "excluded/",
			"ref":    map[string]any{"tag": "stable"},
		}
		if kind == manifest.KindBucket {
			spec = map[string]any{
				"endpoint":   "minio.invalid",
				"bucketName": "actual-bucket",
				"prefix":     "published/",
				"ignore":     "excluded/",
			}
		}
		var err error
		declaration2 := manifesttest.Document(
			&metav1.PartialObjectMetadata{
				APIVersion: manifest.SourceDomain + "/v1",
				Kind:       kind,
				Name:       sourceName,
				Namespace:  "flux-system",
			},
		)
		declaration2["spec"] = spec
		parsed, parsedErr := manifest.ParseDoc(
			declaration2,
			manifest.ParseDocOptions{},
		)
		authored, err = parsed.Object, parsedErr
		assert.FatalIf(t, err != nil, "%v", err)
		cfg.Store.AddObject(authored)
	}
	authoredContent := manifest.Fingerprint(authored)

	foreignSource := &manifest.RawObject{
		APIVersion: "foreign.example/v1",
		Kind:       kind,
		Namespace:  "flux-system",
		Name:       sourceName,
	}
	foreignOwner := &manifest.RawObject{
		APIVersion: "foreign.example/v1",
		Kind:       manifest.KindKustomization,
		Namespace:  "flux-system",
		Name:       "owner",
		Spec:       map[string]any{"path": "./shared"},
	}
	for _, object := range []manifest.BaseManifest{foreignSource, foreignOwner} {
		cfg.Store.AddObject(object)
	}
	if strings.HasPrefix((*testCaseInput), "self") {
		cfg.SelfURLs = []string{"https://example.invalid/cluster.git"}
	}
	if (*testCaseInput) == "self_unavailable" {
		testutil.WriteFile(
			t,
			dir,
			"flux/source.yaml",
			manifesttest.YAML(
				&sourcev1.GitRepository{
					Name:      "source",
					Namespace: "flux-system",
					Spec: sourcev1.GitRepositorySpec{
						URL:       "https://example.invalid/cluster.git",
						Reference: &sourcev1.GitRepositoryRef{Name: "refs/tags/unavailable"},
					},
				},
			),
		)
	}
	res, err := discovery.Run(t.Context(), cfg)
	assert.FatalIf(t, err != nil, "%v", err)
	assert.FatalIf(t, cfg.Store.GetObject(foreignSource.Named()) != foreignSource ||
		cfg.Store.GetArtifact(
			foreignSource.Named(),
			store.ArtifactContent,
		) != nil, "%v", "foreign source acquired the bootstrap alias")
	{
		_, indexed := res.Index.Lookup(foreignOwner.Named())
		assert.FatalIf(t, indexed, "%v", "foreign owner borrowed a real claim")
	}
	repository := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindHelmRepository,
		Namespace: "repositories",
		Name:      "additional",
	}
	{
		_, indexed := res.Index.Lookup(repository)
		assert.Equal(t, indexed, !external)
	}

	if strings.HasPrefix(*testCaseInput, "missing_") {
		id := manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      kind,
			Namespace: "flux-system",
			Name:      sourceName,
		}
		artifact, ok := cfg.Store.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
		assert.FatalIf(
			t,
			!ok || (artifact.Provider != store.ProviderAlias) || cfg.Store.GetObject(id) == nil,
			"tree source was not aliased: %v",
			id,
		)
	}

	child := testutil.KustomizationID("flux-system", "child")
	assert.FatalIf(
		t,
		(cfg.Store.GetObject(child) != nil) != !external,
		"%v",
		"entry path did not discover its child Kustomization",
	)
	release := testutil.HelmReleaseID("flux-system", "release")
	{
		got := cfg.Store.GetObject(release) != nil
		assert.ErrorIf(t, got, "unavailable source promoted a local HelmRelease")
	}
	owners := ownersForTest(res.Index, "apps/cm.yaml")
	if external {
		assert.ErrorIf(t, len(owners) != 0, "external KS owns local file: %v", owners)
	} else {
		assert.ErrorIf(t, len(owners) != 1 || owners[0].Name != "owner", "local graph owners = %v", owners)
	}
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "config"}
	{
		got, want := cfg.Store.GetObject(id) != nil, false
		assert.ErrorIf(t, got != want, "standalone promotion = %v, want %v", got, want)
	}
	src := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      kind,
		Namespace: "flux-system",
		Name:      sourceName,
	}
	assert.ErrorIf(t, cfg.Store.GetObject(src) == nil, "%v", "source must remain file-loaded")
	assert.FatalIf(t, authored != nil &&
		(cfg.Store.GetObject(src) != authored || manifest.Fingerprint(authored) != authoredContent), "%v", "declared source object or spec changed")
	{
		got, want := cfg.Store.GetArtifact(src, store.ArtifactContent) != nil, !external
		assert.ErrorIf(t, got != want, "source alias = %v, want %v", got, want)
	}
}

func testRunSourceValuesReadersCase(t *testing.T, testCaseInput *string,
) {
	t.Helper()

	root := t.TempDir()
	testutil.WriteFile(t, root, "flux/kustomization.yaml", manifesttest.Resources("parent.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"flux/parent.yaml",
		manifesttest.KustomizationFrom("flux-system", "parent", "./apps", manifesttest.GitSource("", "flux-system")),
	)
	testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources("owner.yaml"))
	ownerOwner := manifesttest.KustomizationFrom(
		"flux-system",
		"owner",
		"./workloads/demo",
		manifesttest.GitSource("", "flux-system"),
	)
	ownerOwner.Spec.TargetNamespace = "apps"
	testutil.WriteManifests(t, root, "apps/owner.yaml", ownerOwner)
	chartConsumer := testutil.HelmRelease(
		"demo",
		"authored",
		"charts/demo",
		manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "cluster", Namespace: ""},
	)
	chartConsumer.Spec.Chart.Spec.ValuesFiles = []string{"./config/prod.yaml", "./config/prod.yaml"}
	chartConsumer.Spec.Chart.Spec.IgnoreMissingValuesFiles = true
	chartConsumer.Spec.Interval = metav1.Duration{}
	chart := manifesttest.YAML(
		&sourcev1.HelmChart{
			Name: "chart",
			Spec: sourcev1.HelmChartSpec{
				Chart: "charts/demo",
				SourceRef: sourcev1.LocalHelmChartSourceReference{
					Kind: sourcev1.GitRepositoryKind,
					Name: "cluster",
				},
				ValuesFiles:              []string{"./config/prod.yaml", "./config/prod.yaml"},
				IgnoreMissingValuesFiles: true,
			},
		},
	)
	resources := manifesttest.YAML(
		types.Kustomization{Resources: []string{"hr.yaml", "sibling.yaml"}, Namespace: "apps"},
	)
	if (*testCaseInput) == "chartRef" {
		resources = manifesttest.YAML(
			types.Kustomization{Resources: []string{"hr.yaml", "sibling.yaml", "chart.yaml"}, Namespace: "apps"},
		)
		chartConsumer.Spec.Chart = nil
		chartConsumer.Spec.ChartRef = &helmv2.CrossNamespaceSourceReference{
			Kind:      sourcev1.HelmChartKind,
			Name:      "chart",
			Namespace: "",
		}
		testutil.WriteFile(t, root, "workloads/demo/chart.yaml", chart)
	}
	testutil.WriteFile(t, root, "workloads/demo/kustomization.yaml", resources)
	testutil.WriteManifests(t, root, "workloads/demo/hr.yaml", chartConsumer)
	testutil.WriteManifests(
		t,
		root,
		"workloads/demo/sibling.yaml",
		&helmv2.HelmRelease{
			Name: "sibling",
			Spec: helmv2.HelmReleaseSpec{
				ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "unrelated"},
			},
		},
	)
	demo := testutil.HelmReleaseID("apps", "demo")
	sibling := testutil.HelmReleaseID("apps", "sibling")
	parent := testutil.KustomizationID("flux-system", "parent")
	owner := testutil.KustomizationID("flux-system", "owner")
	discover := func(scan string) (*discovery.Result, *store.Store) {
		t.Helper()
		st := store.New()
		st.AddObject(
			&manifest.GitRepository{
				Name:      "cluster",
				Namespace: "apps",
				URL:       "https://example.invalid/self.git",
			},
		)
		result, err := discovery.Run(t.Context(), testConfig(t, discovery.Config{
			Path: filepath.Join(root, scan), RepoRoot: root, Store: st,
			SelfURLs: []string{"https://example.invalid/self.git"},
		}))
		assert.FatalIf(t, err != nil, "%v", err)
		return result, st
	}
	source := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "cluster",
	}
	want := []manifest.FileReader{{Reader: demo, Source: source, Exact: true}}
	if (*testCaseInput) == "chartRef" {
		want = append(
			want,
			manifest.FileReader{
				Reader: manifest.NamedResource{
					Group:     manifest.SourceDomain,
					Kind:      manifest.KindHelmChart,
					Namespace: "apps",
					Name:      "chart",
				},
				Source: source,
				Exact:  true,
			},
		)
	}
	slices.SortFunc(want, func(a, b manifest.FileReader) int { return a.Reader.Compare(b.Reader) })
	var previous *manifest.DiscoveryIndex
	for _, state := range []string{"absent", "present", "deleted"} {
		switch state {
		case "present":
			testutil.WriteFile(
				t,
				root,
				"config/prod.yaml",
				manifesttest.YAML(map[string]string{"greeting": "production"}),
			)
		case "deleted":
			assert.NoError(t, os.Remove(filepath.Join(root, "config", "prod.yaml")))
		}
		for range 2 {
			result, st := discover("flux")
			assert.Diff(t, result.Index.Readers["config/prod.yaml"], want)
			record, ok := result.Index.Lookup(demo)
			assert.Equal(t, ok, true)
			assert.Equal(t, record.Parent, owner)
			assert.Equal(t, st.GetObject(demo) == nil, true)
			candidate, session := admissiontest.New(
				t,
				admissiontest.Config{
					Changes:   detectChanges(t, []string{"config/prod.yaml"}, []string{"config/prod.yaml"}),
					Index:     result.Index,
					Inventory: st,
					Root:      "",
				},
			)
			admissiontest.Execute(t, candidate, nil)
			filter := session.Snapshot()
			for _, id := range []manifest.NamedResource{demo, owner, parent} {
				assert.Equal(t, filter.Reconcile(id), true)
			}
			assert.Equal(t, filter.Reconcile(sibling), false)
			proposal, err := prepareSelection(
				t.Context(),
				t,
				candidate,
				selection.PrepareRequest{Generation: []store.Child{{
					Obj:         &manifest.HelmRelease{Name: "sibling", Namespace: "apps"},
					Productions: []manifest.Production{{Owner: owner}},
				}}, Reads: nil, History: nil, Invocation: true},
			)
			assert.NoError(t, err)
			added := slices.DeleteFunc(slices.Clone(proposal.Needed), filter.Reconcile)
			committed, err := commitSelection(t.Context(), candidate, proposal, selection.Execution)
			assert.NoError(t, err)
			retry := !committed
			filter = session.Snapshot()
			assert.Equal(t, retry, false)
			assert.Equal(t, len(added), 0)
			assert.Equal(t, filter.Reconcile(sibling), false)
			assert.Equal(t, len(result.Index.Claims["config/"]), 0)
			if previous != nil {
				diff := cmp.Diff(previous.Records, result.Index.Records, cmp.Comparer(manifest.Equal))
				assert.FatalIf(t, diff != "", "records changed (-want +got):\n%s", diff)
			}
			previous = result.Index
		}
	}
	file, content := "workloads/demo/chart.yaml", chart
	if (*testCaseInput) == "inline" {
		file, content = "workloads/demo/hr.yaml", manifesttest.YAML(chartConsumer)
	}
	testutil.WriteFile(t, root, file, strings.ReplaceAll(content, "./config/prod.yaml", "./config/next.yaml"))
	next, _ := discover("flux")
	assert.Equal(
		t,
		slices.ContainsFunc(
			next.Index.Readers["config/next.yaml"],
			func(r manifest.FileReader) bool { return r.Reader == demo },
		),
		true,
	)
	assert.Equal(
		t,
		slices.ContainsFunc(
			next.Index.Readers["config/prod.yaml"],
			func(r manifest.FileReader) bool { return r.Reader == demo },
		),
		false,
	)
	assert.Equal(
		t,
		slices.ContainsFunc(
			previous.Readers["config/prod.yaml"],
			func(r manifest.FileReader) bool { return r.Reader == demo },
		),
		true,
	)
	testutil.WriteFile(
		t,
		root,
		"standalone/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Resources: []string{"hr.yaml", "chart.yaml"}, Namespace: "apps"}),
	)
	chartConsumer.Name = "standalone"
	testutil.WriteManifests(t, root, "standalone/hr.yaml", chartConsumer)
	testutil.WriteFile(t, root, "standalone/chart.yaml", chart)
	result, st := discover("standalone")
	standalone := testutil.HelmReleaseID("apps", "standalone")
	assert.Equal(
		t,
		slices.ContainsFunc(
			result.Index.Readers["config/prod.yaml"],
			func(r manifest.FileReader) bool { return r.Reader == standalone },
		),
		true,
	)
	assert.Equal(t, st.GetObject(standalone) == nil, true)
	record, ok := result.Index.Lookup(standalone)
	assert.Equal(t, ok, true)
	assert.Equal(t, record.Path, "")
	assert.Equal(t, record.Authored, manifest.NamedResource{})
	assert.Equal(t, record.Parent, result.Binding.Producer)
}
