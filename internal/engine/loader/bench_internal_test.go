package loader

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

// BenchmarkLoad_LargeRepo measures Loader.Load against a synthesized
// repo shape representative of the mid-size home-ops target — 200
// Flux Kustomizations, 100 HelmReleases, 50 source CRs, plus the
// kustomization.yaml glue that wires them together.
func BenchmarkLoad_LargeRepo(b *testing.B) {
	dir := b.TempDir()
	synthLargeRepo(b, dir)

	b.ReportAllocs()
	for b.Loop() {
		s := store.New()
		if _, err := New(s).Load(context.Background(), dir, manifest.NamedResource{}, nil); err != nil {
			b.Fatalf("Load: %v", err)
		}
	}
}

// BenchmarkLoad_DeepComponents measures the kustomize Components walk
// against a 5-level-deep nested Component graph. Each level's
// kustomization.yaml references the next via `components:`.
func BenchmarkLoad_DeepComponents(b *testing.B) {
	dir := b.TempDir()
	synthDeepComponents(b, dir, 5)

	b.ReportAllocs()
	for b.Loop() {
		s := store.New()
		if _, err := New(s).Load(context.Background(), dir, manifest.NamedResource{}, nil); err != nil {
			b.Fatalf("Load: %v", err)
		}
	}
}

func BenchmarkParseFile_Kustomization(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "ks.yaml")
	apps := manifesttest.KustomizationFrom(
		"flux-system",
		"apps",
		"./apps",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	apps.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "cluster-config", Namespace: "flux-system"}}
	apps.Spec.Interval.Duration = 10 * time.Minute
	apps.Spec.PostBuild = &kustomizev1.PostBuild{
		Substitute:     map[string]string{"CLUSTER_NAME": "home"},
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "ConfigMap", Name: "cluster-settings"}},
	}
	apps.Spec.Prune = true
	body := manifesttest.YAML(apps)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		b.Fatal(err)
	}
	opts := manifest.ParseDocOptions{DefaultNamespace: ""}
	reader := readerForTest(dir)

	b.ReportAllocs()
	for b.Loop() {
		objs, err := reader.parseFile(b.Context(), path, opts)
		if err != nil {
			b.Fatalf("parseFile: %v", err)
		}
		if len(objs) == 0 {
			b.Fatalf("expected at least one object")
		}
	}
}

func BenchmarkParseFile_HelmRelease(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "hr.yaml")
	release := testutil.HelmRelease(
		"app-template",
		"default",
		"app-template",
		manifest.NamedResource{Kind: sourcev1.HelmRepositoryKind, Name: "bjw-s", Namespace: "flux-system"},
	)
	release.Spec.Install = &helmv2.Install{CRDs: "CreateReplace", Remediation: &helmv2.InstallRemediation{Retries: 3}}
	release.Spec.Interval.Duration = 15 * time.Minute
	release.Spec.Upgrade = &helmv2.Upgrade{
		CleanupOnFail: true,
		Remediation:   &helmv2.UpgradeRemediation{Strategy: new(helmv2.RollbackRemediationStrategy), Retries: 3},
	}
	release.Spec.Values = manifesttest.JSON(
		map[string]any{
			"controllers": map[string]any{
				"main": map[string]any{
					"replicas": 2,
					"containers": map[string]any{
						"main": map[string]any{
							"image": map[string]any{"repository": "nginx", "tag": "latest"},
							"env":   map[string]any{"TZ": "UTC"},
							"resources": map[string]any{
								"requests": map[string]any{"cpu": "10m", "memory": "64Mi"},
								"limits":   map[string]any{"memory": "256Mi"},
							},
						},
					},
				},
			},
			"service": map[string]any{
				"main": map[string]any{"ports": map[string]any{"http": map[string]any{"port": 80}}},
			},
		},
	)
	release.Spec.Chart.Spec.ValuesFiles = []string{"values.yaml", "values-prod.yaml"}
	release.Spec.Chart.Spec.Version = "3.5.1"
	body := manifesttest.YAML(release)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		b.Fatal(err)
	}
	opts := manifest.ParseDocOptions{DefaultNamespace: ""}
	reader := readerForTest(dir)

	b.ReportAllocs()
	for b.Loop() {
		objs, err := reader.parseFile(b.Context(), path, opts)
		if err != nil {
			b.Fatalf("parseFile: %v", err)
		}
		if len(objs) == 0 {
			b.Fatalf("expected at least one object")
		}
	}
}

func BenchmarkRecordObject_HelmRelease(b *testing.B) {
	benchmarkRecordObject(b, manifest.KindHelmRelease)
}

func BenchmarkRecordObject_Kustomization(b *testing.B) {
	benchmarkRecordObject(b, manifest.KindKustomization)
}

func benchmarkRecordObject(b *testing.B, kind string) {
	b.Helper()
	for _, count := range []int{0, 1, 3, 16} {
		b.Run(fmt.Sprintf("refs=%d", count), func(b *testing.B) {
			benchmarkRecordObjectCase(b, kind, count)
		})
	}
}

// BenchmarkIgnoreMatches probes ignoreSet.matches against a 100-pattern
// .krmignore over 1000 path probes per b.N iteration — the per-walk
// cost the loader pays in a large monorepo.
func BenchmarkIgnoreMatches(b *testing.B) {
	root := b.TempDir()
	var patterns strings.Builder
	for i := range 100 {
		fmt.Fprintf(&patterns, "ignored-%d/**\n", i)
	}
	testutil.WriteFile(b, root, ".krmignore", patterns.String())
	ig, err := new(readerForTest(root)).loadIgnore(root)
	if err != nil {
		b.Fatalf("loadIgnore: %v", err)
	}

	probes := make([]string, 0, 1000)
	for i := range 1000 {
		probes = append(probes, filepath.Join(root, fmt.Sprintf("apps/group-%d/app-%d/manifest.yaml", i%20, i)))
	}

	b.ReportAllocs()
	for b.Loop() {
		for _, p := range probes {
			_ = ig.matches(p, root, false)
		}
	}
}

func synthLargeRepo(b *testing.B, root string) {
	b.Helper()
	const (
		nKS  = 200
		nHR  = 100
		nSrc = 50
	)
	topResources := make([]string, 0, nKS)
	for i := range nKS {
		topResources = append(topResources, fmt.Sprintf("./apps/app-%d", i))
	}
	testutil.WriteFile(
		b,
		root,
		"kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Resources:  topResources,
			},
		),
	)

	for i := range nKS {
		base := fmt.Sprintf("apps/app-%d", i)
		var resources []string
		resources = append(resources, "./ks.yaml")
		if i < nHR {
			resources = append(resources, "./hr.yaml")
		}
		if i < nSrc {
			resources = append(resources, "./source.yaml")
		}
		testutil.WriteFile(
			b,
			root,
			base+"/kustomization.yaml",
			manifesttest.YAML(
				types.Kustomization{
					APIVersion: types.KustomizationVersion,
					Kind:       types.KustomizationKind,
					Resources:  resources,
				},
			),
		)
		owner := manifesttest.KustomizationFrom(
			"flux-system",
			"app-"+strconv.Itoa(i),
			"./apps/app-"+strconv.Itoa(i),
			manifesttest.GitSource("flux-system", "flux-system"),
		)
		owner.Spec.Interval.Duration = 10 * time.Minute
		owner.Spec.Prune = true
		testutil.WriteManifests(b, root, base+"/ks.yaml", owner)
		if i < nHR {
			release := testutil.HelmRelease(
				"app-"+strconv.Itoa(i),
				"default",
				"app-template",
				manifest.NamedResource{Kind: sourcev1.HelmRepositoryKind, Name: "bjw-s", Namespace: "flux-system"},
			)
			release.Spec.Interval.Duration = 15 * time.Minute
			release.Spec.Values = manifesttest.JSON(
				map[string]any{"image": map[string]any{"repository": "nginx", "tag": "latest"}},
			)
			release.Spec.Chart.Spec.Version = "3.5.1"
			testutil.WriteManifests(b, root, base+"/hr.yaml", release)
		}
		if i < nSrc {
			testutil.WriteFile(
				b,
				root,
				base+"/source.yaml",
				manifesttest.YAML(
					&sourcev1.GitRepository{
						Name:      "src-" + strconv.Itoa(i),
						Namespace: "flux-system",
						Spec: sourcev1.GitRepositorySpec{
							Interval:  metav1.Duration{Duration: 10 * time.Minute},
							URL:       "https://example.com/repo-" + strconv.Itoa(i),
							Reference: &sourcev1.GitRepositoryRef{Branch: "main"},
						},
					},
				),
			)
		}
	}
}

// synthDeepComponents writes a 5-level deep nested kustomize Components
// chain. Each level's kustomization.yaml references the next via the
// `components:` field so the loader's component-walk recurses through
// all levels.
func synthDeepComponents(b *testing.B, root string, depth int) {
	b.Helper()
	// Top-level kustomization references level 0 as a component.
	testutil.WriteFile(
		b,
		root,
		"kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Resources:  []string{"./cm.yaml"},
				Components: []string{"./components/level-" + "0"},
			},
		),
	)
	testutil.WriteManifests(
		b,
		root,
		"cm.yaml",
		manifesttest.ConfigMap("flux-system", "root", map[string]string{"k": "v"}),
	)

	for i := range depth {
		base := fmt.Sprintf("components/level-%d", i)
		// Each component refers to its child unless it's the leaf.
		body := manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Resources:  []string{"./cm.yaml"},
			},
		)
		if i < depth-1 {
			body += manifesttest.YAML(types.Kustomization{Components: []string{"../level-" + strconv.Itoa(i+1)}})
		}
		testutil.WriteFile(b, root, base+"/kustomization.yaml", body)
		testutil.WriteManifests(
			b,
			root,
			base+"/cm.yaml",
			manifesttest.ConfigMap("flux-system", "cm-"+strconv.Itoa(i), map[string]string{"k": "v"}),
		)
	}
}

func BenchmarkProjectIdentity(b *testing.B) {
	cases := []identityBenchmarkCase{
		{
			name: "untransformed",
			object: manifest.RawObject{
				APIVersion: corev1.SchemeGroupVersion.String(),
				Kind:       "ConfigMap",
				Name:       "values",
			},
		},
		{
			name: "namespace",
			view: graphVisit{namespace: "apps"},
			object: manifest.RawObject{
				APIVersion: corev1.SchemeGroupVersion.String(),
				Kind:       "ConfigMap",
				Name:       "values",
			},
		},
		{
			name: "warm transformed",
			view: graphVisit{namespace: "apps", namePrefix: "pre-", nameSuffix: "-post"},
			object: manifest.RawObject{
				APIVersion: corev1.SchemeGroupVersion.String(),
				Kind:       "ConfigMap",
				Name:       "values",
			},
		},
		{
			name:   "warm Namespace",
			view:   graphVisit{namespace: "apps"},
			object: manifest.RawObject{APIVersion: corev1.SchemeGroupVersion.String(), Kind: "Namespace", Name: "_"},
		},
		{
			name: "distinct transformed",
			view: graphVisit{namespace: "apps", namePrefix: "pre-", nameSuffix: "-post"},
			object: manifest.RawObject{
				APIVersion: corev1.SchemeGroupVersion.String(),
				Kind:       "ConfigMap",
				Name:       "values",
			},
			distinct: true,
		},
	}
	for i := range cases {
		tc := cases[i]
		b.Run(tc.name, func(b *testing.B) {
			benchmarkIdentityProjection(b, new(tc))
		})
	}
}

func benchmarkRecordObjectCase(b *testing.B, kind string, count int) {
	b.Helper()
	var obj manifest.BaseManifest = &manifest.Kustomization{Name: "app", Namespace: "ns"}
	if kind == manifest.KindHelmRelease {
		obj = &manifest.HelmRelease{Name: "app", Namespace: "ns"}
	}
	if count > 0 {
		refs := make([]any, count-1)
		for i := range refs {
			refs[i] = map[string]any{"kind": "ConfigMap", "name": fmt.Sprintf("vars-%d", i)}
		}
		api := kustomizev1.GroupVersion.String()
		spec := map[string]any{
			"sourceRef": map[string]any{"kind": sourcev1.GitRepositoryKind, "name": "repo"},
			"postBuild": map[string]any{"substituteFrom": refs},
		}
		if kind == manifest.KindHelmRelease {
			api = helmv2.GroupVersion.String()
			spec = map[string]any{
				"chart": map[string]any{
					"spec": map[string]any{
						"chart":     "app",
						"sourceRef": map[string]any{"kind": sourcev1.HelmRepositoryKind, "name": "repo"},
					},
				},
				"valuesFrom": refs,
			}
		}
		var err error
		declaration := manifesttest.Document(
			&metav1.PartialObjectMetadata{APIVersion: api, Kind: kind, Name: "app", Namespace: "ns"},
		)
		declaration["spec"] = spec
		parsed, parsedErr := manifest.ParseDoc(declaration, manifest.ParseDocOptions{DefaultNamespace: ""})
		obj, err = parsed.Object, parsedErr
		if err != nil {
			b.Fatal(err)
		}
	}
	l := New(store.New())
	b.ReportAllocs()
	for b.Loop() {
		l.Index.Records = map[manifest.NamedResource]manifest.DiscoveryRecord{}
		l.recordObject(obj, "/repo/object.yaml")
	}
}

func benchmarkIdentityProjection(b *testing.B, scenario *identityBenchmarkCase) {
	b.Helper()
	tc := *scenario
	objects := []manifest.RawObject{tc.object}
	if tc.distinct {
		objects = make([]manifest.RawObject, 16)
		for i := range objects {
			objects[i] = tc.object
			objects[i].Name = fmt.Sprintf("values-%d", i)
		}
	}
	l := &Loader{}
	if _, err := l.projectIdentity(
		(&objects[0]).Named(),
		new(tc.view),
		tc.object.APIVersion,
		manifest.KindOf(&objects[0]).Namespaced(),
	); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if tc.distinct {
			l = &Loader{}
		}
		for i := range objects {
			if _, err := l.projectIdentity(
				(&objects[i]).Named(),
				new(tc.view),
				tc.object.APIVersion,
				manifest.KindOf(&objects[i]).Namespaced(),
			); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.ReportMetric(float64(len(objects)), "projections/op")
}

type identityBenchmarkCase struct {
	name     string
	view     graphVisit
	object   manifest.RawObject
	distinct bool
}
