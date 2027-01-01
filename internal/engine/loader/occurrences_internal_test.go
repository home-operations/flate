package loader

import (
	"cmp"
	"context"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	appsv1 "k8s.io/api/apps/v1"

	"sigs.k8s.io/kustomize/api/types"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestOccurrenceClaims_CapturedSubsetAndIdentity(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	pin := filepath.Join(root, ".artifacts", "pin")
	st := store.New()
	input := fstest.MapFS{}
	source := &manifest.GitRepository{Name: "pin", Namespace: "sources"}
	st.AddObject(source)
	st.SetArtifact(
		source.Named(),
		&store.SourceArtifact{
			Provider:  store.ProviderCommit,
			LocalPath: pin,
			LocalRoot: root,
			Key:       "committed",
			Content:   "committed",
			FS:        input,
		},
	)
	st.AddObject(&manifest.Kustomization{Name: "stored", Namespace: "apps", Path: "unrelated"})
	for _, side := range []string{"one", "two"} {
		input[side+"/kustomization.yaml"] = &fstest.MapFile{
			Data: []byte(
				manifesttest.YAML(
					types.Kustomization{Namespace: side, NamePrefix: side + "-", Resources: []string{"owners.yaml"}},
				),
			),
		}
		paths := []string{"captured-a", "captured-b"}
		if side == "two" {
			paths = []string{"captured-c", "excluded"}
		}
		body := manifesttest.YAML(
			manifesttest.KustomizationFrom(
				"authored",
				"owner",
				"./"+paths[0],
				manifesttest.GitSource("sources", "pin"),
			),
		) + "---\n" + manifesttest.YAML(
			manifesttest.KustomizationFrom(
				"authored",
				"owner",
				"./"+paths[1],
				manifesttest.GitSource("sources", "pin"),
			),
		)
		input[side+"/owners.yaml"] = &fstest.MapFile{Data: []byte(body)}
	}
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, LocalRoot: root, FS: input},
	)
	l := New(st)
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	one, err := l.Occurrences(t.Context(), filepath.Join(root, "one"), "")
	assert.NoError(t, err)
	two, err := l.Occurrences(t.Context(), filepath.Join(root, "two"), "")
	assert.NoError(t, err)
	assert.Equal(t, len(one), 2)
	assert.Equal(t, len(two), 2)
	assert.FatalIf(t, len(one) != 2 || len(two) != 2, "%s", "same-identity declarations lost occurrence evidence")
	current := filepath.Join(root, "one", "owners.yaml")
	assert.Equal(t, l.HidesOtherDeclaration(one[0].Authored, current, input), false)
	oneOnly := fstest.MapFS{"one/owners.yaml": input["one/owners.yaml"]}
	assert.Equal(t, l.HidesOtherDeclaration(one[0].Authored, current, oneOnly), true)
	repeated, err := l.Occurrences(t.Context(), filepath.Join(root, "one"), "")
	assert.NoError(t, err)
	assert.Equal(t, snapshotDiff(one, repeated), "")
	repeated[0].Identity.Name = "caller-owned"
	assert.Equal(t, one[0].Identity.Name, "one-owner")
	assert.Equal(t, len(l.scopes.projections[0])+len(l.scopes.projections[1]), 2)
	_, err = l.Load(t.Context(), filepath.Join(pin, "one"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	mounted, err := l.Occurrences(t.Context(), filepath.Join(pin, "one"), "")
	assert.NoError(t, err)
	assert.Equal(t, len(mounted), 2)
	for i, o := range mounted {
		assert.Equal(t, o.Declaration, selection.OccurrenceID{Source: pin, File: "one/owners.yaml", Document: i})
		assert.Equal(t, o.Identity, one[i].Identity)
		assert.Equal(t, o.Authored, one[i].Authored)
		assert.Equal(t, o.Object.Named(), o.Authored)
	}
	assert.Equal(t, len(l.scopes.projections[0])+len(l.scopes.projections[1]), 2)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = l.Occurrences(ctx, filepath.Join(root, "one"), "")
	assert.FatalIf(t, !errors.Is(err, context.Canceled), "warm occurrence cancellation: %v", err)
	captured := append(slices.Clone(one), two[0])
	before := slices.Clone(captured)
	objects := st.ListObjects("", "")
	claims := l.OccurrenceClaims(root, captured)
	want := make([]manifest.KSClaim, 0, 6)
	for _, prefix := range []string{".artifacts/pin/", ""} {
		for i, path := range []string{"captured-a", "captured-b", "captured-c"} {
			want = append(want, manifest.KSClaim{ID: captured[i].Identity, Prefix: prefix + path + "/"})
		}
	}
	assert.Diff(t, claims, want)
	assert.Equal(t, len(l.OccurrenceClaims(root, nil)), 0)
	assert.Equal(t, len(st.ListObjects("", "")), len(objects))
	for _, obj := range objects {
		assert.Equal(t, st.GetObject(obj.Named()), obj)
	}
	for i, occurrence := range captured {
		assert.Equal(t, occurrence.Declaration, before[i].Declaration)
		assert.Equal(t, occurrence.Identity, before[i].Identity)
		assert.Equal(t, occurrence.Authored, testutil.KustomizationID("authored", "owner"))
		assert.Equal(t, occurrence.Object, before[i].Object)
		assert.Equal(t, occurrence.Object.Named(), occurrence.Authored)
	}
	assert.Equal(t, captured[0].Identity, testutil.KustomizationID("one", "one-owner"))
	assert.Equal(t, captured[1].Identity, captured[0].Identity)
	assert.Equal(t, captured[2].Identity, testutil.KustomizationID("two", "two-owner"))
	assert.Equal(
		t,
		slices.Equal(
			[]selection.OccurrenceID{captured[0].Declaration, captured[1].Declaration, captured[2].Declaration},
			[]selection.OccurrenceID{
				{Source: root, File: "one/owners.yaml", Document: 0},
				{Source: root, File: "one/owners.yaml", Document: 1},
				{Source: root, File: "two/owners.yaml", Document: 0},
			},
		),
		true,
	)

	t.Run("retained failure before successful declaration", func(t *testing.T) {
		t.Parallel()
		testOccurrenceClaimsCapturedSubsetAndIdentityRetainedFailureBeforeSuccessfulDeclaration(t)
	},
	)
}

func TestPackages_ScanProvenance(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	input := fstest.MapFS{}
	for _, dir := range []string{"one/pkg", "two/pkg"} {
		input[dir+"/kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.Resources("cm.yaml"))}
		input[dir+"/cm.yaml"] = manifesttest.ManifestFile(manifesttest.ConfigMap("", "values", nil))
	}
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
	)
	l := New(st)
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	packages, err := l.Packages(t.Context())
	assert.NoError(t, err)
	assert.FatalIf(t, len(packages) != 2, "package evidence: %+v", packages)
	for i, dir := range []string{"one", "two"} {
		assert.Equal(t, packages[i].Path, filepath.ToSlash(filepath.Join(dir, "pkg")))
		assert.Diff(t, packages[i].Scans, []string{".", dir, dir + "/pkg"})
		assert.Equal(t, packages[i].Independent, true)
	}
}

func TestOccurrences_NativePatchScope(t *testing.T) {
	t.Parallel()
	labels := map[string]string{"app": "fixture"}
	cases := []struct {
		name, kind, path, op, pathKey string
		value                         any
		annotations                   map[string]string
		config                        types.Kustomization
		extraResource, patchPath      string
		target                        types.Selector
		patchBody                     string
		duplicate                     bool
	}{
		{name: "unrelated resource spec", kind: "Deployment", path: "/spec/replicas", value: 2},
		{
			name: "container arguments", kind: "Deployment", path: "/spec/template/spec/containers/0/args/-",
			op: "add", value: "--fixture",
		},
		{
			name:  "container resources",
			kind:  "Deployment",
			path:  "/spec/template/spec/containers/0/resources/limits/memory",
			value: "2Gi",
		},
		{
			name:  "policy ingress",
			kind:  "NetworkPolicy",
			path:  "/spec/ingress",
			value: []networkingv1.NetworkPolicyIngressRule{{}},
		},
		{
			name: "policy ingress with common labels", kind: "NetworkPolicy", path: "/spec/ingress", value: 4,
			//nolint:staticcheck // This test exercises Kustomize support for a deprecated field.
			config: types.Kustomization{CommonLabels: labels},
		},
		{
			name: "policy ingress with labels", kind: "NetworkPolicy", path: "/spec/ingress", value: 4,
			config: types.Kustomization{Labels: []types.Label{{Pairs: labels, IncludeSelectors: true}}},
		},
		{
			name: "file and inline patch", kind: "Deployment", path: "/spec/replicas", value: 2,
			patchPath: "https://fixture.invalid/repo.git//patch.yaml?ref=main",
		},
		{
			name: "namespace selector", kind: "Deployment", path: "/spec/replicas", value: 2,
			target: types.Selector{Namespace: "apps"},
		},
		{
			name: "annotation selector", kind: "Deployment", path: "/spec/replicas", value: 2,
			target: types.Selector{AnnotationSelector: "fixture=yes"},
		},
		{name: "empty patch", kind: "Deployment", patchBody: manifesttest.YAML([]fluxpatch.JSON6902{})},
		{
			name: "copy from metadata",
			kind: "Deployment",
			patchBody: manifesttest.YAML(
				[]fluxpatch.JSON6902{{Op: "copy", From: "/metadata/name", Path: "/spec/replicas"}},
			),
		},
		{
			name: "multiple patch documents",
			kind: "Deployment",
			patchBody: manifesttest.JSONPatch(
				"replace",
				"/spec/replicas",
				2,
			) + "\n---\n" + manifesttest.YAML(
				&appsv1.Deployment{Name: "app"},
			),
		},
		{name: "duplicate identity", kind: "Deployment", path: "/spec/replicas", value: 2, duplicate: true},
		{
			name: "uninspected resource", kind: "Deployment", path: "/spec/replicas", value: 2,
			extraResource: "https://fixture.invalid/repo.git//resources?ref=main",
		},
		{name: "bootstrap spec", kind: kustomizev1.KustomizationKind, path: "/spec/path", value: "./other"},
		{name: "kind change", kind: "Deployment", path: "/kind", value: "Kustomization"},
		{name: "kind pattern", kind: ".*", path: "/spec/path", value: "./other"},
		{
			name: "incorrect path key", kind: "Deployment", path: "/spec/replicas", value: 2,
			pathKey: "Path",
		},
		{
			name: "failed patch test", kind: "Deployment", path: "/spec/replicas", value: 9,
			op: "test",
		},
		{
			name:   "uninspected component",
			kind:   "Deployment",
			path:   "/spec/replicas",
			value:  2,
			config: types.Kustomization{Components: []string{"https://fixture.invalid/repo.git//component?ref=main"}},
		},
		{
			name:  "inconsistent prior identities",
			kind:  "Deployment",
			path:  "/spec/replicas",
			value: 2,
			annotations: map[string]string{
				"internal.config.kubernetes.io/previousNames":      "x,y",
				"internal.config.kubernetes.io/previousNamespaces": "x",
			},
		},
	}
	for i := range cases {
		t.Run(cases[i].name, func(t *testing.T) {
			t.Parallel()
			tc := &cases[i]
			root := t.TempDir()
			patch := tc.patchBody
			if patch == "" {
				patch = manifesttest.JSONPatch(cmp.Or(tc.op, "replace"), tc.path, tc.value)
				if tc.pathKey != "" {
					patch = strings.Replace(patch, "\"path\"", "\""+tc.pathKey+"\"", 1)
				}
			}
			config := tc.config
			config.Resources = []string{"root.yaml", "deployment.yaml"}
			if tc.extraResource != "" {
				config.Resources = append(config.Resources, tc.extraResource)
			}
			selector := tc.target
			selector.Kind = tc.kind
			config.Patches = []types.Patch{{Target: &selector, Path: tc.patchPath, Patch: patch}}
			deployment := &appsv1.Deployment{Name: "app", Namespace: "apps", Annotations: tc.annotations}
			deployment.Spec.Replicas = new(int32(1))
			deployment.Spec.Template.Spec.Containers = []corev1.Container{
				{
					Name: "app",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{ //nolint:exhaustive // The patch changes only memory.
							corev1.ResourceMemory: resource.MustParse("1Gi"),
						},
					},
				},
			}
			doc := manifesttest.Document(deployment)
			policy := manifesttest.Document(
				&networkingv1.NetworkPolicy{
					APIVersion: networkingv1.SchemeGroupVersion.String(),
					Kind:       "NetworkPolicy",
					Name:       "app",
					Namespace:  "apps",
				},
			)
			// Both patch paths require present empty lists, which the API tags omit.
			containers, _, err := unstructured.NestedSlice(doc, "spec", "template", "spec", "containers")
			assert.NoError(t, err)
			containers[0].(map[string]any)["args"] = []any{}
			assert.NoError(t, unstructured.SetNestedSlice(doc, containers, "spec", "template", "spec", "containers"))
			policy["spec"].(map[string]any)["ingress"] = []any{}
			documents := []runtime.Object{
				&unstructured.Unstructured{Object: doc},
				&unstructured.Unstructured{Object: policy},
			}
			if tc.duplicate {
				documents = append(
					documents,
					&appsv1.Deployment{
						Name:      "app",
						Namespace: "apps",
						Spec:      appsv1.DeploymentSpec{Replicas: new(int32(1))},
					},
				)
			}
			input := fstest.MapFS{
				"kustomization.yaml": {Data: []byte(manifesttest.YAML(config))},
				"root.yaml":          manifesttest.ManifestFile(manifesttest.Kustomization("apps", "root", "./")),
				"deployment.yaml":    manifesttest.ManifestFile(documents...),
			}
			st := store.New()
			st.SetArtifact(
				manifest.BootstrapSourceID,
				&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
			)
			l := New(st)
			t.Cleanup(l.Close)
			l.SourceRoot = root
			_, err = l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			occurrences, err := l.Occurrences(t.Context(), root, "")
			assert.NoError(t, err)
			index := slices.IndexFunc(occurrences, func(o selection.OccurrenceFacts) bool {
				return o.Identity.Kind == manifest.KindKustomization
			})
			assert.FatalIf(t, index < 0, "missing bootstrap declaration")
			assert.Equal(t, occurrences[index].RequiresBuild, true)
		})
	}
}

//nolint:paralleltest // The test calls a helper that changes process-global state.
//nolint:paralleltest // This test changes process-global state.
func TestProjectIdentity_NamespaceOnly(t *testing.T) {
	for _, tc := range []struct {
		name, version string
		view          graphVisit
		object        manifest.BaseManifest
		want          manifest.NamedResource
		noAllocation  bool
	}{
		{name: "untransformed", version: "v1", object: &manifest.ConfigMap{Name: "values"}, want: manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "values"}, noAllocation: true},
		{name: "namespaced", view: graphVisit{namespace: "selected"}, version: "v1", object: &manifest.ConfigMap{Name: "values", Namespace: "authored"}, want: manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "selected", Name: "values"}, noAllocation: true},
		{name: "foreign Namespace", view: graphVisit{namespace: "selected"}, version: "foreign.example/v2", object: &manifest.RawObject{APIVersion: "foreign.example/v2", Kind: "Namespace", Name: "_"}, want: manifest.NamedResource{Group: "foreign.example", Kind: "Namespace", Namespace: "selected", Name: "_"}, noAllocation: true},
		{name: "core Namespace", view: graphVisit{namespace: "selected"}, version: "v1", object: &manifest.RawObject{APIVersion: corev1.SchemeGroupVersion.String(), Kind: "Namespace", Name: "_"}, want: manifest.NamedResource{Kind: "Namespace", Name: "selected"}},
		{name: "core Namespace exact version", view: graphVisit{namespace: "selected"}, version: "v2", object: &manifest.RawObject{APIVersion: "v2", Kind: "Namespace", Name: "_"}, want: manifest.NamedResource{Kind: "Namespace", Namespace: "selected", Name: "_"}, noAllocation: true},
		{name: "cluster scoped", view: graphVisit{namespace: "selected"}, version: rbacv1.SchemeGroupVersion.String(), object: &manifest.RawObject{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: "ClusterRole", Name: "policy"}, want: manifest.NamedResource{Group: rbacv1.GroupName, Kind: "ClusterRole", Name: "policy"}},
		{name: "prefix and suffix", view: graphVisit{namePrefix: "pre-", nameSuffix: "-post"}, version: "v1", object: &manifest.ConfigMap{Name: "values", Namespace: "authored"}, want: manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "authored", Name: "pre-values-post"}},
		{name: "core Namespace exclusions", view: graphVisit{namespace: "selected", namePrefix: "pre-", nameSuffix: "-post"}, version: "v1", object: &manifest.RawObject{APIVersion: corev1.SchemeGroupVersion.String(), Kind: "Namespace", Name: "_"}, want: manifest.NamedResource{Kind: "Namespace", Name: "selected"}},
		{name: "foreign Namespace exclusions", view: graphVisit{namespace: "selected", namePrefix: "pre-", nameSuffix: "-post"}, version: "foreign.example/v2", object: &manifest.RawObject{APIVersion: "foreign.example/v2", Kind: "Namespace", Name: "_"}, want: manifest.NamedResource{Group: "foreign.example", Kind: "Namespace", Namespace: "selected", Name: "_"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := &Loader{}
			view := tc.view
			got, err := l.projectIdentity(
				tc.object.Named(),
				new(view),
				tc.version,
				manifest.KindOf(tc.object).Namespaced(),
			)
			assert.NoError(t, err)
			assert.Equal(t, got, tc.want)
			if tc.noAllocation {
				assert.Equal(t, l.scopes, nil)
			} else {
				assert.Equal(t, len(l.scopes.projections[0])+len(l.scopes.projections[1]), 1)
			}
			allocations := testing.AllocsPerRun(1, func() {
				got, err = l.projectIdentity(
					tc.object.Named(),
					new(view),
					tc.version,
					manifest.KindOf(tc.object).Namespaced(),
				)
			})
			assert.NoError(t, err)
			assert.Equal(t, got, tc.want)
			assert.Equal(t, allocations, 0)
			if tc.noAllocation {
				l.ensureScopes()
				got, err = l.projectIdentity(
					tc.object.Named(),
					new(view),
					tc.version,
					manifest.KindOf(tc.object).Namespaced(),
				)
				assert.NoError(t, err)
				assert.Equal(t, got, tc.want)
				assert.FatalIf(
					t,
					l.scopes.projections[0] != nil || l.scopes.projections[1] != nil,
					"%v",
					"cheap projection initialized the memo",
				)
			}
		})
	}
}

func TestProjectIdentity_CompleteInputs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		object  manifest.RawObject
		view    graphVisit
		version string
		want    manifest.NamedResource
		entries int
	}{
		{name: "group", object: manifest.RawObject{APIVersion: "other.test/v1", Kind: "Widget", Name: "item", Namespace: "authored"}, view: graphVisit{fallback: "fallback", namePrefix: "pre-", nameSuffix: "-post"}, version: "example.test/v1", want: manifest.NamedResource{Group: "other.test", Kind: "Widget", Namespace: "authored", Name: "pre-item-post"}, entries: 2},
		{name: "kind", object: manifest.RawObject{APIVersion: "example.test/v1", Kind: "Other", Name: "item", Namespace: "authored"}, view: graphVisit{fallback: "fallback", namePrefix: "pre-", nameSuffix: "-post"}, version: "example.test/v1", want: manifest.NamedResource{Group: "example.test", Kind: "Other", Namespace: "authored", Name: "pre-item-post"}, entries: 2},
		{name: "name", object: manifest.RawObject{APIVersion: "example.test/v1", Kind: "Widget", Name: "other", Namespace: "authored"}, view: graphVisit{fallback: "fallback", namePrefix: "pre-", nameSuffix: "-post"}, version: "example.test/v1", want: manifest.NamedResource{Group: "example.test", Kind: "Widget", Namespace: "authored", Name: "pre-other-post"}, entries: 2},
		{name: "resolved namespace", object: manifest.RawObject{APIVersion: "example.test/v1", Kind: "Widget", Name: "item", Namespace: "other"}, view: graphVisit{fallback: "fallback", namePrefix: "pre-", nameSuffix: "-post"}, version: "example.test/v1", want: manifest.NamedResource{Group: "example.test", Kind: "Widget", Namespace: "other", Name: "pre-item-post"}, entries: 2},
		{name: "exact version equal result", object: manifest.RawObject{APIVersion: "example.test/v2", Kind: "Widget", Name: "item", Namespace: "authored"}, view: graphVisit{fallback: "fallback", namePrefix: "pre-", nameSuffix: "-post"}, version: "example.test/v2", want: manifest.NamedResource{Group: "example.test", Kind: "Widget", Namespace: "authored", Name: "pre-item-post"}, entries: 2},
		{name: "forced namespace", object: manifest.RawObject{APIVersion: "example.test/v1", Kind: "Widget", Name: "item", Namespace: "authored"}, view: graphVisit{namespace: "selected", fallback: "fallback", namePrefix: "pre-", nameSuffix: "-post"}, version: "example.test/v1", want: manifest.NamedResource{Group: "example.test", Kind: "Widget", Namespace: "selected", Name: "pre-item-post"}, entries: 2},
		{name: "prefix", object: manifest.RawObject{APIVersion: "example.test/v1", Kind: "Widget", Name: "item", Namespace: "authored"}, view: graphVisit{fallback: "fallback", namePrefix: "other-", nameSuffix: "-post"}, version: "example.test/v1", want: manifest.NamedResource{Group: "example.test", Kind: "Widget", Namespace: "authored", Name: "other-item-post"}, entries: 2},
		{name: "suffix", object: manifest.RawObject{APIVersion: "example.test/v1", Kind: "Widget", Name: "item", Namespace: "authored"}, view: graphVisit{fallback: "fallback", namePrefix: "pre-", nameSuffix: "-other"}, version: "example.test/v1", want: manifest.NamedResource{Group: "example.test", Kind: "Widget", Namespace: "authored", Name: "pre-item-other"}, entries: 2},
		{name: "fallback shadowed by explicit namespace", object: manifest.RawObject{APIVersion: "example.test/v1", Kind: "Widget", Name: "item", Namespace: "authored"}, view: graphVisit{fallback: "other", namePrefix: "pre-", nameSuffix: "-post"}, version: "example.test/v1", want: manifest.NamedResource{Group: "example.test", Kind: "Widget", Namespace: "authored", Name: "pre-item-post"}, entries: 1},
		{name: "fallback resolves to explicit namespace", object: manifest.RawObject{APIVersion: "example.test/v1", Kind: "Widget", Name: "item"}, view: graphVisit{fallback: "authored", namePrefix: "pre-", nameSuffix: "-post"}, version: "example.test/v1", want: manifest.NamedResource{Group: "example.test", Kind: "Widget", Namespace: "authored", Name: "pre-item-post"}, entries: 1},
		{name: "different fallback namespace", object: manifest.RawObject{APIVersion: "example.test/v1", Kind: "Widget", Name: "item"}, view: graphVisit{fallback: "other", namePrefix: "pre-", nameSuffix: "-post"}, version: "example.test/v1", want: manifest.NamedResource{Group: "example.test", Kind: "Widget", Namespace: "other", Name: "pre-item-post"}, entries: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testProjectIdentityCompleteInputsCase(t, &tc)
		},
		)
	}
	t.Run("visit namespace remains separate from resolved namespace", func(t *testing.T) {
		t.Parallel()
		testProjectIdentityCompleteInputsVisitNamespaceRemainsSeparateFromResolvedNamespace(t)
	},
	)

	t.Run("equal resolved namespace with distinct visit namespaces", func(t *testing.T) {
		t.Parallel()
		testProjectIdentityCompleteInputsEqualResolvedNamespaceWithDistinctVisitNamespaces(t)
	},
	)
	t.Run("excluded transforms still distinguish exact inputs", func(t *testing.T) {
		t.Parallel()
		testProjectIdentityCompleteInputsExcludedTransformsStillDistinguishExactInputs(t)
	},
	)
}

func TestEntryFailure_ChangedUnownedResource(t *testing.T) {
	t.Parallel()
	for _, file := range []string{"input.yaml", "unrelated.yaml"} {
		t.Run(file, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			st.SetArtifact(
				manifest.BootstrapSourceID,
				&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
					"input.yaml": {
						Data: []byte(
							manifesttest.Truncated(
								manifesttest.ConfigMap("apps", "input", map[string]string{"key": "unterminated"}),
							),
						),
					},
				}},
			)
			l := New(st)
			l.SourceRoot = root
			configureSelection(t, l, selection.Request{Changed: true})
			l.Options.Changes = detectChanges(t, []string{file}, []string{file})
			_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			err = l.EntryFailure(t.Context(), root)
			assert.Equal(t, errors.Is(err, manifest.ErrInput), file == "input.yaml")
		})
	}
}

func testOccurrenceClaimsCapturedSubsetAndIdentityRetainedFailureBeforeSuccessfulDeclaration(t *testing.T) {
	t.Helper()

	root := t.TempDir()
	failedDocument := manifesttest.Document(manifesttest.Kustomization("authored", "failed", "./captured"))
	failedDocument["spec"].(map[string]any)["path"] = []string{}
	input := fstest.MapFS{
		"overlay/kustomization.yaml": {
			Data: []byte(
				manifesttest.YAML(
					types.Kustomization{
						Namespace:  "selected",
						NamePrefix: "pre-",
						NameSuffix: "-post",
						Resources:  []string{"owners.yaml"},
					},
				),
			),
		},
		"overlay/owners.yaml": {
			Data: []byte(manifesttest.YAML(failedDocument) + "---\n" +
				manifesttest.YAML(manifesttest.Kustomization("authored", "owner", "./captured"))),
		},
	}
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
	)
	l := New(st)
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	file := filepath.Join(root, "overlay", "owners.yaml")
	children := l.documents.cache[file].objects
	assert.FatalIf(
		t,
		len(children) != 2 || children[0].Obj != nil || !errors.Is(children[0].outcome.Err, manifest.ErrInput),
		"failed document was not retained before its successful sibling: %+v",
		children,
	)
	failure := children[0].outcome.Err
	assert.Equal(t, children[0].outcome.Ordinal, 0)
	assert.Equal(t, children[1].outcome.Ordinal, 1)
	want := testutil.KustomizationID("selected", "pre-owner-post")
	var first []selection.OccurrenceFacts
	for range 2 {
		got, err := l.Occurrences(t.Context(), filepath.Join(root, "overlay"), "")
		assert.NoError(t, err)
		assert.FatalIf(t, len(got) != 1, "successful declaration count: got %d, want 1", len(got))
		assert.Equal(
			t,
			got[0].Declaration,
			selection.OccurrenceID{Source: root, File: "overlay/owners.yaml", Document: 1},
		)
		assert.Equal(t, got[0].Identity, want)
		assert.Equal(t, got[0].Authored, testutil.KustomizationID("authored", "owner"))
		assert.Equal(t, got[0].Object.Named(), got[0].Authored)
		assert.Equal(t, len(l.scopes.projections[0])+len(l.scopes.projections[1]), 1)
		if first == nil {
			first = got
		} else {
			assert.Equal(t, snapshotDiff(first, got), "")
		}
	}
	assert.Diff(t, l.OccurrenceClaims(root, first), []manifest.KSClaim{{ID: want, Prefix: "captured/"}})
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	failed := testutil.KustomizationID("authored", "failed")
	//nolint:gocritic // The iterator supplies filtered value snapshots through its callback.
	for _, record := range l.Index.Files() {
		assert.Equal(t, record.Authored == failed, false)
		for i := range record.Productions {
			production := record.Productions[i]
			assert.Equal(t, production.Authored == failed, false)
		}
	}
	retained := l.documents.cache[file].objects
	assert.Equal(t, len(retained), 2)
	assert.Equal(t, retained[0].Obj, nil)
	assert.Equal(t, retained[0].outcome.Ordinal, 0)
	assert.Equal(t, retained[0].outcome.Err, failure)
}

func testProjectIdentityCompleteInputsCase(t *testing.T, testCaseInput *struct {
	name    string
	object  manifest.RawObject
	view    graphVisit
	version string
	want    manifest.NamedResource
	entries int
},
) {
	t.Helper()

	l := &Loader{}
	obj := &manifest.RawObject{
		APIVersion: "example.test/v1",
		Kind:       "Widget",
		Name:       "item",
		Namespace:  "authored",
	}
	view := graphVisit{fallback: "fallback", namePrefix: "pre-", nameSuffix: "-post"}
	first, err := l.projectIdentity(obj.Named(), new(view), obj.APIVersion, manifest.KindOf(obj).Namespaced())
	assert.NoError(t, err)
	assert.Equal(
		t,
		first,
		manifest.NamedResource{
			Group:     "example.test",
			Kind:      "Widget",
			Namespace: "authored",
			Name:      "pre-item-post",
		},
	)
	authored := testCaseInput.object.Named()
	for range 2 {
		got, err := l.projectIdentity(
			(&testCaseInput.object).Named(),
			new(testCaseInput.view),
			testCaseInput.version,
			manifest.KindOf(&testCaseInput.object).Namespaced(),
		)
		assert.NoError(t, err)
		assert.Equal(t, got, testCaseInput.want)
		assert.Equal(t, len(l.scopes.projections[0])+len(l.scopes.projections[1]), testCaseInput.entries)
	}
	assert.Equal(t, testCaseInput.object.Named(), authored)
}

func testProjectIdentityCompleteInputsVisitNamespaceRemainsSeparateFromResolvedNamespace(t *testing.T) {
	t.Helper()

	l := &Loader{}
	obj := &manifest.RawObject{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: "ClusterRole", Name: "policy"}
	for _, namespace := range []string{"one", "two"} {
		got, err := l.projectIdentity(
			obj.Named(),
			new(graphVisit{namespace: namespace}),
			obj.APIVersion,
			manifest.KindOf(obj).Namespaced(),
		)
		assert.NoError(t, err)
		assert.Equal(t, got, obj.Named())
	}
	assert.Equal(t, len(l.scopes.projections[0])+len(l.scopes.projections[1]), 2)
}

func testProjectIdentityCompleteInputsEqualResolvedNamespaceWithDistinctVisitNamespaces(t *testing.T) {
	t.Helper()

	l := &Loader{}
	obj := &manifest.ConfigMap{Name: "values"}
	views := []graphVisit{
		{namespace: "selected", fallback: "ignored", namePrefix: "pre-"},
		{fallback: "selected", namePrefix: "pre-"},
	}
	for i := range views {
		view := views[i]
		got, err := l.projectIdentity(obj.Named(), new(view), "v1", manifest.KindOf(obj).Namespaced())
		assert.NoError(t, err)
		assert.Equal(
			t,
			got,
			manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "selected", Name: "pre-values"},
		)
	}
	assert.Equal(t, len(l.scopes.projections[0])+len(l.scopes.projections[1]), 2)
}

func testProjectIdentityCompleteInputsExcludedTransformsStillDistinguishExactInputs(t *testing.T) {
	t.Helper()

	l := &Loader{}
	obj := &manifest.RawObject{APIVersion: corev1.SchemeGroupVersion.String(), Kind: "Namespace", Name: "_"}
	views := []graphVisit{
		{namespace: "selected"},
		{namespace: "selected", namePrefix: "pre-"},
		{namespace: "selected", nameSuffix: "-post"},
	}
	for i := range views {
		view := views[i]
		got, err := l.projectIdentity(obj.Named(), new(view), obj.APIVersion, manifest.KindOf(obj).Namespaced())
		assert.NoError(t, err)
		assert.Equal(t, got, manifest.NamedResource{Kind: "Namespace", Name: "selected"})
		assert.Equal(t, len(l.scopes.projections[0])+len(l.scopes.projections[1]), i+1)
	}
}

func TestEntryFailure_NamedSelectionDoesNotTraverse(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	input := &contextualCancellationFS{FS: fstest.MapFS{
		"kustomization.yaml": {Data: []byte(manifesttest.Resources("input.yaml"))},
		"input.yaml": {Data: []byte(
			manifesttest.Truncated(manifesttest.ConfigMap("apps", "input", map[string]string{"key": "unterminated"})),
		)},
	}}
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
	)
	var work manifest.WorkRecorder
	st.SetWorkTree(manifest.TreeID{Cluster: "cluster", Side: manifest.TreeHead}, work.Scope())
	l := New(st)
	defer l.Close()
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{
		Roots: []manifest.NamedResource{testutil.KustomizationID("apps", "selected")},
	})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	traversal := work.Scope().Traversal(manifest.BootstrapSourceID)
	before := traversal.Counts
	assert.NoError(t, l.EntryFailure(t.Context(), root))
	assert.Equal(t, traversal.Counts, before)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	input.cancel, input.target = cancel, "round/kustomization.yaml"
	input.FS.(fstest.MapFS)["round/kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.Resources())}
	st.AddObject(&manifest.Kustomization{Name: "round", Namespace: "apps", Path: "./round"})
	configureSelection(t, l, selection.Request{})
	assert.Equal(t, errors.Is(l.EntryFailure(ctx, root), context.Canceled), true)
	assert.Equal(t, input.cancel == nil, true)
	assert.Equal(t, l.scopes.complete, false)
}

func TestOccurrenceRoots_ProjectedSource(t *testing.T) {
	t.Parallel()
	for _, namespace := range []string{"", "source-ns"} {
		t.Run(namespace, func(t *testing.T) {
			t.Parallel()
			object := &manifest.Kustomization{Name: "owner", Path: "./app"}
			object.SourceRef.Kind, object.SourceRef.Name, object.SourceRef.Namespace = manifest.KindGitRepository, "repo", namespace
			occurrence := new(occurrenceFacts).compactOccurrence(object, manifest.TemplateProjection{})
			occurrence.Identity, occurrence.Authored = object.Named(), object.Named()
			l := New(store.New())
			l.locations = map[manifest.NamedResource]authoredOccurrence{object.Named(): occurrence}
			id := object.Named()
			id.Namespace = "projected"
			source, roots := l.OccurrenceRoots(id)
			want := manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindGitRepository,
				Name:      "repo",
				Namespace: namespace,
			}
			if namespace == "" {
				want.Namespace = id.Namespace
			}
			assert.Equal(t, source, want)
			assert.Diff(t, roots, []string{"app"})
			assert.Equal(t, &roots[0], &occurrence.facts.roots[0])
			assert.Equal(t, l.locations[object.Named()].Identity, object.Named())

			withoutCensus := New(store.New())
			withoutCensus.Index.Records[id] = manifest.DiscoveryRecord{Declaration: object}
			indexed, known := withoutCensus.Occurrence(id)
			assert.Equal(t, known, true)
			assert.Equal(t, indexed.Witness, nil)
			indexedSource, indexedPath, indexedApplies := indexed.SourcePath()
			assert.Equal(t, indexedApplies, true)
			assert.Equal(t, indexedSource, want)
			assert.Equal(t, indexedPath, "./app")
		})
	}
}

func TestPathObjects_AuthoredAndBuiltApplications(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, builder, wantPath string
	}{
		{name: "contextual path", wantPath: "./resolved"},
		{name: "built path", builder: "/prepared", wantPath: "./built"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			l := New(store.New())
			root := t.TempDir()
			l.SourceRoot = root
			object := &manifest.Kustomization{Name: "child", Namespace: "apps", Path: "${PATH}"}
			occurrence := new(occurrenceFacts).compactOccurrence(object, manifest.TemplateProjection{})
			occurrence.path = "./resolved"
			id := object.Named()
			l.locations = map[manifest.NamedResource]authoredOccurrence{id: occurrence}
			built := *object
			built.Path = "./built"
			l.Index.Records[id] = manifest.DiscoveryRecord{
				Authored: id, Path: filepath.Join(root, "child.yaml"), File: "child.yaml",
				Builder: tc.builder, Declaration: &built,
			}
			objects := l.PathObjects(nil)
			assert.FatalIf(t, len(objects) != 1, "got %d path objects, want 1", len(objects))
			_, path, present := objects[0].SourcePath()
			assert.Equal(t, present, true)
			assert.Equal(t, path, tc.wantPath)
		})
	}
}
