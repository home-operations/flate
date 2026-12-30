package kustomize

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxkustomize "github.com/fluxcd/pkg/kustomize"
	"github.com/go-git/go-git/v6/plumbing"
	appsv1 "k8s.io/api/apps/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"

	kustomizestate "github.com/home-operations/flate/internal/engine/kustomize/krusty"
	"github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/gitrepo"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/tree"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func localSource(tb testing.TB, root string) *store.SourceArtifact {
	tb.Helper()
	location, err := gitrepo.Locate(tb.Context(), root, root)
	assert.NoError(tb, err)
	admittedDirectory, err := gittree.OpenDirectory(tb.Context(), location)
	assert.NoError(tb, err)
	admitted := admittedDirectory.Artifact()
	assert.NoError(tb, admittedDirectory.Close())
	return &store.SourceArtifact{LocalPath: root, FS: admitted.FS}
}

func admittedTestSource(tb testing.TB, artifact *store.SourceArtifact, ignore string) *store.SourceArtifact {
	tb.Helper()
	input, _, err := gittree.New(
		tb.Context(), nil, plumbing.ZeroHash,
		gittree.ViewOptions{Mode: gittree.Source, Current: artifact.FS, Ignore: ignore},
	)
	assert.NoError(tb, err)
	return artifact.WithSourceView(input)
}

func testTreeFS(t *testing.T, root string) *treeFS {
	t.Helper()
	input, _, err := source.OperationView(t.Context(), localSource(t, root).FS)
	assert.NoError(t, err)
	return newTreeFS(input, root, nil)
}

func testIgnoreTreeFS(t *testing.T, root string) *treeFS {
	t.Helper()
	input, _, err := gittree.New(
		t.Context(),
		nil,
		plumbing.ZeroHash,
		gittree.ViewOptions{Mode: gittree.Source, Current: localSource(t, root).FS},
	)
	assert.NoError(t, err)
	return newTreeFS(input, root, nil)
}

// cmYAML is a minimal manifest that kustomize's resource factory accepts, used
// wherever scanManifests must see a valid Kubernetes YAML.
func cmYAML(name string) string {
	return manifesttest.YAML(manifesttest.ConfigMap("", name, map[string]string{"k": "v"}))
}

func existingKustomization(resources ...string) string {
	return manifesttest.YAML(
		types.Kustomization{
			APIVersion: types.KustomizationVersion,
			Kind:       types.KustomizationKind,
			Resources:  resources,
		},
	)
}

func imageKustomization(images ...types.Image) string {
	return manifesttest.YAML(
		types.Kustomization{
			APIVersion: types.KustomizationVersion,
			Kind:       types.KustomizationKind,
			Resources:  []string{"deploy.yaml"},
			Images:     images,
		},
	)
}

// ksDoc wraps an inner spec in a full Flux Kustomization document.
func ksDoc(spec map[string]any) map[string]any {
	if spec == nil {
		spec = map[string]any{}
	}
	doc := manifesttest.Document(&kustomizev1.Kustomization{Name: "app", Namespace: "flux-system"})
	doc["spec"] = spec
	return doc
}

func parsedKS(tb testing.TB, doc map[string]any) *manifest.Kustomization {
	tb.Helper()
	parsed, err := manifest.ParseDoc(doc, manifest.ParseDocOptions{})
	obj := parsed.Object
	if err != nil {
		tb.Fatal(err)
	}
	return obj.(*manifest.Kustomization)
}

func renderDoc(tb testing.TB, ks *manifest.Kustomization) map[string]any {
	tb.Helper()
	doc, err := ks.RenderDocument()
	if err != nil {
		tb.Fatal(err)
	}
	return doc
}

func typedFluxDoc(tb testing.TB, doc map[string]any) map[string]any {
	tb.Helper()
	raw, err := json.Marshal(doc)
	assert.NoError(tb, err)
	var cr kustomizev1.Kustomization
	assert.NoError(tb, json.Unmarshal(raw, &cr))
	typed, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&cr)
	assert.NoError(tb, err)
	return typed
}

type generateManifestCase struct {
	name         string
	files        map[string]string
	subPath      string
	spec         map[string]any
	blockedWrite bool
}

func TestGenerateManifest_ByteEquivalentToFlux(t *testing.T) {
	t.Parallel()
	patch := manifesttest.YAML(&appsv1.Deployment{Name: "app", Spec: appsv1.DeploymentSpec{Replicas: new(int32(3))}})

	cases := []generateManifestCase{
		{
			name: "existing kustomization with resources",
			files: map[string]string{
				"kustomization.yaml": existingKustomization("deploy.yaml"),
				"deploy.yaml":        cmYAML("deploy"),
			},
			subPath: ".",
		},
		{
			name: "recognized directory before alternate builder",
			files: map[string]string{
				"kustomization.yaml/README.md": "directory",
				"kustomization.yml":            existingKustomization("deploy.yaml"),
				"deploy.yaml":                  cmYAML("deploy"),
			},
			subPath: ".",
		},
		{
			name: "canonical builder directory with no alternate",
			files: map[string]string{
				"kustomization.yaml/README.md": "directory",
				"deploy.yaml":                  cmYAML("deploy"),
			},
			subPath:      ".",
			blockedWrite: true,
		},
		{
			name:    "existing kustomization no resources gets originAnnotations",
			files:   map[string]string{"kustomization.yaml": existingKustomization()},
			subPath: ".",
			spec:    map[string]any{"patches": []any{map[string]any{"patch": patch}}},
		},
		{
			name:    "generated from loose manifests",
			files:   map[string]string{"deploy.yaml": cmYAML("deploy"), "service.yaml": cmYAML("service")},
			subPath: ".",
		},
		{
			name:    "generated empty dir gets placeholder",
			files:   map[string]string{"README.md": "# not yaml\n"},
			subPath: ".",
		},
		{
			name: "generated with nested kustomization dir as resource",
			files: map[string]string{
				"base.yaml":               cmYAML("base"),
				"apps/kustomization.yaml": existingKustomization("inner.yaml"),
				"apps/inner.yaml":         cmYAML("inner"),
			},
			subPath: ".",
		},
		{
			name: "targetNamespace + namePrefix + nameSuffix",
			files: map[string]string{
				"kustomization.yaml": existingKustomization("deploy.yaml"),
				"deploy.yaml":        cmYAML("deploy"),
			},
			subPath: ".",
			spec:    map[string]any{"targetNamespace": "team-a", "namePrefix": "pre-", "nameSuffix": "-suf"},
		},
		{
			name: "patches with target selector",
			files: map[string]string{
				"kustomization.yaml": existingKustomization("deploy.yaml"),
				"deploy.yaml":        cmYAML("deploy"),
			},
			subPath: ".",
			spec: map[string]any{"patches": []any{
				map[string]any{
					"patch":  patch,
					"target": map[string]any{"kind": "Deployment", "labelSelector": "app=x"},
				},
			}},
		},
		{
			name: "patchesStrategicMerge",
			files: map[string]string{
				"kustomization.yaml": existingKustomization("deploy.yaml"),
				"deploy.yaml":        cmYAML("deploy"),
			},
			subPath: ".",
			spec: map[string]any{"patchesStrategicMerge": []any{
				manifesttest.Document(
					&appsv1.Deployment{Name: "app", Spec: appsv1.DeploymentSpec{Replicas: new(int32(2))}},
				),
			}},
		},
		{
			name: "patchesJson6902",
			files: map[string]string{
				"kustomization.yaml": existingKustomization("deploy.yaml"),
				"deploy.yaml":        cmYAML("deploy"),
			},
			subPath: ".",
			spec: map[string]any{"patchesJson6902": []any{
				map[string]any{
					"patch": []any{
						map[string]any{"op": "replace", "path": "/spec/replicas", "value": int64(9007199254740993)},
					},
					"target": map[string]any{
						"group":   appsv1.GroupName,
						"version": "v1",
						"kind":    "Deployment",
						"name":    "app",
					},
				},
			}},
		},
		{
			name: "images with in-place dedup and append",
			files: map[string]string{
				"kustomization.yaml": imageKustomization(types.Image{Name: "nginx", NewTag: "1.0"}),
				"deploy.yaml":        cmYAML("deploy"),
			},
			subPath: ".",
			spec: map[string]any{"images": []any{
				map[string]any{"name": "nginx", "newTag": "2.0"},
				map[string]any{"name": "redis", "newName": "ghcr.io/redis"},
			}},
		},
		{
			name: "image tag override preserves registry",
			files: map[string]string{
				"kustomization.yaml": imageKustomization(
					types.Image{Name: "nginx", NewName: "mirror/nginx", NewTag: "1.0"},
				),
				"deploy.yaml": cmYAML("deploy"),
			},
			subPath: ".",
			spec:    map[string]any{"images": []any{map[string]any{"name": "nginx", "newTag": "2.0"}}},
		},
		{
			name: "image registry override preserves version",
			files: map[string]string{
				"kustomization.yaml": imageKustomization(
					types.Image{Name: "nginx", NewName: "mirror/nginx", Digest: "sha256:old"},
				),
				"deploy.yaml": cmYAML("deploy"),
			},
			subPath: ".",
			spec:    map[string]any{"images": []any{map[string]any{"name": "nginx", "newName": "other/nginx"}}},
		},
		{
			name: "image digest override clears tag",
			files: map[string]string{
				"kustomization.yaml": imageKustomization(
					types.Image{Name: "nginx", NewTag: "1.0"},
				),
				"deploy.yaml": cmYAML("deploy"),
			},
			subPath: ".",
			spec:    map[string]any{"images": []any{map[string]any{"name": "nginx", "digest": "sha256:new"}}},
		},
		{
			name: "image tag override clears digest",
			files: map[string]string{
				"kustomization.yaml": imageKustomization(
					types.Image{Name: "nginx", Digest: "sha256:old"},
				),
				"deploy.yaml": cmYAML("deploy"),
			},
			subPath: ".",
			spec:    map[string]any{"images": []any{map[string]any{"name": "nginx", "newTag": "2.0"}}},
		},
		{
			name: "repeated spec image merges fields",
			files: map[string]string{
				"kustomization.yaml": imageKustomization(
					types.Image{Name: "nginx", NewTag: "1.0"},
				),
				"deploy.yaml": cmYAML("deploy"),
			},
			subPath: ".",
			spec: map[string]any{
				"images": []any{
					map[string]any{"name": "nginx", "newName": "mirror/nginx"},
					map[string]any{"name": "nginx", "newTag": "2.0"},
				},
			},
		},
		{
			name: "components with ignoreMissing",
			files: map[string]string{
				"kustomization.yaml": existingKustomization("deploy.yaml"),
				"deploy.yaml":        cmYAML("deploy"),
				"comp/kustomization.yaml": manifesttest.YAML(
					types.Kustomization{APIVersion: types.ComponentVersion, Kind: types.ComponentKind},
				),
			},
			subPath: ".",
			spec:    map[string]any{"components": []any{"./comp", "./missing"}, "ignoreMissingComponents": true},
		},
		{
			name:    "buildMetadata overrides default",
			files:   map[string]string{"kustomization.yaml": existingKustomization()},
			subPath: ".",
			spec:    map[string]any{"buildMetadata": []any{"managedByLabel", "originAnnotations"}},
		},
		{
			name: "nested subPath existing kustomization",
			files: map[string]string{
				"apps/app1/kustomization.yaml": existingKustomization("deploy.yaml"),
				"apps/app1/deploy.yaml":        cmYAML("deploy"),
			},
			subPath: "apps/app1",
			spec:    map[string]any{"namePrefix": "x-"},
		},
		{
			name: "nested subPath generated",
			files: map[string]string{
				"apps/app1/deploy.yaml": cmYAML("deploy"),
				"apps/app1/svc.yaml":    cmYAML("svc"),
			},
			subPath: "apps/app1",
		},
	}

	for _, field := range []string{"targetNamespace", "namePrefix", "nameSuffix"} {
		for _, shape := range []string{"absent", "empty", "null"} {
			spec := map[string]any{}
			switch shape {
			case "empty":
				spec[field] = ""
			case "null":
				spec[field] = nil
			}
			cases = append(cases, generateManifestCase{
				name: field + "/" + shape,
				files: map[string]string{
					"kustomization.yaml": manifesttest.YAML(types.Kustomization{
						APIVersion: types.KustomizationVersion,
						Kind:       types.KustomizationKind,
						Resources:  []string{"cm.yaml"},
						Namespace:  "original",
						NamePrefix: "before-",
						NameSuffix: "-after",
					}), "cm.yaml": cmYAML("config"),
				},
				subPath: ".",
				spec:    spec,
			})
		}
	}
	for _, field := range []string{"patches", "images", "components", "buildMetadata", "patchesStrategicMerge", "patchesJson6902"} {
		for _, shape := range []string{"null", "null elements", "mixed null elements", "invalid field"} {
			if shape == "invalid field" && field != "patchesStrategicMerge" && field != "patchesJson6902" {
				continue
			}
			var value any
			switch shape {
			case "invalid field":
				value = "not-a-list"
			case "null elements":
				value = []any{nil, nil}
			}
			generateManifestByteEquivalentToFluxLoop(struct {
				shape *string
				field *string
				value *any
			}{shape: &shape, field: &field, value: &value})
			cases = append(cases, generateManifestCase{
				name: field + "/" + shape,
				files: map[string]string{
					"kustomization.yaml": existingKustomization("cm.yaml"), "cm.yaml": cmYAML("config"),
				},
				subPath: ".", spec: map[string]any{field: value},
			})
		}
	}

	for _, namespace := range []string{"", "apps"} {
		cases = append(cases, generateManifestCase{
			name: "namespace identity/" + namespace,
			files: map[string]string{
				"kustomization.yaml": existingKustomization("deployment.yaml", "role.yaml", "gateway.yaml"),
				"deployment.yaml":    manifesttest.YAML(&appsv1.Deployment{Name: "deployment"}),
				"role.yaml":          manifesttest.YAML(&rbacv1.ClusterRole{Name: "role"}),
				"gateway.yaml": manifesttest.Manifests(
					&metav1.PartialObjectMetadata{
						APIVersion: "gateway.networking.k8s.io/v1",
						Kind:       "GatewayClass",
						Name:       "gateway",
					},
				),
			},
			subPath: ".", spec: map[string]any{"targetNamespace": namespace},
		})
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testGenerateManifestByteEquivalentToFluxCase(t, &tc)
		})
	}
}

func TestGenerateManifest_TypedOverrides(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                string
		authored, effective map[string]any
	}{
		{name: "scalar nulls", authored: map[string]any{"targetNamespace": nil, "namePrefix": nil, "nameSuffix": nil}, effective: map[string]any{"targetNamespace": "apps", "namePrefix": "pre-", "nameSuffix": "-post"}},
		{name: "scalar empties", authored: map[string]any{"targetNamespace": "", "namePrefix": "", "nameSuffix": ""}, effective: map[string]any{"targetNamespace": "apps", "namePrefix": "pre-", "nameSuffix": "-post"}},
		{name: "patches null", authored: map[string]any{"patches": nil}, effective: map[string]any{"patches": []any{map[string]any{"patch": manifesttest.YAML(manifesttest.ConfigMap("", "config", map[string]string{"value": "typed"}))}}}},
		{name: "patch element null", authored: map[string]any{"patches": []any{nil}}, effective: map[string]any{"patches": []any{map[string]any{"patch": manifesttest.YAML(manifesttest.ConfigMap("", "config", map[string]string{"value": "typed"}))}}}},
		{name: "images null", authored: map[string]any{"images": nil}, effective: map[string]any{"images": []any{map[string]any{"name": "nginx", "newTag": "typed"}}}},
		{name: "image element null", authored: map[string]any{"images": []any{nil}}, effective: map[string]any{"images": []any{map[string]any{"name": "nginx", "newTag": "typed"}}}},
		{name: "components null", authored: map[string]any{"components": nil}, effective: map[string]any{"components": []any{"./component"}}},
		{name: "component element null", authored: map[string]any{"components": []any{nil}}, effective: map[string]any{"components": []any{"./component"}}},
		{name: "buildMetadata null", authored: map[string]any{"buildMetadata": nil}, effective: map[string]any{"buildMetadata": []any{"originAnnotations"}}},
		{name: "buildMetadata element null", authored: map[string]any{"buildMetadata": []any{nil}}, effective: map[string]any{"buildMetadata": []any{"originAnnotations"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := testutil.WriteTree(
				t,
				map[string]string{"kustomization.yaml": existingKustomization("cm.yaml"), "cm.yaml": cmYAML("config")},
			)
			ks := parsedKS(t, ksDoc(tc.authored)).Clone()
			plain := parsedKS(t, ksDoc(tc.effective))
			ks.KustomizationSpec = plain.KustomizationSpec
			generateManifestResult1, generateManifestResult1Err := generateManifest(
				testTreeFS(t, root),
				root,
				renderDoc(t, ks),
			)
			got, _, err := generateManifestResult1.data, generateManifestResult1.path, generateManifestResult1Err
			assert.NoError(t, err)
			oracle := fluxkustomize.NewGenerator(
				root,
				unstructured.Unstructured{Object: typedFluxDoc(t, ksDoc(tc.effective))},
			)
			want, _, _, err := oracle.GenerateManifest(root)
			assert.NoError(t, err)
			assert.Equal(t, string(got), string(want))
			assert.Equal(
				t,
				manifest.Fingerprint(ks.Content(nil, nil, false)),
				manifest.Fingerprint(plain.Content(nil, nil, false)),
			)
		})
	}
}

func TestRender_NamespaceIdentity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, namespace string
		authored        any
	}{
		{name: "empty", authored: ""},
		{name: "target", namespace: "apps", authored: "apps"},
		{name: "typed over empty", namespace: "apps", authored: ""},
		{name: "typed over null", namespace: "apps"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := testutil.WriteTree(t, map[string]string{
				"kustomization.yaml": existingKustomization("deployment.yaml", "role.yaml", "gateway.yaml"),
				"deployment.yaml":    manifesttest.YAML(&appsv1.Deployment{Name: "deployment"}),
				"role.yaml":          manifesttest.YAML(&rbacv1.ClusterRole{Name: "role"}),
				"gateway.yaml": manifesttest.Manifests(
					&metav1.PartialObjectMetadata{
						APIVersion: "gateway.networking.k8s.io/v1",
						Kind:       "GatewayClass",
						Name:       "gateway",
					},
				),
			})
			ks := parsedKS(t, ksDoc(map[string]any{"targetNamespace": tc.authored})).Clone()
			ks.TargetNamespace = tc.namespace
			out, _, err := testutil.RenderMaps(Render(t.Context(), newTestTreeCache(t, ""), RenderRequest{
				Source: localSource(t, root), SubPath: ".", Spec: ks,
			}, sourcecache.RetryConfig{}))
			assert.NoError(t, err)
			docs := out
			assert.Equal(t, len(docs), 3)
			namespaces := make(map[string]string, len(docs))
			for _, doc := range docs {
				metadata := manifest.DocMetadata(doc)
				ns := metadata.Namespace
				namespaces[manifest.DocKind(doc)] = ns
			}
			assert.Diff(t, namespaces, map[string]string{
				"Deployment": tc.namespace, "ClusterRole": "", "GatewayClass": tc.namespace,
			})
		})
	}
}

// TestGenerateManifest_SourceIgnoreFiltersScan is the bo0tzz fix: a working tree
// carrying a root .sops.yaml renders cleanly through a `path: ./` Kustomization
// because the ignore filesystem keeps the SOPS config out of the
// auto-generated kustomization's resource list — the same artifact a real
// GitRepository fetch would produce. Without the filter the SOPS config is
// scanned as a manifest and the build fails.
func TestGenerateManifest_SourceIgnoreFiltersScan(t *testing.T) {
	t.Parallel()
	root := testutil.WriteTree(t, map[string]string{
		".sops.yaml": manifesttest.YAML(
			map[string][]map[string]string{"creation_rules": {{"path_regex": ".*", "age": "age1example"}}},
		),
		"cm.yaml": cmYAML("config"),
	})

	// Behind the ignore filesystem, scanManifests never sees .sops.yaml so a
	// path:./ build over the working tree renders the ConfigMap.
	fsys := testIgnoreTreeFS(t, root)
	generateManifestResult2, generateManifestResult2Err := generateManifest(
		fsys,
		root,
		renderDoc(t, parsedKS(t, ksDoc(nil))),
	)
	data, kfile, err := generateManifestResult2.data, generateManifestResult2.path, generateManifestResult2Err
	assert.FatalIf(t, err != nil, "generateManifest(ignore): %v", err)
	{
		writeFileErr := fsys.WriteFile(kfile, data)
		assert.FatalIf(t, writeFileErr != nil, "write: %v", writeFileErr)
	}
	kustomizestate.BuildMutex.Lock()
	rm, err := fluxkustomize.Build(fsys, root)
	kustomizestate.BuildMutex.Unlock()
	assert.FatalIf(t, err != nil, "build over ignored tree: %v", err)
	out, err := rm.AsYaml()
	assert.FatalIf(t, err != nil, "AsYaml: %v", err)
	assert.FatalIf(t, !strings.Contains(string(out), "name: config"), "expected rendered ConfigMap, got:\n%s", out)

	// Without the filter (a fetched artifact, already filtered, would not hit
	// this), scanManifests includes .sops.yaml and fails to decode it — the bug
	// the filter fixes.
	{
		generateManifestResult3, generateManifestResult3Err := generateManifest(
			testTreeFS(t, root),
			root,
			renderDoc(t, parsedKS(t, ksDoc(nil))),
		)
		_, _, err := generateManifestResult3.data, generateManifestResult3.path, generateManifestResult3Err
		assert.FatalIf(t, err == nil, "%s", "expected generate/scan to fail on the unfiltered .sops.yaml, got nil")
	}
}

// SkipDir must prune a subpackage from both layers after preflight writes into
// it. The parent lists the subpackage once, never its kustomization.yaml.
func TestFindOrGenerate_MemoryPopulatedSubdirNotDescended(t *testing.T) {
	t.Parallel()
	root := testutil.WriteTree(t, map[string]string{
		// Parent dir intentionally has NO kustomization.yaml -> auto-generate.
		"cnpg/kustomization.yaml":  existingKustomization("./app/cm.yaml"),
		"cnpg/app/cm.yaml":         cmYAML("cnpg-cm"),
		"other/kustomization.yaml": existingKustomization("./cm.yaml"),
		"other/cm.yaml":            cmYAML("other-cm"),
	})
	fsys := testTreeFS(t, root)
	// Simulate preflightRemoteResources rewriting a remote resource under cnpg/
	// into memory, so cnpg/ exists in BOTH the memory and disk layers.
	seed := filepath.Join(root, "cnpg", "app", remoteResourcePrefix+"deadbeef.yaml")
	{
		err := fsys.WriteFile(seed, []byte(cmYAML("remote")))
		assert.FatalIf(t, err != nil, "seed memory: %v", err)
	}

	file, err := findOrGenerateKustomization(fsys, root)
	data, foundExisting := file.data, file.existing
	assert.FatalIf(t, err != nil, "findOrGenerateKustomization: %v", err)
	assert.FatalIf(t, foundExisting, "%s", "expected auto-generate (root has no kustomization.yaml)")
	got := string(data)
	assert.ErrorIf(
		t,
		strings.Contains(got, "kustomization.yaml"),
		"auto-generated kustomization lists a kustomization.yaml file as a resource:\n%s",
		got,
	)
	for _, want := range []string{"./cnpg", "./other"} {
		assert.ErrorIf(
			t,
			!strings.Contains(got, want),
			"auto-generated kustomization missing %q resource:\n%s",
			want,
			got,
		)
	}
}

func testGenerateManifestByteEquivalentToFluxCase(t *testing.T, tc *generateManifestCase) {
	t.Helper()

	root := testutil.WriteTree(t, tc.files)
	dir := filepath.Join(root, tc.subPath)
	doc := ksDoc(tc.spec)

	gen := fluxkustomize.NewGenerator(root, unstructured.Unstructured{Object: typedFluxDoc(t, doc)})
	want, path, action, wantErr := gen.GenerateManifest(dir)

	borrowed := renderDoc(t, parsedKS(t, manifest.DeepCopyMap(doc)))
	snapshot := manifest.DeepCopyMap(borrowed)
	input := testTreeFS(t, root)
	got, err := generateManifest(input, dir, borrowed)
	if tc.blockedWrite {
		assert.NoError(t, wantErr)
		assert.NoError(t, err)
	}
	assert.Diff(t, borrowed, snapshot)
	if wantErr != nil || err != nil {
		assert.FatalIf(
			t,
			fmt.Sprint(err) != fmt.Sprint(wantErr),
			"generator error = %v, want %v",
			err,
			wantErr,
		)
		return
	}

	assert.FatalIf(
		t,
		string(got.data) != string(want),
		"kustomization.yaml mismatch\n--- flux (want) ---\n%s\n--- in-memory (got) ---\n%s",
		want,
		got.data,
	)
	assert.Equal(t, got.path, path)
	if tc.blockedWrite {
		assert.Equal(t, action, fluxkustomize.CreatedAction)
		assert.FatalIf(t, !input.IsDir(got.path), "generated path %q must be a directory", got.path)
		err := writeGeneratedManifest(input, &got)
		assert.FatalIf(t, !errors.Is(err, tree.ErrConflict), "flate write error = %v", err)
		written, err := gen.WriteFile(dir)
		assert.Equal(t, written, action)
		assert.FatalIf(t, err == nil || !strings.Contains(err.Error(), path), "Flux write error = %v", err)
	}
}

func generateManifestByteEquivalentToFluxLoop(loopInputs struct {
	shape *string
	field *string
	value *any
},
) {
	if (*loopInputs.shape) == "mixed null elements" {
		var valid any = map[string]any{}
		if (*loopInputs.field) == "components" || (*loopInputs.field) == "buildMetadata" {
			valid = "keep"
		}
		(*loopInputs.value) = []any{valid, nil, valid, nil}
	}
}
