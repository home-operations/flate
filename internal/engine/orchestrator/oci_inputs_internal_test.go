package orchestrator

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	"github.com/fluxcd/pkg/apis/meta"
	helmregistry "helm.sh/helm/v4/pkg/registry"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func registryInputProvider(host string) *fluxopv1.ResourceSetInputProvider {
	return &fluxopv1.ResourceSetInputProvider{
		Name: "images", Namespace: "apps",
		Spec: fluxopv1.ResourceSetInputProviderSpec{
			Type:     fluxopv1.InputProviderOCIArtifactTag,
			URL:      (&url.URL{Scheme: helmregistry.OCIScheme, Host: host, Path: "images"}).String(),
			Insecure: true,
		},
	}
}

func TestRenderTrees_OCIInputs(t *testing.T) {
	t.Parallel()
	var listings atomic.Int64
	digest := "sha256:" + strings.Repeat("a", 64)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/tags/list"):
			listings.Add(1)
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, manifesttest.RegistryTags("images", "release-a", "skip", "release-b"))
		case strings.Contains(r.URL.Path, "/manifests/"):
			w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
			w.Header().Set("Docker-Content-Digest", digest)
			w.Header().Set("Content-Length", "2")
			fmt.Fprint(w, "{}")
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	root := t.TempDir()
	testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources("provider.yaml", "set.yaml"))
	provider := registryInputProvider(server.Listener.Addr().String())
	provider.Spec.Filter = &fluxopv1.ResourceSetInputFilter{IncludeTag: "^release-", Limit: 1}
	provider.Spec.DefaultValues = fluxopv1.ResourceSetInput{
		"color":  manifesttest.JSON("blue"),
		"tag":    manifesttest.JSON("wrong"),
		"digest": manifesttest.JSON("wrong"),
		"id":     manifesttest.JSON("wrong"),
	}
	testutil.WriteFile(t, root, "provider.yaml", manifesttest.YAML(provider))
	testutil.WriteManifests(
		t,
		root,
		"set.yaml",
		&fluxopv1.ResourceSet{
			Name:      "matrix",
			Namespace: "apps",
			Spec: fluxopv1.ResourceSetSpec{
				InputsFrom: []fluxopv1.InputProviderReference{{Name: "images"}},
				ResourcesTemplate: manifesttest.Manifests(
					manifesttest.ConfigMap(
						"",
						"<< inputs.tag >>",
						map[string]string{
							"tag":    "<< inputs.tag >>",
							"digest": "<< inputs.digest >>",
							"id":     "<< inputs.id >>",
							"color":  "<< inputs.color >>",
						},
					),
				),
			},
		},
	)
	var previous string
	for run := range 2 {
		rendered, err := renderTreesForTest(t.Context(), t,
			[]Tree{{Path: root, RepoRoot: root, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
			Config{Concurrency: 2, CacheDir: t.TempDir()},
		)
		assert.NoError(t, err)
		assert.FatalIf(t, len(rendered) != 1, "rendered %d trees", len(rendered))
		var docs []map[string]any
		for _, batch := range outputByParent(rendered[0].Result.Manifests) {
			for _, doc := range batch {
				if doc["kind"] == manifest.KindConfigMap {
					docs = append(docs, doc)
				}
			}
		}
		assert.FatalIf(t, len(docs) != 1, "registry provider rendered %d resources, want 1", len(docs))
		data := docs[0]["data"].(map[string]any)
		assert.Equal(t, data["tag"], any("release-b"))
		assert.Equal(t, data["digest"], any(digest))
		assert.Equal(t, data["color"], any("blue"))
		if data["id"] == "wrong" || data["id"] == "" {
			t.Fatalf("generated id=%v", data["id"])
		}
		for _, warning := range rendered[0].Result.Warnings {
			assert.FatalIf(
				t,
				warning.Category == manifest.WarnOfflineInputProvider,
				"evaluated registry provider warned offline: %+v",
				warning,
			)
		}
		body, err := json.Marshal(docs)
		assert.NoError(t, err)
		if run > 0 {
			assert.Equal(t, string(body), previous)
		}
		previous = string(body)
	}
	assert.Equal(t, listings.Load(), int64(2))
}

func TestRenderTrees_ChangedOnlyAndDiff_OCIInputs(t *testing.T) {
	t.Parallel()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/tags/list"):
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, manifesttest.RegistryTags("images", "selected"))
		case strings.Contains(r.URL.Path, "/manifests/"):
			w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
			w.Header().Set("Docker-Content-Digest", "sha256:"+strings.Repeat("a", 64))
			w.Header().Set("Content-Length", "2")
			fmt.Fprint(w, "{}")
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	for _, route := range []string{"named", "selector"} {
		t.Run(route, func(t *testing.T) {
			t.Parallel()
			testRenderTreesChangedOnlyAndDiffOCIInputsCase(
				t,
				testRenderTreesChangedOnlyAndDiffOCIInputsCaseInputs{server: &server, route: &route},
			)
		},
		)
	}
}

type testRenderTreesChangedOnlyAndDiffOCIInputsCaseInputs struct {
	server **httptest.Server
	route  *string
}

func testRenderTreesChangedOnlyAndDiffOCIInputsCase(
	t *testing.T,
	testCaseInput testRenderTreesChangedOnlyAndDiffOCIInputsCaseInputs,
) {
	t.Helper()

	for _, scenario := range []string{"edit", "delete", "retarget"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			testRenderTreesChangedOnlyAndDiffOCIInputsCaseCase(
				t,
				testRenderTreesChangedOnlyAndDiffOCIInputsCaseCaseInputs{
					testCaseInput: &testCaseInput,
					scenario:      &scenario,
				},
			)
		},
		)
	}
}

type testRenderTreesChangedOnlyAndDiffOCIInputsCaseCaseInputs struct {
	testCaseInput *testRenderTreesChangedOnlyAndDiffOCIInputsCaseInputs
	scenario      *string
}

func testRenderTreesChangedOnlyAndDiffOCIInputsCaseCase(
	t *testing.T,
	testCaseInput testRenderTreesChangedOnlyAndDiffOCIInputsCaseCaseInputs,
) {
	t.Helper()

	dirs := [2]string{t.TempDir(), t.TempDir()}
	testRenderTreesChangedOnlyAndDiffOCIInputsCaseCaseSegment(t, &testCaseInput, &dirs)
	rendered, err := renderTreesForTest(t.Context(), t,
		[]Tree{
			{
				Path:     dirs[0],
				RepoRoot: dirs[0],
				ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
			},
			{
				Path:     dirs[1],
				RepoRoot: dirs[1],
				ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
			},
		},
		Config{Concurrency: 2},
	)
	assert.NoError(t, err)
	assert.Equal(t, len(rendered), 2)
	for _, side := range rendered {
		producer := testutil.KustomizationID("apps", "producer")
		consumer := testutil.KustomizationID("apps", "consumer")
		sibling := testutil.KustomizationID("apps", "sibling")
		provider := manifest.NamedResource{
			Group:     manifest.FluxOperatorDomain,
			Kind:      manifest.KindResourceSetInputProvider,
			Namespace: "apps",
			Name:      "images",
		}
		set := manifest.NamedResource{
			Group:     manifest.FluxOperatorDomain,
			Kind:      manifest.KindResourceSet,
			Namespace: "apps",
			Name:      "matrix",
		}
		assert.Equal(
			t,
			side.selection.Snapshot().Reconcile(producer), (*testCaseInput.scenario) !=
				"delete" || side.ID.Side == manifest.TreeBase,
		)
		assert.Equal(t, side.selection.Snapshot().Reconcile(consumer), true)
		assert.Equal(t, side.selection.Snapshot().Reconcile(sibling), false)
		assert.Equal(t, side.selection.Snapshot().Reconcile(provider), true)
		assert.Equal(t, side.selection.Snapshot().Reconcile(set), true)
		var outputNames []string
		for _, docs := range outputByParent(side.Result.Manifests) {
			for _, doc := range docs {
				if doc["kind"] == manifest.KindConfigMap {
					outputNames = append(outputNames, doc["metadata"].(map[string]any)["name"].(string))
				}
			}
		}
		assert.Diff(t, outputNames, []string{"selected"})
	}
}

func testRenderTreesChangedOnlyAndDiffOCIInputsCaseCaseSegment(
	t *testing.T,
	testCaseInput *testRenderTreesChangedOnlyAndDiffOCIInputsCaseCaseInputs,
	dirs *[2]string,
) {
	t.Helper()
	for side, root := range *dirs {
		testutil.WriteFile(
			t,
			root,
			"kustomization.yaml",
			manifesttest.Resources("flux/producer.yaml", "flux/consumer.yaml", "flux/sibling.yaml"),
		)
		for _, name := range []string{"producer", "consumer", "sibling"} {
			testutil.WriteManifests(
				t,
				root,
				"flux/"+name+".yaml",
				manifesttest.KustomizationFrom("apps", name, "./"+name, manifesttest.GitSource("", "flux-system")),
			)
		}
		target, password := "registry-auth", "before"
		host := (*testCaseInput.testCaseInput.server).Listener.Addr().String()
		provider := registryInputProvider(host)
		provider.Labels = map[string]string{"role": provider.Name}
		provider.Spec.SecretRef = &meta.LocalObjectReference{Name: target}
		if side == 1 {
			switch *testCaseInput.scenario {
			case "edit":
				password = "after"
			case "delete":
				provider.Spec.SecretRef = nil
			case "retarget":
				target = "new-auth"
				provider.Spec.SecretRef.Name = target
			}
		}
		auth := manifesttest.JSON(map[string]map[string]map[string]string{
			"auths": {host: {"username": "user", "password": password}},
		})
		testutil.WriteFile(t, root, "producer/docker.json", string(auth.Raw))
		testutil.WriteFile(t, root, "producer/kustomization.yaml", manifesttest.YAML(types.Kustomization{
			Namespace: "apps", GeneratorOptions: &types.GeneratorOptions{DisableNameSuffixHash: true},
			SecretGenerator: []types.SecretArgs{{
				Name: target, Type: string(corev1.SecretTypeDockerConfigJson),
				FileSources: []string{corev1.DockerConfigJsonKey + "=docker.json"},
			}},
		}))
		testutil.WriteFile(t, root, "consumer/kustomization.yaml", manifesttest.Resources("provider.yaml", "set.yaml"))
		testutil.WriteFile(t, root, "consumer/provider.yaml", manifesttest.YAML(provider))
		inputRef := fluxopv1.InputProviderReference{Name: provider.Name}
		if *testCaseInput.testCaseInput.route == "selector" {
			inputRef = fluxopv1.InputProviderReference{Selector: &metav1.LabelSelector{MatchLabels: provider.Labels}}
		}
		testutil.WriteManifests(
			t,
			root,
			"consumer/set.yaml",
			&fluxopv1.ResourceSet{
				Name:      "matrix",
				Namespace: "apps",
				Spec: fluxopv1.ResourceSetSpec{
					InputsFrom:        []fluxopv1.InputProviderReference{inputRef},
					ResourcesTemplate: manifesttest.YAML(manifesttest.ConfigMap("apps", "<< inputs.tag >>", nil)),
				},
			},
		)
		testutil.WriteFile(t, root, "sibling/kustomization.yaml", manifesttest.Resources("result.yaml"))
		testutil.WriteManifests(t, root, "sibling/result.yaml", manifesttest.ConfigMap("", "untouched", nil))
	}
}
