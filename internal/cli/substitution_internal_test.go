package cli

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/home-operations/flate/internal/engine/source/ssrfguard"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func substitutionFixture(t *testing.T, postBuild *kustomizev1.PostBuild, expression string) string {
	t.Helper()
	root := t.TempDir()
	testutil.GitInit(t, root)
	testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources("flux.yaml"))
	owner := manifesttest.Kustomization("apps", "consumer", "./app")
	owner.Spec.Interval.Duration = time.Minute
	owner.Spec.PostBuild = postBuild
	testutil.WriteFile(t, root, "flux.yaml", manifesttest.Manifests(owner))
	testutil.WriteFile(t, root, "app/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteFile(
		t,
		root,
		"app/cm.yaml",
		manifesttest.Manifests(manifesttest.ConfigMap("apps", "rendered", map[string]string{"value": expression})),
	)
	return root
}

func substitutionInput(t *testing.T, body string) string {
	t.Helper()
	root := t.TempDir()
	testutil.WriteFile(t, root, "values.yaml", body)
	return filepath.Join(root, "values.yaml")
}

func substitutionReference(kind string, optional bool) *kustomizev1.PostBuild {
	return &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{{
		Kind: kind, Name: "external", Optional: optional,
	}}}
}

func substitutionOutput(t *testing.T, output string) string {
	t.Helper()
	docs, err := testutil.SplitDocs([]byte(output))
	assert.NoError(t, err)
	assert.FatalIf(
		t,
		len(docs) != 2,
		"expected rendered ConfigMap and applied Kustomization, got %d documents: %s",
		len(docs),
		output,
	)
	declaration := docs[1]
	result1 := manifest.DocMetadata(declaration)
	name, namespace := result1.Name, result1.Namespace
	spec, _ := declaration["spec"].(map[string]any)
	assert.FatalIf(
		t,
		manifest.DocKind(declaration) != manifest.KindKustomization || name != "consumer" || namespace != "apps" ||
			spec["path"] != "./app" ||
			spec["interval"] != time.Minute.String(),
		"unexpected applied consumer declaration: %v",
		declaration,
	)
	result2 := manifest.DocMetadata(docs[0])
	name, namespace = result2.Name, result2.Namespace
	assert.FatalIf(t, manifest.DocKind(docs[0]) != manifest.KindConfigMap || name != "rendered" || namespace != "apps",
		"unexpected emitted input: %v", docs[0])

	value, _ := docs[0]["data"].(map[string]any)["value"].(string)
	return value
}

func externalConfig(value string) *corev1.ConfigMap {
	return manifesttest.ConfigMap("apps", "external", map[string]string{"VALUE": value})
}

func externalSecret(value string) *corev1.Secret {
	return &corev1.Secret{Name: "external", Namespace: "apps", StringData: map[string]string{"VALUE": value}}
}

func secretProducer(namespace, name, target, extract string) *unstructured.Unstructured {
	object := &unstructured.Unstructured{}
	object.SetAPIVersion("external-secrets.io/v1")
	object.SetKind("ExternalSecret")
	object.SetName(name)
	object.SetNamespace(namespace)
	spec := map[string]any{}
	if target != "" {
		spec["target"] = map[string]any{"name": target}
	}
	if extract != "" {
		spec["dataFrom"] = []any{map[string]any{"extract": map[string]any{"key": extract}}}
	}
	object.Object["spec"] = spec
	return object
}

//nolint:paralleltest // Run sets the process-wide logger and egress policy.
func TestRun_RestrictEgress(t *testing.T) {
	t.Cleanup(func() { ssrfguard.Restrict(false) })
	const value = "remote-cli-value"
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		fmt.Fprint(
			w,
			manifesttest.Manifests(manifesttest.ConfigMap("apps", "rendered", map[string]string{"value": value})),
		)
	}))
	t.Cleanup(server.Close)
	root := substitutionFixture(t, nil, "local")
	testutil.WriteFile(t, root, "app/kustomization.yaml", manifesttest.Resources(server.URL+"/remote.yaml"))

	t.Run("enabled", func(t *testing.T) {
		result := runCLI(
			t,
			"build",
			"all",
			"--path",
			root,
			"--concurrency",
			"2",
			"--cache-dir",
			t.TempDir(),
			"--restrict-egress",
		)
		assert.Equal(t, result.code, 1)
		assert.FatalIf(
			t,
			!strings.Contains(result.stderr, "blocked by egress restriction"),
			"missing guard diagnostic: %s",
			result.stderr,
		)
		assert.Equal(t, requests.Load(), 0)
	})
	t.Run("default", func(t *testing.T) {
		result := runCLI(t, "build", "all", "--path", root, "--concurrency", "2", "--cache-dir", t.TempDir())
		assert.FatalIf(t, result.code != 0, "exit=%d: %s", result.code, result.stderr)
		assert.FatalIf(t, requests.Load() == 0, "missing request to %s", server.URL)
		assert.Equal(t, substitutionOutput(t, result.stdout), value)
	})
}

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_SuppliedReaderValidation(t *testing.T) {
	for _, ref := range []string{"secretRef", "certSecretRef", "proxySecretRef"} {
		t.Run(ref, func(t *testing.T) {
			root := substitutionFixture(t, nil, "literal")
			source := &sourcev1.OCIRepository{
				Name:      "remote",
				Namespace: "apps",
				Spec:      sourcev1.OCIRepositorySpec{URL: "oci://example.invalid/fixture"},
			}
			inputRef := &fluxmeta.LocalObjectReference{Name: "external"}
			switch ref {
			case "secretRef":
				source.Spec.SecretRef = inputRef
			case "certSecretRef":
				source.Spec.CertSecretRef = inputRef
			case "proxySecretRef":
				source.Spec.ProxySecretRef = inputRef
			}
			owner := manifesttest.KustomizationFrom(
				"apps",
				"consumer",
				"./app",
				kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: source.Name},
			)
			testutil.WriteFile(t, root, "flux.yaml", manifesttest.Manifests(owner))
			testutil.WriteFile(t, root, "source.yaml", manifesttest.Manifests(source))
			testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources("flux.yaml", "source.yaml"))
			input := substitutionInput(t, manifesttest.Manifests(externalSecret("supplied")))
			result := runCLI(
				t,
				"build",
				"all",
				"--path",
				root,
				"--cache-dir",
				t.TempDir(),
				"--concurrency",
				"2",
				"--supply",
				input,
			)
			diagnostic, code := result.stderr, result.code

			assert.FatalIf(
				t,
				code != 1 || !strings.Contains(diagnostic, "external") ||
					strings.Contains(diagnostic, "secret apps/external not found"),
				"supplied %s was not read by its parser: %s",
				ref,
				diagnostic,
			)
		})
	}
	for _, kind := range []string{"ConfigMap", "Secret"} {
		t.Run("Helm values "+kind, func(t *testing.T) {
			root := substitutionFixture(t, nil, "literal")
			release := testutil.HelmRelease("chart", "apps", "charts/app", manifest.BootstrapSourceID)
			release.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: kind, Name: "external"}}
			testutil.WriteFile(t, root, "hr.yaml", manifesttest.Manifests(release))
			testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources("flux.yaml", "hr.yaml"))
			testutil.WriteFile(t, root, "charts/app/Chart.yaml", manifesttest.ChartMetadata("app", "0.1.0"))
			testutil.WriteFile(
				t,
				root,
				"charts/app/templates/cm.yaml",
				manifesttest.Manifests(manifesttest.ConfigMap("", "chart-output", nil)),
			)
			input := manifesttest.Manifests(externalConfig("supplied"))
			if kind == manifest.KindSecret {
				input = manifesttest.Manifests(externalSecret("supplied"))
			}
			result := runCLI(
				t,
				"build",
				"all",
				"--path",
				root,
				"--cache-dir",
				t.TempDir(),
				"--concurrency",
				"4",
				"--supply",
				substitutionInput(t, input),
			)
			diagnostic, code := result.stderr, result.code

			assert.FatalIf(
				t,
				code != 1 || !strings.Contains(diagnostic, "values.yaml") || !strings.Contains(diagnostic, "external"),
				"supplied %s did not retain requested-key validation: %s",
				kind,
				diagnostic,
			)
		})
	}
}
