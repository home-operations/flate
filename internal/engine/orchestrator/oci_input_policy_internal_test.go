package orchestrator

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	corev1 "k8s.io/api/core/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_OCIInputCredentialPolicy(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name                                string
		secretRef, secret, malformed, allow bool
		status                              int
		failure, unavailable                bool
	}{
		{name: "anonymous private registry", status: http.StatusUnauthorized, unavailable: true},
		{name: "default missing Secret", secretRef: true, status: http.StatusUnauthorized, failure: true},
		{name: "allowed missing Secret", secretRef: true, allow: true, status: http.StatusUnauthorized, unavailable: true},
		{name: "malformed Secret remains an error", secretRef: true, secret: true, malformed: true, allow: true, status: http.StatusUnauthorized, failure: true},
		{name: "supplied credential rejected", secretRef: true, secret: true, status: http.StatusUnauthorized, failure: true},
		{name: "unrelated registry failure", allow: true, status: http.StatusServiceUnavailable, failure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testRenderTreesOCIInputCredentialPolicyCase(t, &tc)
		},
		)
	}
}

func testRenderTreesOCIInputCredentialPolicyCase(
	t *testing.T,
	testCaseInput *struct {
		name string

		secretRef   bool
		secret      bool
		malformed   bool
		allow       bool
		status      int
		failure     bool
		unavailable bool
	},
) {
	t.Helper()

	var requests atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		if testCaseInput.status == http.StatusUnauthorized {
			w.Header().Set("WWW-Authenticate", `Basic realm="fixture"`)
		}
		w.WriteHeader(testCaseInput.status)
	}))
	t.Cleanup(server.Close)
	host := strings.TrimPrefix(server.URL, "https://")
	root := t.TempDir()
	members := []string{"providers.yaml", "set.yaml"}
	if testCaseInput.secret {
		members = append(members, "secret.yaml")
		credentials := fmt.Sprintf(`{"auths":{%q:{"username":"fixture","password":"fixture"}}}`, host)
		if testCaseInput.malformed {
			credentials = `{"auths":`
		}
		testutil.WriteManifests(
			t,
			root,
			"secret.yaml",
			&corev1.Secret{
				Name:       "registry-auth",
				Namespace:  "apps",
				StringData: map[string]string{".dockerconfigjson": credentials},
			},
		)
	}
	testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources(members...))
	static := &fluxopv1.ResourceSetInputProvider{
		Name:      "a-static",
		Namespace: "apps",
		Spec: fluxopv1.ResourceSetInputProviderSpec{
			Type:          fluxopv1.InputProviderStatic,
			DefaultValues: fluxopv1.ResourceSetInput{"tag": manifesttest.JSON("available")},
		},
	}
	registry := &fluxopv1.ResourceSetInputProvider{
		Name:      "b-registry",
		Namespace: "apps",
		Spec: fluxopv1.ResourceSetInputProviderSpec{
			Type:     fluxopv1.InputProviderOCIArtifactTag,
			URL:      "oci://" + host + "/images",
			Insecure: true,
		},
	}
	if testCaseInput.secretRef {
		registry.Spec.SecretRef = &fluxmeta.LocalObjectReference{Name: "registry-auth"}
	}
	testutil.WriteManifests(t, root, "providers.yaml", static, registry)
	testutil.WriteManifests(
		t,
		root,
		"set.yaml",
		&fluxopv1.ResourceSet{
			Name:      "consumer",
			Namespace: "apps",
			Spec: fluxopv1.ResourceSetSpec{
				InputsFrom:        []fluxopv1.InputProviderReference{{Name: "a-static"}, {Name: "b-registry"}},
				ResourcesTemplate: manifesttest.Manifests(manifesttest.ConfigMap("", "<< inputs.tag >>", nil)),
			},
		},
	)
	registryConfig := filepath.Join(t.TempDir(), "config.json")
	testutil.WriteFileAt(t, registryConfig, `{}`)
	cfg := Config{Concurrency: 2, RegistryConfig: registryConfig, CacheDir: t.TempDir()}
	if testCaseInput.allow {
		cfg.AllowMissingKinds = []string{manifest.KindSecret}
	}
	rendered, err := renderTreesForTest(t.Context(), t,
		[]Tree{{Path: root, RepoRoot: root, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
		cfg,
	)
	assert.FatalIf(
		t,
		(err != nil) != testCaseInput.failure || len(rendered) != 1 || rendered[0].Result == nil,
		"render error=%v, want failure=%t; trees=%v",
		err,
		testCaseInput.failure,
		rendered,
	)
	rsID := manifest.NamedResource{
		Group:     manifest.FluxOperatorDomain,
		Kind:      manifest.KindResourceSet,
		Namespace: "apps",
		Name:      "consumer",
	}
	providerID := manifest.NamedResource{
		Group:     manifest.FluxOperatorDomain,
		Kind:      manifest.KindResourceSetInputProvider,
		Namespace: "apps",
		Name:      "b-registry",
	}
	info, _ := rendered[0].store.GetStatus(rsID)
	wantStatus, wantDocs := store.StatusReady, 1
	if testCaseInput.failure {
		wantStatus, wantDocs = store.StatusFailed, 0
	}
	assert.FatalIf(
		t,
		info.Status != wantStatus || info.Outcome() == store.OutcomeSkipped,
		"consumer status=%+v, want %s without a whole-set skip",
		info,
		wantStatus,
	)
	var docs []map[string]any
	for _, batch := range outputByParent(rendered[0].Result.Manifests) {
		for _, doc := range batch {
			if manifest.DocKind(doc) == manifest.KindConfigMap {
				docs = append(docs, doc)
			}
		}
	}
	assert.FatalIf(t, len(docs) != wantDocs, "rendered %d consumer documents, want %d", len(docs), wantDocs)
	if wantDocs != 0 {
		metadata := manifest.DocMetadata(docs[0])
		name := metadata.Name
		assert.Equal(t, name, "available")
	}
	assertOCIInputWarnings(t, rendered[0].Result.Warnings, providerID, testCaseInput.unavailable)
	if (requests.Load() == 0) != testCaseInput.malformed {
		t.Fatalf("registry requests=%d, malformed=%t", requests.Load(), testCaseInput.malformed)
	}
}

func assertOCIInputWarnings(
	t *testing.T,
	warnings []manifest.Warning,
	providerID manifest.NamedResource,
	wantUnavailable bool,
) {
	t.Helper()
	var unavailable []manifest.Warning
	{
		warningValues := warnings
		for warningIndex := range warningValues {
			warning := warningValues[warningIndex]

			assert.FatalIf(
				t,
				warning.Category == manifest.WarnOfflineInputProvider,
				"registry acquisition warned offline: %+v",
				warning,
			)
			if warning.Category == manifest.WarnSourceCredentialsUnavailable {
				unavailable = append(unavailable, warning)
			}
		}
	}
	if wantUnavailable {
		assert.FatalIf(t, len(unavailable) != 1 || unavailable[0].Resource != providerID ||
			unavailable[0].Subject.ID != providerID, "unavailable provider diagnostic=%+v", unavailable)
	} else {
		assert.FatalIf(t, len(unavailable) != 0, "hard failure became unavailable: %+v", unavailable)
	}
}
