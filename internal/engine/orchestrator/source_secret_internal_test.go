package orchestrator

import (
	"context"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	fluxmeta "github.com/fluxcd/pkg/apis/meta"

	corev1 "k8s.io/api/core/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

// secretChartFetcher checks the source's CA Secret and returns a local
// chart, so the test exercises Kustomize and Helm without a registry.
type secretChartFetcher struct {
	chart string
}

func (f *secretChartFetcher) Fetch(
	_ context.Context,
	obj manifest.BaseManifest,
	reads *store.ReadSet,
	_ *sourcecache.Policy,
) (source.PreparedFetch, error) {
	return source.PreparedFetch{
		Fetch: func(ctx context.Context, local *store.SourceArtifact) (*store.SourceArtifact, error) {
			if local != nil {
				return local, ctx.Err()
			}

			repo := obj.(*manifest.OCIRepository)
			secret, ok := reads.Get[*manifest.Secret](
				manifest.NamedResource{
					Kind:      manifest.KindSecret,
					Namespace: repo.Namespace,
					Name:      repo.CertSecretRef.Name,
				},
			)
			if !ok {
				return nil, source.MissingSecretErr(
					manifest.DiagnosticFor(repo.Named(), repo),
					repo.CertSecretRef.Name,
					"not found",
				)
			}
			if got, _ := secret.Value("ca.crt"); got.Value != "rendered-ca" {
				return nil, fmt.Errorf("source: CA = %q, want rendered-ca", got.Value)
			}
			const digest = "sha256:ff3d3e14728f75476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8"
			return &store.SourceArtifact{
				Kind:      manifest.KindOCIRepository,
				LocalPath: f.chart,
				Digest:    digest,
				Revision:  "0.1.0@" + digest,
				Key:       digest,
				FS:        os.DirFS(f.chart),
			}, nil
		},
	}, nil
}

func TestOrchestrator_SourceSecretRenderedBeforeFetch(t *testing.T) {
	t.Parallel()
	ca := func(ns string) *corev1.Secret {
		return &corev1.Secret{Name: "ca", Namespace: ns, StringData: map[string]string{"ca.crt": "rendered-ca"}}
	}
	tests := []struct {
		name            string
		secret          *corev1.Secret
		kustomize       string
		ref             string
		targetNamespace string
	}{
		{
			name:      "plain",
			secret:    ca("flux-system"),
			kustomize: manifesttest.Resources("secret.yaml"),
			ref:       "ca",
		},
		{
			name:            "target namespace",
			secret:          ca(""),
			kustomize:       manifesttest.Resources("secret.yaml"),
			ref:             "ca",
			targetNamespace: "flux-system",
		},
		{
			name:   "renamed",
			secret: ca("flux-system"),
			kustomize: manifesttest.YAML(
				types.Kustomization{NamePrefix: "rendered-", Resources: []string{"secret.yaml"}},
			),
			ref: "rendered-ca",
		},
		{
			name: "generated with hash",
			kustomize: manifesttest.YAML(
				types.Kustomization{
					SecretGenerator: []types.SecretArgs{{Name: "ca", LiteralSources: []string{"ca.crt=rendered-ca"}}},
				},
			),
			ref:             "ca",
			targetNamespace: "flux-system",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			chart := t.TempDir()
			testutil.WriteFile(t, chart, "chart/Chart.yaml", manifesttest.ChartMetadata("demo", "0.1.0"))
			testutil.WriteManifests(
				t,
				chart,
				"chart/templates/configmap.yaml",
				manifesttest.ConfigMap("", "chart-output", nil),
			)
			appsInput := dagOwner("apps", "apps", "")
			appsInput.Spec.TargetNamespace = tt.targetNamespace
			testutil.WriteFile(t, dir, "flux/apps.yaml", manifesttest.YAML(appsInput))
			testutil.WriteFile(
				t,
				dir,
				"apps/kustomization.yaml",
				manifesttest.YAML(
					types.Kustomization{
						Resources:      []string{"oci.yaml", "hr.yaml", "ca"},
						Configurations: []string{"references.yaml"},
					},
				),
			)
			testutil.WriteFile(
				t,
				dir,
				"apps/references.yaml",
				testutil.NameReferences(
					"",
					&types.FieldSpec{Kind: sourcev1.OCIRepositoryKind, Path: "spec/certSecretRef/name"},
					manifest.KindSecret,
				),
			)
			testutil.WriteFile(t, dir, "apps/ca/kustomization.yaml", tt.kustomize)
			if tt.secret != nil {
				testutil.WriteManifests(t, dir, "apps/ca/secret.yaml", tt.secret)
			}
			testutil.WriteFile(
				t,
				dir,
				"apps/oci.yaml",
				manifesttest.YAML(
					&sourcev1.OCIRepository{
						Name:      "charts",
						Namespace: "flux-system",
						Spec: sourcev1.OCIRepositorySpec{
							URL:           "oci://example.invalid/charts",
							Reference:     &sourcev1.OCIRepositoryRef{Tag: "0.1.0"},
							CertSecretRef: &fluxmeta.LocalObjectReference{Name: tt.ref},
						},
					},
				),
			)
			testutil.WriteManifests(
				t,
				dir,
				"apps/hr.yaml",
				&helmv2.HelmRelease{
					Name:      "demo",
					Namespace: "flux-system",
					Spec: helmv2.HelmReleaseSpec{
						Interval: metav1.Duration{Duration: 5 * time.Minute},
						ChartRef: &helmv2.CrossNamespaceSourceReference{
							Kind: sourcev1.OCIRepositoryKind,
							Name: "charts",
						},
					},
				},
			)
			o, err := newTestOrchestrator(t, Tree{Path: dir}, Config{
				CacheDir: t.TempDir(), Concurrency: 4,
			},
			)
			assert.FatalIf(t, err != nil, "New: %v", err)
			o.src.Fetchers[manifest.KindOCIRepository] = &secretChartFetcher{chart: chart}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			res, err := o.render(ctx, t)
			assert.FatalIf(t, err != nil, "Render: %v", err)
			for _, id := range []manifest.NamedResource{
				{Group: sourcev1.GroupVersion.Group, Kind: manifest.KindOCIRepository, Namespace: "flux-system", Name: "charts"},
				testutil.HelmReleaseID("flux-system", "demo"),
			} {
				{
					info, ok := o.store.
						GetStatus(id)
					assert.ErrorIf(t, !ok || info.Status != store.StatusReady ||
						info.Outcome() == store.OutcomeSkipped, "%s status = %+v (present=%t), want Ready without a skip", id, info, ok)
				}
			}
			hrID := testutil.HelmReleaseID("flux-system", "demo")
			{
				docs := outputByParent(res.Manifests)[hrID]
				assert.FatalIf(t, len(docs) != 1 ||
					manifest.DocKind(
						docs[0],
					) != manifest.KindConfigMap, "HelmRelease output = %+v, want the chart's ConfigMap", docs)
			}
		})
	}
}

func TestOrchestrator_OCIFetchUsesRenderedCA(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "flux/apps.yaml", manifesttest.YAML(dagOwner("apps", "apps", "")))
	testutil.WriteFile(t, dir, "apps/kustomization.yaml", manifesttest.Resources("oci.yaml", "ca.yaml"))
	testutil.WriteManifests(
		t,
		dir,
		"apps/ca.yaml",
		&corev1.Secret{Name: "ca", Namespace: "flux-system", StringData: map[string]string{"ca.crt": string(cert)}},
	)
	testutil.WriteFile(
		t,
		dir,
		"apps/oci.yaml",
		manifesttest.Manifests(
			&sourcev1.OCIRepository{
				Name:      "charts",
				Namespace: "flux-system",
				Spec: sourcev1.OCIRepositorySpec{
					URL:           "oci://" + strings.TrimPrefix(server.URL, "https://") + "/charts",
					Reference:     &sourcev1.OCIRepositoryRef{Tag: "0.1.0"},
					CertSecretRef: &fluxmeta.LocalObjectReference{Name: "ca"},
				},
			},
		),
	)
	o, err := newTestOrchestrator(t, Tree{Path: dir}, Config{
		CacheDir: t.TempDir(), AllowMissingKinds: []string{manifest.KindSecret, manifest.KindConfigMap}, Concurrency: 4,
	},
	)
	assert.FatalIf(t, err != nil, "New: %v", err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err = o.render(ctx, t)
	// The registry returns 404. Reaching its handler proves the OCI fetcher
	// read the rendered CA Secret and passed TLS verification.
	assert.FatalIf(t, requests.Load() == 0, "OCI fetch never reached the TLS server: %v", err)
	want := "resolve 0.1.0: " + strings.TrimPrefix(server.URL, "https://") + "/charts:0.1.0: not found"
	assert.FatalIf(
		t,
		err == nil || !strings.Contains(err.Error(), want),
		"Render error = %v, want registry not-found cause %q after successful TLS",
		err,
		want,
	)
}
