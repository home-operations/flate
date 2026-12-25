package oci

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/engine/store"

	"github.com/home-operations/flate/internal/testutil/fetchtest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	orasregistry "oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote/auth"
	"oras.land/oras-go/v2/registry/remote/errcode"

	"github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/internal/engine/source/fetcherr"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/pkg/manifest"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
)

func ociRepo(name string, set func(s *sourcev1.OCIRepositorySpec)) *manifest.OCIRepository {
	r := &manifest.OCIRepository{Name: name, Namespace: "ns"}
	if set != nil {
		set(&r.OCIRepositorySpec)
	}
	return r
}

func TestFetcher_SecretReferences(t *testing.T) {
	t.Setenv("DOCKER_CONFIG", t.TempDir())
	t.Setenv("HELM_REGISTRY_CONFIG", filepath.Join(t.TempDir(), "absent.json"))
	tests := []struct {
		name, secret, wantText string
		material               map[string]any
		cert, proxy, unwired   bool
		wantMissing, wantOwner bool
	}{
		{name: "missing proxy owner", secret: "missing", proxy: true, wantMissing: true, wantOwner: true},
		{name: "missing cert owner", secret: "missing", cert: true, wantMissing: true, wantOwner: true},
		{
			name:     "partial cert key",
			secret:   "tls",
			cert:     true,
			material: map[string]any{"tls.crt": "-only-cert-"},
			wantText: "must provide both",
		},
		{
			name:        "empty cert material",
			secret:      "tls",
			cert:        true,
			material:    map[string]any{"unrelated": "x"},
			wantMissing: true,
		},
		{
			name:        "missing Docker JSON",
			secret:      "wrong-shape",
			material:    map[string]any{"username": "alice"},
			wantText:    ".dockerconfigjson",
			wantMissing: true,
		},
		{
			name:        "unwired getter",
			secret:      "creds",
			unwired:     true,
			wantMissing: true,
			wantOwner:   true,
			wantText:    "secret ns/creds not found",
		},
		{name: "unwired cert", secret: "tls", cert: true, unwired: true, wantMissing: true, wantOwner: true},
		{name: "unwired proxy", secret: "proxy", proxy: true, unwired: true, wantMissing: true, wantOwner: true},
		{
			name:        "encrypted Docker JSON",
			secret:      "auth",
			material:    map[string]any{dockerConfigJSONKey: "ENC[AES256_GCM,data:opaque,iv:x,tag:y,type:str]"},
			wantMissing: true,
			wantText:    "unreadable",
		},
		{name: "missing auth secret", secret: "missing", wantText: "secret ns/missing not found", wantMissing: true},
	}
	testFetcherSecretReferencesTail(t, &testFetcherSecretReferencesTailInputs{tests: &tests})
}

func TestFetcher_ResolveTLS_NoCertSecret(t *testing.T) {
	t.Parallel()
	f := &Fetcher{Network: newTestNetwork(t)}
	repo := ociRepo("o", nil)
	repo.URL = "oci://registry.example/test"
	request, err := (&operation{Fetcher: f}).resolvedRepository(t.Context(), new(repo.RegistryAccess()))
	assert.NoError(t, err)

	expected, err := f.Network.HTTPTransport(source.HTTPTransportConfig{})
	assert.NoError(t, err)
	assert.FatalIf(
		t,
		request.client.Client.(*auth.Client).Client.Transport != expected,
		"%s",
		"transport applied customization without a certificate reference",
	)
}

func TestFetcher_ResolveTLS_Insecure(t *testing.T) {
	t.Parallel()
	f := &Fetcher{Network: newTestNetwork(t)}
	repo := ociRepo("o", func(s *sourcev1.OCIRepositorySpec) { s.Insecure = true })
	repo.URL = "oci://registry.example/test"
	request, err := (&operation{Fetcher: f}).resolvedRepository(t.Context(), new(repo.RegistryAccess()))
	assert.NoError(t, err)

	expected, err := f.Network.HTTPTransport(source.HTTPTransportConfig{Insecure: true})
	assert.NoError(t, err)
	assert.FatalIf(
		t,
		request.client.Client.(*auth.Client).Client.Transport != expected,
		"%s",
		"transport did not apply insecure policy",
	)
}

func TestFetcher_ResolveTLS_FromSecret(t *testing.T) {
	t.Parallel()
	certificate := testutil.SelfSignedServerCert(t)

	fInputs := testInputs{secrets: func(_, _ string) store.ReferenceFacts {
		secretInput := &manifest.Secret{
			StringData: map[string]any{
				"tls.crt": certificate.Cert,
				"tls.key": certificate.Key,
				"ca.crt":  certificate.Cert,
			},
		}

		return store.ReferenceFacts{Data: secretInput, Original: secretInput}
	}}
	f := &Fetcher{Network: newTestNetwork(t)}
	repo := ociRepo("o", func(s *sourcev1.OCIRepositorySpec) {
		s.CertSecretRef = &manifest.LocalObjectReference{Name: "tls"}
	})
	repo.URL = "oci://registry.example/test"
	request, err := (&operation{Fetcher: f, secrets: fInputs.lookup(repo)}).resolvedRepository(
		t.Context(), new(repo.RegistryAccess()),
	)
	assert.NoError(t, err)

	material, err := source.ResolveTransport(
		fInputs.secrets,
		manifest.DiagnosticFor(repo.Named(), repo),
		[]source.TransportInput{{Reference: repo.CertSecretRef, Use: source.TransportCert}},
	)
	assert.NoError(t, err)

	expected, err := f.Network.HTTPTransport(source.HTTPTransportConfig{Material: material})
	assert.NoError(t, err)
	assert.FatalIf(
		t,
		request.client.Client.(*auth.Client).Client.Transport != expected,
		"%s",
		"transport did not apply the certificate reference",
	)
}

//nolint:paralleltest // testFetcherResolveConfigCredentialPrecedenceCase changes DOCKER_CONFIG and HELM_REGISTRY_CONFIG.
func TestFetcher_ResolveConfig_CredentialPrecedence(t *testing.T) {
	const secretJSON = `{"auths":{"ghcr.io":{"auth":"YWxpY2U6aHVudGVyMg=="}}}`
	const explicitJSON = `{"auths":{"ghcr.io":{"username":"explicit","password":"explicit"}}}`
	tests := []struct {
		name, registry, secret, config, user, pass string
	}{
		{
			name:     "Secret wins",
			registry: "ghcr.io",
			secret:   secretJSON,
			config:   explicitJSON,
			user:     "alice",
			pass:     "hunter2",
		},
		{
			name:     "Secret wins malformed fallback",
			registry: "ghcr.io",
			secret:   secretJSON,
			config:   `{"auths":`,
			user:     "alice",
			pass:     "hunter2",
		},
		{
			name:     "explicit wins Docker defaults",
			registry: "ghcr.io",
			config:   explicitJSON,
			user:     "explicit",
			pass:     "explicit",
		},
		{name: "Docker fallback", registry: "ghcr.io", user: "default", pass: "default"},
		{
			name:     "Docker Hub docker.io",
			registry: "docker.io",
			secret:   `{"auths":{"https://index.docker.io/v1/":{"auth":"YWxpY2U6aHVudGVyMg=="}}}`,
			user:     "alice",
			pass:     "hunter2",
		},
		{
			name:     "Docker Hub alias",
			registry: "registry-1.docker.io",
			secret:   `{"auths":{"index.docker.io":{"auth":"YWxpY2U6aHVudGVyMg=="}}}`,
			user:     "alice",
			pass:     "hunter2",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testFetcherResolveConfigCredentialPrecedenceCase(
				t,
				&tt,
			)
		},
		)
	}
}

func TestFetcher_CorruptDockerConfig(t *testing.T) {
	dockerDir := t.TempDir()
	t.Setenv("DOCKER_CONFIG", dockerDir)
	t.Setenv("HELM_REGISTRY_CONFIG", filepath.Join(t.TempDir(), "absent.json"))
	testutil.WriteFile(t, dockerDir, "config.json", `{"auths":`)
	artifact := newFakeOCIArtifact(
		t,
		map[string]string{"app.yaml": manifesttest.YAML(manifesttest.ConfigMap("", "app", nil))},
	)
	registry := startFakeRegistry(t, artifact.manifest, artifact.config, artifact.layer)
	repo := ociRepo("anonymous", func(s *sourcev1.OCIRepositorySpec) {
		s.URL = "oci://" + mustURL(t, registry.URL).Host + "/app"
		s.Provider = sourcev1.GenericOCIProvider
		s.Insecure = true
		s.Reference = &sourcev1.OCIRepositoryRef{Tag: "v1"}
	})
	f := &Fetcher{Cache: cachetest.New(t, "", sourcecache.New), Network: newTestNetwork(t)}
	got, err := fetchtest.Fetch(t.Context(), f.Fetch, repo, (testInputs{}).readSet(repo), &sourcecache.Policy{}, nil)
	assert.FatalIf(
		t,
		got != nil || err == nil || !errors.Is(err, manifest.ErrFlux) || strings.Contains(err.Error(), "auths"),
		"malformed machine config admitted acquisition or lost classification: %v",
		err,
	)
	assert.Equal(t, err.Error(), "machine credential acquisition failed")
	assert.Equal(t, errors.Is(err, manifest.ErrMissingSecret), false)
	domain, ok := errors.AsType[*manifest.Error](err)
	assert.FatalIf(t, !ok, "malformed store lost domain category: %v", err)
	assert.Equal(t, domain.Category(), manifest.ErrFlux)
	t.Logf("display=%q category=%v flux=%t missingSecret=%t unavailable=%t",
		err.Error(), domain.Category(), errors.Is(err, manifest.ErrFlux),
		errors.Is(err, manifest.ErrMissingSecret), sourcecache.CredentialsUnavailable(err))
}

//nolint:paralleltest // testFetcherMachineCredentialsCase changes HOME, PATH, DOCKER_CONFIG, HELM_REGISTRY_CONFIG, and FLATE_HELPER_MARKER.
func TestFetcher_MachineCredentials(t *testing.T) {
	const docker = `{"auths":{"ghcr.io":{"username":"docker","password":"docker"}}}`
	const helm = `{"auths":{"ghcr.io":{"username":"helm","password":"helm"}}}`
	for _, tc := range []struct {
		name, docker, helm, explicit, helper, user string
		fail                                       bool
		calls                                      int
	}{
		{name: "Helm", helm: helm, user: "helm"},
		{name: "Docker first", docker: docker, helm: helm, user: "docker"},
		{name: "unrelated Docker", docker: `{"auths":{"quay.io":{"username":"other","password":"other"}}}`, helm: helm, user: "helm"},
		{name: "malformed Docker", docker: `{`, helm: helm, fail: true},
		{name: "malformed Helm", docker: docker, helm: `{`, fail: true},
		{name: "explicit excludes defaults", docker: `{`, helm: `{`, explicit: docker, user: "docker"},
		{name: "explicit anonymous", docker: docker, explicit: `{}`},
		{name: "delegated", docker: `{"credHelpers":{"ghcr.io":"fixture"}}`, helper: "success", user: "native", calls: 1},
		{name: "plaintext", docker: docker, helper: "success", user: "docker"},
		{name: "unrelated delegation", docker: `{"credHelpers":{"quay.io":"fixture"}}`, helper: "success"},
		{name: "native not found", docker: `{"credsStore":"fixture"}`, helper: "not-found", calls: 1},
		{name: "missing executable", docker: `{"credsStore":"absent"}`, fail: true},
		{name: "default helper", helper: "default", user: "native", calls: 1},
		{name: "Secret delegation", docker: `{"credHelpers":{"ghcr.io":"fixture"}}`, helper: "secret"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testFetcherMachineCredentialsCase(t, &tc)
		},
		)
	}
}

//nolint:paralleltest // testFetcherHelmConfigAvailabilityCase changes DOCKER_CONFIG, HELM_CONFIG_HOME, and HELM_REGISTRY_CONFIG.
func TestFetcher_HelmConfigAvailability(t *testing.T) {
	for _, mode := range []string{"absent", "open failure", "read failure", "malformed", "default", "override"} {
		t.Run(mode, func(t *testing.T) {
			testFetcherHelmConfigAvailabilityCase(t, &mode)
		},
		)
	}
}

//nolint:paralleltest // testFetcherMachineCredentialsAcquisitionCase changes PATH, DOCKER_CONFIG, HELM_REGISTRY_CONFIG, FLATE_HELPER_MARKER, and FLATE_HELPER_SECRET.
func TestFetcher_MachineCredentialsAcquisition(t *testing.T) {
	artifact := newFakeOCIArtifact(
		t,
		map[string]string{"app.yaml": manifesttest.YAML(manifesttest.ConfigMap("", "app", nil))},
	)
	upstream := startFakeRegistry(t, artifact.manifest, artifact.config, artifact.layer)
	for _, name := range []string{"Helm only", "Docker wins", "unrelated Docker", "wrong Docker is authoritative", "explicit miss", "missing helper", "unreadable Helm", "helper rotation"} {
		t.Run(name, func(t *testing.T) {
			testFetcherMachineCredentialsAcquisitionCase(
				t,
				&upstream, &name,
			)
		},
		)
	}
}

func TestFetcher_MachineFailureCauses(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"Basic absence", "bearer absence", "helper absence", "rejected credential", "forbidden", "missing content", "malformed content", "transport", "canceled"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testFetcherMachineFailureCausesCase(t, &name)
		},
		)
	}
}

func TestAcquirePrepared_AnonymousDenial(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		cause   error
		missing bool
	}{
		{"basic", auth.ErrBasicCredentialNotFound, true},
		{"HTTP unauthorized", &fetcherr.ResponseError{StatusCode: http.StatusUnauthorized}, true},
		{"HTTP forbidden", &fetcherr.ResponseError{StatusCode: http.StatusForbidden}, true},
		{"registry unauthorized", &errcode.ErrorResponse{StatusCode: http.StatusUnauthorized}, true},
		{"registry forbidden", &errcode.ErrorResponse{StatusCode: http.StatusForbidden}, true},
		{"registry unauthorized code", errcode.Error{Code: errcode.ErrorCodeUnauthorized}, true},
		{"registry denied code", errcode.Error{Code: errcode.ErrorCodeDenied}, true},
		{"registry denied codes", errcode.Errors{{Code: errcode.ErrorCodeNameUnknown}, {Code: errcode.ErrorCodeDenied}}, true},
		{"registry missing", errcode.Error{Code: errcode.ErrorCodeNameUnknown}, false},
		{"unrelated response", &errcode.ErrorResponse{StatusCode: http.StatusServiceUnavailable}, false},
		{"canceled", context.Canceled, false},
		{"deadline", context.DeadlineExceeded, false},
		{"canceled denial", errors.Join(context.Canceled, errcode.Error{Code: errcode.ErrorCodeDenied}), false},
		{"deadline denial", errors.Join(context.DeadlineExceeded, errcode.Error{Code: errcode.ErrorCodeUnauthorized}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cause := fmt.Errorf("registry acquisition: %w", tc.cause)
			calls := 0
			op := &operation{
				Fetcher: &Fetcher{Network: newTestNetwork(t)},

				produce: func(context.Context, registryAcquisition, *sourcecache.Policy) (*store.SourceArtifact, error) {
					calls++
					return nil, cause
				},
			}
			repo := ociRepo("denial", nil)
			repo.URL = "oci://registry.invalid/app"
			request := registryAcquisition{
				reference: orasregistry.Reference{Registry: "registry.invalid", Repository: "app"},
			}
			artifact, err := op.acquirePrepared(
				t.Context(),
				new(repo.RegistryAccess()),
				&request,
				&sourcecache.Policy{},
			)
			assert.FatalIf(t, artifact != nil || !errors.Is(err, cause), "acquisition lost original cause: %v", err)
			assert.Equal(t, calls, 1)
			missing, ok := errors.AsType[*source.MissingSecretError](err)
			assert.Equal(t, ok, tc.missing)
			assert.Equal(t, errors.Is(err, manifest.ErrMissingSecret), tc.missing)
			if ok {
				assert.Equal(t, missing.AnonymousDenied, true)
				assert.Equal(t, missing.Owner, repo.RegistryAccess().Owner.ID)
			}
			for _, cancellation := range []error{context.Canceled, context.DeadlineExceeded} {
				assert.Equal(t, errors.Is(err, cancellation), errors.Is(tc.cause, cancellation))
			}
		})
	}
}

//nolint:paralleltest // The test replaces http.DefaultTransport before constructing the shared Network.
//nolint:paralleltest // Cleanup restores http.DefaultTransport after the synctest workers finish.
func TestFetcher_SharedMachineFailure(t *testing.T) {
	previous := http.DefaultTransport
	transport := previous.(*http.Transport).Clone()
	http.DefaultTransport = transport
	t.Cleanup(
		func() {
			http.DefaultTransport = previous
		},
	)
	synctest.Test(t, func(t *testing.T) {
		testFetcherSharedMachineFailureCallback(t, testFetcherSharedMachineFailureCallbackInputs{transport: &transport})
	},
	)
}

//nolint:paralleltest // The test replaces DOCKER_CONFIG and HELM_REGISTRY_CONFIG before the policy cases run.
func TestFetcher_SecretCredentialsAcquisitionPolicy(t *testing.T) {
	t.Setenv("DOCKER_CONFIG", t.TempDir())
	t.Setenv("HELM_REGISTRY_CONFIG", filepath.Join(t.TempDir(), "absent.json"))
	tests := []struct {
		name                             string
		cert, proxy, encoded             bool
		material                         map[string]any
		wantMissing, wantInput, canceled bool
	}{
		{name: "missing auth", wantMissing: true},
		{name: "empty auth", material: map[string]any{".dockerconfigjson": ""}, wantMissing: true},
		{name: "malformed auth", material: map[string]any{".dockerconfigjson": `{"auths":`}, wantInput: true},
		{
			name:      "malformed encoded auth",
			encoded:   true,
			material:  map[string]any{".dockerconfigjson": "!!!"},
			wantInput: true,
		},
		{name: "missing TLS", cert: true, wantMissing: true},
		{name: "empty TLS", cert: true, material: map[string]any{"ca.crt": ""}, wantMissing: true},
		{name: "malformed TLS", cert: true, material: map[string]any{"ca.crt": "invalid PEM"}},
		{name: "missing proxy", proxy: true, wantMissing: true},
		{name: "empty proxy", proxy: true, material: map[string]any{"address": ""}, wantMissing: true},
		{name: "malformed proxy", proxy: true, material: map[string]any{"address": "%"}},
		{name: "canceled", canceled: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testFetcherSecretCredentialsAcquisitionPolicyCase1(t, &tt)
		})
	}
}

func testFetcherSecretCredentialsAcquisitionPolicyCase1(t *testing.T, tt *struct {
	name        string
	cert        bool
	proxy       bool
	encoded     bool
	material    map[string]any
	wantMissing bool
	wantInput   bool
	canceled    bool
},
) {
	t.Helper()
	var requests atomic.Int64
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	cache := cachetest.New(t, "", sourcecache.New)
	fInputs := testInputs{secrets: func(_, name string) store.ReferenceFacts {
		if name == "creds" && (tt.cert || tt.proxy || tt.canceled) {
			secretInput := &manifest.Secret{
				StringData: map[string]any{
					".dockerconfigjson": `{"auths":{"ghcr.io":{"username":"alice","password":"hunter2"}}}`,
				},
			}

			return store.ReferenceFacts{Data: secretInput, Original: secretInput}
		}
		if tt.material != nil {
			if tt.encoded {
				secretInput := &manifest.Secret{Data: tt.material}

				return store.ReferenceFacts{Data: secretInput, Original: secretInput}
			}

			secretInput := &manifest.Secret{StringData: tt.material}

			return store.ReferenceFacts{Data: secretInput, Original: secretInput}
		}
		return store.ReferenceFacts{}
	}}
	f := &Fetcher{Network: newTestNetwork(t), Cache: cache}
	repo := ociRepo("o", func(s *sourcev1.OCIRepositorySpec) {
		s.URL, s.Insecure = "oci://"+mustURL(t, srv.URL).Host+"/app", true
		s.SecretRef = &manifest.LocalObjectReference{Name: "creds"}
		if tt.cert {
			s.CertSecretRef = &manifest.LocalObjectReference{Name: "tls"}
		}
		if tt.proxy {
			s.ProxySecretRef = &manifest.LocalObjectReference{Name: "proxy"}
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if tt.canceled {
		cancel()
	}
	if _, err := fetchtest.Fetch(
		ctx,
		f.Fetch,
		repo,
		fInputs.readSet(repo),
		&sourcecache.Policy{MaxAge: repo.SourceInterval()},
		nil,
	); err == nil ||
		errors.Is(err, manifest.ErrMissingSecret) != tt.wantMissing ||
		errors.Is(err, context.Canceled) != tt.canceled {
		t.Fatalf("Fetch error = %v, want missing=%t canceled=%t", err, tt.wantMissing, tt.canceled)
	} else if tt.wantInput &&
		!errors.Is(err, manifest.ErrInput) {
		t.Fatalf("Fetch error = %v, want malformed material to be an input error", err)
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("registry requests = %d, want 0", got)
	}
}

func TestFetcher_ProviderMissingSecret(t *testing.T) {
	t.Parallel()
	fInputs := testInputs{secrets: func(_, _ string) store.ReferenceFacts { return store.ReferenceFacts{} }}
	f := &Fetcher{Network: newTestNetwork(t)}
	repo := ociRepo("o", func(s *sourcev1.OCIRepositorySpec) {
		s.URL = "oci://ghcr.io/x/y"
		s.Provider = sourcev1.AmazonOCIProvider
		s.SecretRef = &manifest.LocalObjectReference{Name: "creds"}
	})
	_, err := fetchtest.Fetch(
		t.Context(),
		f.Fetch,
		repo,
		fInputs.readSet(repo),
		&sourcecache.Policy{MaxAge: repo.SourceInterval()},
		nil,
	)
	assert.FatalIf(t, err == nil, "expected missing-secret error")
	assert.ErrorIf(
		t,
		!errors.Is(err, manifest.ErrMissingSecret),
		"want ErrMissingSecret from the generic path; got %v",
		err,
	)
}

func TestFetcher_ResolveConfig_RegistryFallback(t *testing.T) {
	covering := `{"auths":{"ghcr.io":{"auth":"YWxpY2U6aHVudGVyMg=="}}}`
	tests := []struct {
		name      string
		secret    *manifest.Secret
		config    string
		docker    string
		helm      string
		wantRetry bool
		wantErr   error // nil with wantRetry false means any non-sentinel error
	}{
		{name: "not found, fallback", config: covering, wantRetry: true},
		{name: "not found, docker default fallback", docker: covering, wantRetry: true},
		{name: "not found, Helm fallback", helm: covering, wantRetry: true},
		{
			name:      "empty, Helm fallback",
			secret:    &manifest.Secret{StringData: map[string]any{".dockerconfigjson": ""}},
			helm:      covering,
			wantRetry: true,
		},
		{
			name:    "Helm unrelated host",
			helm:    `{"auths":{"quay.io":{"username":"other","password":"other"}}}`,
			wantErr: manifest.ErrMissingSecret,
		},
		{name: "Helm helper only", helm: `{"credsStore":"unused"}`, wantErr: manifest.ErrMissingSecret},
		{name: "Docker helper only", docker: `{"credsStore":"unused"}`, wantErr: manifest.ErrMissingSecret},
		{name: "malformed Helm deferred", helm: `{`},
		{
			name:   "unavailable, fallback",
			secret: &manifest.Secret{StringData: map[string]any{".dockerconfigjson": ""}},
			config: covering, wantRetry: true,
		},
		{
			name:    "config covers another registry",
			config:  `{"auths":{"quay.io":{"auth":"YWxpY2U6aHVudGVyMg=="}}}`,
			wantErr: manifest.ErrMissingSecret,
		},
		{name: "no config at all", wantErr: manifest.ErrMissingSecret},
		{name: "corrupt config fails loud", config: `{"auths":`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dockerDir := t.TempDir()
			if tt.docker != "" {
				testutil.WriteFile(t, dockerDir, "config.json", tt.docker)
			}
			t.Setenv("DOCKER_CONFIG", dockerDir)
			t.Setenv("HELM_REGISTRY_CONFIG", filepath.Join(t.TempDir(), "absent.json"))
			if tt.helm != "" {
				testutil.WriteFileAt(t, os.Getenv("HELM_REGISTRY_CONFIG"), tt.helm)
			}
			fInputs := testInputs{secrets: func(_, _ string) store.ReferenceFacts {
				secretInput := tt.secret
				if secretInput == nil {
					return store.ReferenceFacts{}
				}
				return store.ReferenceFacts{Data: secretInput, Original: secretInput}
			}}
			f := &Fetcher{Network: newTestNetwork(t)}
			if tt.config != "" {
				f.RegistryConfig = filepath.Join(t.TempDir(), "config.json")
				testutil.WriteFileAt(t, f.RegistryConfig, tt.config)
			}
			repo := ociRepo("o", func(s *sourcev1.OCIRepositorySpec) {
				s.URL = "oci://ghcr.io/x/y"
				s.SecretRef = &manifest.LocalObjectReference{Name: "creds"}
			})

			_, err := fetchtest.Retry(t.Context(), func(context.Context) (source.PreparedFetch, error) {
				return (&operation{Fetcher: f, secrets: fInputs.lookup(repo)}).fetchSource(
					t.Context(),
					repo,
					&sourcecache.Policy{},
				)
			})
			missing, ok := errors.AsType[*source.MissingSecretError](err)
			assert.FatalIf(t, !ok || missing.RetryAmbient == nil || missing.Secret.Name != "creds",
				"unavailable auth lost lazy continuation: %v", err)

			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if _, err := fetchtest.Machine(ctx, missing); !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled continuation ran preparation: %v", err)
			}
		})
	}
}

type testFetcherSharedMachineFailureCallbackInputs struct {
	transport **http.Transport
}

func testFetcherSharedMachineFailureCallback(
	t *testing.T,
	testCaseInput testFetcherSharedMachineFailureCallbackInputs,
) {
	t.Helper()
	var requests atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	(*testCaseInput.transport).
		DialTLSContext = func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			defer func() { _ = server.Close() }()
			r, err := http.ReadRequest(bufio.NewReader(server))
			if err != nil {
				t.Error(err)
				return
			}
			_ = r.Body.Close()
			if requests.Add(1) == 1 {
				_, _ = io.WriteString(
					server,
					"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
				)
				return
			}
			close(entered)
			<-release
			_, _ = io.WriteString(
				server,
				"HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Basic realm=\"fixture\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
			)
		}()
		return client, nil
	}
	path := filepath.Join(t.TempDir(), "config.json")
	testutil.WriteFileAt(t, path, `{}`)
	op := &operation{
		Fetcher: &Fetcher{
			Network:        newTestNetwork(t),
			Cache:          cachetest.New(t, t.TempDir(), sourcecache.New),
			RegistryConfig: path,
		},
	}
	repo := ociRepo("shared", func(s *sourcev1.OCIRepositorySpec) { s.URL = "oci://registry.invalid/app" })
	for range 2 {
		_, err := fetchtest.Retry(t.Context(), func(context.Context) (source.PreparedFetch, error) {
			return op.fetchSource(t.Context(), repo, &sourcecache.Policy{})
		})
		response, ok := errors.AsType[*fetcherr.ResponseError](err)
		assert.FatalIf(t, !ok || response.StatusCode != http.StatusServiceUnavailable ||
			strings.Contains(err.Error(), "credential helper") ||
			requests.Load() != 1,
			"transient replay gained advice or retried: %v, requests=%d", err, requests.Load())
	}
	time.Sleep(time.Second)
	done := make(chan error, 2)
	go func() {
		_, err := fetchtest.Retry(t.Context(), func(context.Context) (source.PreparedFetch, error) {
			return op.fetchSource(t.Context(), repo, &sourcecache.Policy{})
		})
		done <- err
	}()
	<-entered
	testutil.WriteFileAt(t, path, `{}`)
	go func() {
		_, err := fetchtest.Retry(t.Context(), func(context.Context) (source.PreparedFetch, error) {
			return op.fetchSource(t.Context(), repo, &sourcecache.Policy{})
		})
		done <- err
	}()
	synctest.Wait()
	unblock()
	for range 2 {
		err := <-done
		assert.FatalIf(
			t,
			!errors.Is(err, auth.ErrBasicCredentialNotFound) || !errors.Is(err, manifest.ErrFlux),
			"shared error lost chain or remedies: %v",
			err,
		)
		for _, text := range []string{"no login entry for registry.invalid", "Docker config", "Helm's registry file", "credential helpers are not run", "plain auths entry"} {
			assert.ErrorIf(
				t,
				strings.Contains(err.Error(), text),
				"shared error retained obsolete advice %q: %v",
				text,
				err,
			)
		}
		for _, helper := range []string{"first", "second"} {
			assert.ErrorIf(
				t,
				strings.Contains(err.Error(), helper),
				"shared error named helper %q: %v",
				helper,
				err,
			)
		}
	}
	assert.FatalIf(t, requests.Load() != 2,
		"shared acquisition duplicated work: requests=%d", requests.Load())
}

type testFetcherSecretReferencesTailInputs struct {
	tests *[]struct {
		name string

		secret string

		wantText string

		material    map[string]any
		cert        bool
		proxy       bool
		unwired     bool
		wantMissing bool
		wantOwner   bool
	}
}

func testFetcherSecretReferencesTail(t *testing.T, inputs *testFetcherSecretReferencesTailInputs) {
	t.Helper()

	for _, tt := range *inputs.tests {
		t.Run(
			tt.name,
			func(t *testing.T) { testFetcherSecretReferencesCase(t, &tt) },
		)
	}
}
