package cli

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"helm.sh/helm/v4/pkg/registry"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_ProviderCredentialPolicy(t *testing.T) {
	server := httptest.NewTLSServer(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusUnauthorized) }),
	)
	t.Cleanup(server.Close)
	root := substitutionFixture(t, nil, "local")
	testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources("flux.yaml", "source.yaml", "remote.yaml"))
	source := &sourcev1.OCIRepository{Name: "cloud", Namespace: "apps", Spec: sourcev1.OCIRepositorySpec{
		Provider: sourcev1.AmazonOCIProvider,
		Insecure: true,
		URL:      (&url.URL{Scheme: registry.OCIScheme, Host: strings.TrimPrefix(server.URL, "https://"), Path: "image"}).String(),
	}}
	testutil.WriteManifests(t, root, "source.yaml", source)
	testutil.WriteManifests(t, root, "remote.yaml", manifesttest.KustomizationFrom(
		source.Namespace, "remote", "./remote",
		kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: source.Name},
	))
	config := filepath.Join(t.TempDir(), "config.json")
	testutil.WriteFileAt(t, config, `{"auths":{}}`)
	for _, tc := range []struct {
		name, selection string
		want            int
	}{
		{name: "default", want: 1}, {name: "ConfigMap", selection: "ConfigMap", want: 1}, {name: "Secret", selection: "Secret"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := runCLI(
				t,
				"build",
				"all",
				"--path",
				root,
				"--registry-config",
				config,
				"--allow-missing-kinds="+tc.selection,
				"--concurrency=2",
			)
			out, diagnostic, code := cli.stdout, cli.stderr, cli.code
			assert.FatalIf(
				t,
				code != tc.want || !strings.Contains(out, "value: local"),
				"provider blocked unrelated output: exit=%d %s %s",
				code,
				out,
				diagnostic,
			)
			assert.FatalIf(
				t,
				code == 0 && !strings.Contains(diagnostic, "SourceCredentialsUnavailable"),
				"missing source warning: %s",
				diagnostic,
			)
		})
	}
}
