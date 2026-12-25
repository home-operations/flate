package harness

import (
	"bytes"
	"errors"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"path"
	"strings"
	"syscall"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	"github.com/home-operations/flate/internal/cli"
	"github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
)

func transportPlan(t *testing.T, url string) *testfixture.Generated {
	t.Helper()
	plan, _, _ := fluxgen.DeleteApplication.GenerateHistorySelection(t, literalEntrySeed)
	for file, body := range plan.Files {
		var meta metav1.TypeMeta
		if err := yaml.Unmarshal([]byte(body), &meta); err == nil && meta.Kind == manifest.KindConfigMap {
			if url != "" {
				plan.Files[path.Join(path.Dir(file), "kustomization.yaml")] = manifesttest.Resources(url)
			} else {
				plan.Schema.Transport = []testfixture.Response{
					{
						Host:   "fixture.invalid",
						Method: http.MethodGet,
						Path:   "/manifest",
						Status: http.StatusOK,
						Body:   file,
					},
				}
			}
			return plan
		}
	}
	t.Fatal("missing transport payload")
	return nil
}

//nolint:paralleltest // The fixture replaces process-wide HTTP and Git transports.
func TestTransport_DeclaredHTTPS(t *testing.T) {
	previousHTTP := http.DefaultTransport
	previousResolver := net.DefaultResolver
	t.Run("fixture", func(t *testing.T) {
		plan := transportPlan(t, "")
		f := testfixture.PrepareGenerated(t, plan).Materialize(t)
		isolate(t, f)
		f.Responses = append(f.Responses, testfixture.Response{
			Host: "fixture.invalid", Method: http.MethodGet, Path: "/redirect",
			Status: http.StatusFound, Body: f.Responses[0].Body,
			Headers: map[string]string{"Location": "http://fixture.invalid/manifest"},
		})
		serve(t, f)
		transport := source.NewHTTPTransport(source.TransportMaterial{})
		defer transport.CloseIdleConnections()
		for _, url := range []string{
			"https://fixture.invalid/manifest", "https://undeclared.invalid/manifest",
			"http://fixture.invalid/manifest", "https://fixture.invalid/redirect",
		} {
			assertFixtureRequest(t, transport, f, url)
		}
	})
	if http.DefaultTransport != previousHTTP ||
		net.DefaultResolver != previousResolver {
		t.Fatal("fixture leaked HTTP or DNS state")
	}
}

//nolint:paralleltest // CLI invocations replace process-wide logging, environment and transports.
func TestTransport_CLIRejectsPlainHTTP(t *testing.T) {
	for _, tc := range []struct {
		name      string
		url       string
		wantError string
	}{
		{"non-loopback", "http://192.0.2.1:1/manifest.yaml", "fixture forbids plain HTTP and live endpoints"},
		{"loopback", "http://127.0.0.1:1/manifest.yaml", "connect: connection refused"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := transportPlan(t, tc.url)
			fixture := OpenGenerated(t, plan, GeneratedCutoff(t))
			fixture.fixture.Restore(t)
			previous, writer := slog.Default(), log.Writer()
			t.Cleanup(func() { slog.SetDefault(previous); log.SetOutput(writer) })
			var stdout, stderr bytes.Buffer
			inputs := fixture.invocationArgs(t, fixture.fixture.Plan.Steps[0].Invoke, nil)
			code := cli.Run(inputs.args, &stdout, &stderr, cli.RunConfig{GitTransports: fixture.transport.git})
			if code != 1 || !strings.Contains(stderr.String(), tc.wantError) {
				t.Fatalf(
					"unexpected plain HTTP result: code=%d stdout=%q stderr=%q",
					code,
					stdout.String(),
					stderr.String(),
				)
			}
		})
	}
}

func assertFixtureRequest(t *testing.T, transport *http.Transport, f *testfixture.Fixture, url string) {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	response, err := (&http.Client{Transport: transport}).Do(request)
	if url != "https://fixture.invalid/manifest" {
		if err == nil {
			response.Body.Close()
			t.Fatalf("undeclared transport admitted %s", url)
		}
		if strings.Contains(url, "/redirect") || strings.HasPrefix(url, "http://") {
			if !strings.Contains(err.Error(), "fixture forbids plain HTTP and live endpoints") {
				t.Fatalf("plain HTTP escaped fixture denial: %v", err)
			}
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != f.Read(t, f.Responses[0].Body, "") || response.StatusCode != http.StatusOK {
		t.Fatalf("declared response changed: status=%d body=%q", response.StatusCode, body)
	}
}

//nolint:paralleltest // The fixture replaces process-wide HTTP, DNS and Git transports.
func TestTransport_ResponseOverrides(t *testing.T) {
	plan := transportPlan(t, "")
	f := testfixture.PrepareGenerated(t, plan).Materialize(t)
	isolate(t, f)
	fixture := serve(t, f)
	transport := source.NewHTTPTransport(source.TransportMaterial{})
	defer transport.CloseIdleConnections()
	for range 2 {
		fixture.update(t, nil)
		assertFixtureRequest(t, transport, f, "https://fixture.invalid/manifest")
		fixture.update(t, []testfixture.Response{{
			Host: "fixture.invalid", Method: "GET", Path: "/manifest", Error: "connection-reset",
		}})
		request, err := http.NewRequestWithContext(
			t.Context(),
			http.MethodGet,
			"https://fixture.invalid/manifest",
			http.NoBody,
		)
		if err != nil {
			t.Fatal(err)
		}
		response, err := (&http.Client{Transport: transport}).Do(request)
		if response != nil {
			response.Body.Close()
		}
		if !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("declared reset lost its classification: %v", err)
		}
	}
}
