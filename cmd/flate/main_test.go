package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/KimMachineGun/automemlimit/memlimit"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestTuneGC_Overrides(t *testing.T) {
	for _, tt := range []struct {
		name          string
		gogc          string
		gomemlimit    string
		wantGCPercent int
		wantLimit     int64
	}{
		{name: "empty overrides", wantGCPercent: 400, wantLimit: 858993459},
		{name: "GOGC numeric", gogc: "100", wantGCPercent: 100, wantLimit: 858993459},
		{name: "GOGC off", gogc: "off", wantGCPercent: 100, wantLimit: 858993459},
		{name: "GOMEMLIMIT", gomemlimit: "800MiB", wantGCPercent: 400, wantLimit: 2 << 30},
		{name: "both", gogc: "100", gomemlimit: "800MiB", wantGCPercent: 100, wantLimit: 2 << 30},
	} {
		t.Run(tt.name, func(t *testing.T) {
			gcPercent := debug.SetGCPercent(100)
			memoryLimit := debug.SetMemoryLimit(2 << 30)
			t.Cleanup(func() {
				debug.SetGCPercent(gcPercent)
				debug.SetMemoryLimit(memoryLimit)
			})
			t.Setenv("GOGC", tt.gogc)
			t.Setenv("GOMEMLIMIT", tt.gomemlimit)
			if tt.gomemlimit == "" {
				assert.NoError(t, os.Unsetenv("GOMEMLIMIT"))
			}
			t.Setenv("AUTOMEMLIMIT", "")
			assert.NoError(t, os.Unsetenv("AUTOMEMLIMIT"))
			tuneGC(func(options ...memlimit.Option) (int64, error) {
				limit, err := memlimit.Set(append(options, memlimit.WithProvider(memlimit.Limit(1<<30)))...)
				assert.NoError(t, err)
				return limit, err
			})
			assert.Equal(t, debug.SetGCPercent(100), tt.wantGCPercent)
			assert.Equal(t, debug.SetMemoryLimit(-1), tt.wantLimit)
		})
	}
}

//nolint:paralleltest // The subprocess changes the package version and os.Args before calling main.
func TestMain_RegistryUserAgent(t *testing.T) {
	const rootEnv = "FLATE_TEST_REGISTRY_USER_AGENT_ROOT"
	const testVersion = "v0.99.0"
	const registryConfig = "registry.json"
	if root := os.Getenv(rootEnv); root != "" {
		// The release linker populates this variable before main starts.
		version = testVersion
		//nolint:reassign // The test subprocess gives the real CLI its process arguments.
		os.Args = []string{
			"flate", "build", "all", "--path", root, "--concurrency=2", "--no-progress", "--cache-dir=",
			"--registry-config", filepath.Join(root, registryConfig),
		}
		main()
		return
	}

	var agent atomic.Pointer[string]
	registry := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		agent.CompareAndSwap(nil, new(r.UserAgent()))
		http.NotFound(w, r)
	}))
	t.Cleanup(registry.Close)
	root := t.TempDir()
	testutil.WriteFile(t, root, registryConfig, `{"auths":{"example.invalid":{}}}`)
	testutil.WriteFile(
		t,
		root,
		"release.yaml",
		manifesttest.Manifests(
			&helmv2.HelmRelease{
				Name:      "demo",
				Namespace: "apps",
				Spec: helmv2.HelmReleaseSpec{
					Interval: metav1.Duration{Duration: time.Hour},
					Chart: &helmv2.HelmChartTemplate{
						Kind: sourcev1.OCIRepositoryKind,
						Spec: helmv2.HelmChartTemplateSpec{
							URL:       "oci://" + strings.TrimPrefix(registry.URL, "https://") + "/demo",
							Insecure:  true,
							Reference: &sourcev1.OCIRepositoryRef{Tag: "1.0.0"},
						},
					},
				},
			},
		),
	)

	executable, err := os.Executable()
	assert.NoError(t, err)
	cmd := exec.CommandContext(t.Context(), executable, "-test.run=^TestMain_RegistryUserAgent$")
	cmd.Env = append(os.Environ(), rootEnv+"="+root)
	output, err := cmd.CombinedOutput()
	if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 1 {
		t.Fatalf("expected missing chart to exit with code 1, got %v:\n%s", err, output)
	}
	got := agent.Load()
	if got == nil {
		t.Fatalf("flate sent no registry request:\n%s", output)
	}
	assert.Equal(t, *got, "flate/"+testVersion)
}
