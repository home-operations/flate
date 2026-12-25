package render_test

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"golang.org/x/mod/modfile"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

func TestExternalModule_Render(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../../..")
	assert.NoError(t, err)
	goMod := filepath.Join(root, "go.mod")
	data, err := os.ReadFile(goMod)
	if err != nil {
		t.Fatalf("read repository go.mod: %v", err)
	}
	parsed, err := modfile.Parse(goMod, data, nil)
	if err != nil {
		t.Fatalf("parse repository go.mod: %v", err)
	}
	if parsed.Go == nil {
		t.Fatal("repository go.mod has no Go directive")
	}
	module := testutil.TempDir(t)
	writeClusters(t, filepath.Join(module, "base"), []string{"main", "test"}, false)
	clusters := []string{"main", "test", "utility"}
	writeClusters(t, filepath.Join(module, "head"), clusters, true)
	writeClusters(t, filepath.Join(module, "healthy"), clusters, false)
	// The underscore keeps the consumer out of this package so only the external module runs it.
	client, err := os.ReadFile("_client_test.go")
	assert.NoError(t, err)
	assert.NoError(t, os.WriteFile(filepath.Join(module, "client_test.go"), client, 0o644))
	assert.NoError(
		t,
		os.WriteFile(
			filepath.Join(module, "go.mod"),
			[]byte(
				"module sdkfixture\n\ngo "+parsed.Go.Version+
					"\n\nrequire github.com/home-operations/flate v0.0.0"+
					"\n\nreplace github.com/home-operations/flate => "+root+"\n",
			),
			0o644,
		),
	)
	cmd := exec.CommandContext(t.Context(), "go", "test", "-buildvcs=true", "-race", "-mod=mod", "-count=1", "-v", ".")
	cmd.Dir = module
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("external SDK module: %v\n%s", err, output)
	}
	for _, name := range []string{"TestRun_SelectOwnedSides", "TestRun_SelectInvalidIdentities", "TestRun_ValidationAndSharedError"} {
		assert.FatalIf(
			t,
			!bytes.Contains(output, []byte("--- PASS: "+name+" (")),
			"external test %s did not pass:\n%s",
			name,
			output,
		)
	}
	t.Logf("external SDK module:\n%s", output)
}

func writeClusters(t *testing.T, root string, clusters []string, head bool) {
	t.Helper()
	task := map[string]any{"version": "3", "tasks": map[string]any{"bootstrap": map[string]any{"cmds": []bool{true}}}}
	testutil.WriteFile(t, root, ".taskfiles/bootstrap/Taskfile.yaml", manifesttest.YAML(task))
	side := "base"
	if head {
		side = "head"
	}
	for _, cluster := range clusters {
		entry := "kubernetes/clusters/" + cluster
		source := manifesttest.GitRepository("flux-system", "cluster", "https://fixture.invalid/sdk")
		testutil.WriteManifests(t, root, entry+"/source.yaml", source)
		testutil.WriteManifests(t, root, entry+"/instance.yaml", &fluxopv1.FluxInstance{
			Name: fluxopv1.DefaultInstanceName, Namespace: source.Namespace,
			Spec: fluxopv1.FluxInstanceSpec{Sync: &fluxopv1.Sync{
				Kind: sourcev1.GitRepositoryKind,
				Name: source.Name,
				URL:  source.Spec.URL,
				Ref:  "refs/heads/main",
				Path: "./" + entry,
			}},
		})
		workload := "kubernetes/apps/" + cluster
		apps := manifesttest.KustomizationFrom(
			source.Namespace,
			"cluster-apps",
			"./"+workload,
			manifesttest.GitSource("", source.Name),
		)
		apps.Labels = map[string]string{"fixture": "selected"}
		apps.Spec.Interval.Duration = time.Minute
		testutil.WriteManifests(t, root, entry+"/apps.yaml", apps)
		resource := "cm.yaml"
		if head && cluster == "test" {
			resource = "missing.yaml"
		}
		testutil.WriteFile(t, root, workload+"/kustomization.yaml", manifesttest.Resources(resource))
		config := manifesttest.ConfigMap("", "workload", map[string]string{"value": cluster + "-" + side})
		testutil.WriteManifests(t, root, workload+"/cm.yaml", config)
	}
}
