package cli

import (
	"encoding/json"
	"path/filepath"
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/testfixture"
)

//nolint:paralleltest // runCLI changes process-global logging.
func TestRun_ResourceSetUsesGeneratedArtifactInputs(t *testing.T) {
	fixture := testfixture.Materialize(t, "artifact-provider-inputs", "generated-artifact-values")
	args := artifactProviderArgs(fixture.Repo)
	before := artifactProviderConfigMaps(t, args)
	assert.Diff(t, before.messages, map[string]string{"deployment": "before", "red-apps-local": "before-app-red"})

	applyOracleEdits(t, fixture)
	diff := runCLI(t, slices.Concat([]string{"diff", "all", "--base", "HEAD", "-o", "json"}, args)...)
	assert.Equal(t, diff.stderr, "")
	assert.Equal(t, diff.code, 0)
	var report membershipResult
	assert.NoError(t, json.Unmarshal([]byte(diff.stdout), &report))
	index := slices.IndexFunc(report.Changes, func(change membershipChange) bool {
		return change.Kind == "ConfigMap" && change.Name == "red-apps-local"
	})
	assert.FatalIf(t, index < 0, "diff is missing the ResourceSet's ConfigMap")
	change := &report.Changes[index]
	old, _ := change.Old["data"].(map[string]any)
	current, _ := change.New["data"].(map[string]any)
	assert.Equal(t, old["message"], any("before-app-red"))
	assert.Equal(t, current["message"], any("after-app-red"))

	after := artifactProviderConfigMaps(t, append(args, "--base", "HEAD"))
	assert.Diff(t, after.messages, map[string]string{"deployment": "after", "red-apps-local": "after-app-red"})
}

//nolint:paralleltest // runCLI changes process-global logging.
func TestRun_ResourceSetNamespaceRelabel(t *testing.T) {
	for _, tc := range []struct {
		name string
		red  bool
	}{
		{name: "namespace-label-removed"},
		{name: "namespace-label-added", red: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := testfixture.Materialize(t, "artifact-provider-inputs", tc.name)
			applyOracleEdits(t, fixture)

			args := artifactProviderArgs(fixture.Repo)
			full := artifactProviderConfigMaps(t, args)
			want := map[string]string{"cfg-app-blue": "", "cfg-fixed-blue": ""}
			if tc.red {
				want["cfg-app-red"] = ""
			}
			assert.Diff(t, full.messages, want)
			changed := artifactProviderConfigMaps(t, append(args, "--base", "HEAD"))
			assert.Diff(t, changed.stdout, full.stdout)
		})
	}
}

func artifactProviderArgs(root string) []string {
	return []string{"--path", filepath.Join(root, "entry"), "--no-progress", "--cache-dir", "", "--concurrency", "2"}
}

type artifactProviderBuild struct {
	messages map[string]string
	stdout   string
}

func artifactProviderConfigMaps(t *testing.T, args []string) artifactProviderBuild {
	t.Helper()
	result := runCLI(t, append([]string{"build", "all", "--only-kinds", "ConfigMap", "-o", "json"}, args...)...)
	assert.Equal(t, result.stderr, "")
	assert.Equal(t, result.code, 0)
	var docs []struct {
		Metadata struct {
			Name string `json:"name"`
		} `json:"metadata"`
		Data map[string]string `json:"data"`
	}
	assert.NoError(t, json.Unmarshal([]byte(result.stdout), &docs))
	messages := make(map[string]string, len(docs))
	for _, doc := range docs {
		name := doc.Metadata.Name
		_, duplicate := messages[name]
		assert.FatalIf(t, duplicate, "duplicate ConfigMap %q", name)
		messages[name] = doc.Data["message"]
	}
	return artifactProviderBuild{messages: messages, stdout: result.stdout}
}
