package loader

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest // The transport trap changes process-global HTTP and Git clients.
func TestFinalizeIndex_ConfigurationCoverage(t *testing.T) {
	trap := &configurationReadTrap{}
	previousHTTP := http.DefaultTransport
	http.DefaultTransport = trap
	t.Cleanup(func() {
		http.DefaultTransport = previousHTTP
	})
	for _, tc := range []struct {
		name, config string
		warn         bool
	}{
		{"namespace wrapper", manifesttest.YAML(types.Kustomization{Namespace: "apps", Resources: []string{"plugin.yaml"}}), false},
		{"custom label operand", manifesttest.YAML(types.Kustomization{Resources: []string{"plugin.yaml"}, Labels: []types.Label{{Pairs: map[string]string{"hidden": "value"}, FieldSpecs: []types.FieldSpec{{Path: "files"}}}}}), true},
		{"metadata label", manifesttest.YAML(types.Kustomization{Resources: []string{"plugin.yaml"}, Labels: []types.Label{{Pairs: map[string]string{"owner": "apps"}, FieldSpecs: []types.FieldSpec{{Path: "metadata/labels"}}}}}), false},
		{"operand rewrite", manifesttest.YAML(types.Kustomization{Resources: []string{"plugin.yaml"}, Patches: []types.Patch{{Target: &types.Selector{Kind: "ConfigMapGenerator"}, Patch: manifesttest.JSONPatch("replace", "/files/0", "hidden.txt")}}}), true},
		{"aggregate", manifesttest.YAML(types.Kustomization{Resources: []string{"plugin.yaml", "https://example.invalid/z.yaml", "https://example.invalid/a.yaml"}, Patches: []types.Patch{{Path: "operand-patch"}}}), true},
		{"unknown plugin", manifesttest.Resources("plugin.yaml", "unknown.yaml"), true},
		{"remote file", manifesttest.YAML(types.Kustomization{Generators: []string{"https://example.invalid/plugin.yaml"}}), true},
		{"remote Git directory", manifesttest.YAML(types.Kustomization{Generators: []string{"https://example.invalid/configs.git//generators?ref=main"}}), true},
		{"remote subtree", manifesttest.Resources("https://example.invalid/configs.git//generators?ref=main"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testFinalizeIndexConfigurationCoverageCase(t, &tc)
		},
		)
	}
	assert.Equal(t, trap.calls, 0)
}

func testFinalizeIndexConfigurationCoverageCase(
	t *testing.T,
	testCaseInput *struct {
		name   string
		config string
		warn   bool
	},
) {
	t.Helper()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Generators: []string{"../config"}}),
	)
	testutil.WriteFile(t, root, "config/kustomization.yaml", testCaseInput.config)
	testutil.WriteManifests(
		t,
		root,
		"config/plugin.yaml",
		manifesttest.Builtin("values", &builtins.ConfigMapGeneratorPlugin{FileSources: []string{"value.txt"}}),
	)
	opaquePlugin := manifesttest.Builtin(
		"opaque",
		&builtins.ConfigMapGeneratorPlugin{FileSources: []string{"../shared/value.txt"}},
	)
	opaquePlugin.SetAPIVersion("example.invalid/v1")
	opaquePlugin.SetKind("UnknownPlugin")
	testutil.WriteFile(
		t,
		root,
		"config/unknown.yaml",
		manifesttest.YAML(opaquePlugin),
	)
	testutil.WriteFile(t, root, "apps/value.txt", "known")
	testutil.WriteFile(t, root, "shared/value.txt", "hidden remote input")
	testutil.WriteFile(
		t,
		root,
		"clean/kustomization.yaml",
		manifesttest.Resources("https://example.invalid/ordinary.yaml"),
	)
	s := store.New()
	owner := &manifest.Kustomization{Name: "apps", Namespace: "apps", Path: "./apps"}
	s.AddObject(owner)
	s.AddObject(&manifest.Kustomization{Name: "clean", Namespace: "clean", Path: "./clean"})
	l := New(s)
	rendererFixture(t, l, root)
	first := s.Warnings()
	if testCaseInput.warn {
		assert.FatalIf(t, len(first) != 1 || first[0].Resource != owner.Named() ||
			first[0].Category != manifest.WarnIncompleteInputCoverage ||
			first[0].Count != 1 ||
			!strings.Contains(
				first[0].Message,
				"render the full tree to inspect all inputs",
			), "incomplete warning = %+v", first)
	} else {
		assert.FatalIf(t, len(first) != 0, "safe namespace wrapper warned: %+v", first)
	}
	if !strings.HasPrefix(testCaseInput.name, "remote") {
		assert.Diff(
			t,
			l.Index.Readers["apps/value.txt"],
			[]manifest.FileReader{{Reader: owner.Named(), Source: manifest.BootstrapSourceID}},
		)
	}
	if testCaseInput.warn {
		declaring := "config/kustomization.yaml"
		if testCaseInput.name == "unknown plugin" {
			declaring = "config/unknown.yaml"
		}
		assert.FatalIf(t, len(first[0].Detail) == 0 || !strings.Contains(first[0].Detail[0], declaring) ||
			!slices.IsSorted(first[0].Detail), "missing declaring source or unstable detail: %+v", first)
	}
	assert.FatalIf(
		t,
		len(l.Index.Readers["shared/value.txt"]) != 0,
		"%s",
		"opaque remote content invented a local reader",
	)
	assert.FatalIf(
		t,
		testCaseInput.name == "unknown plugin" && !slices.ContainsFunc(first[0].Detail, func(detail string) bool {
			return strings.Contains(detail, "unknown plugin configuration may read additional files")
		}),
		"missing unknown-plugin uncertainty: %+v",
		first,
	)
	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.NoError(t, err)
	}
	assert.Diff(t, s.Warnings(), first)
}
