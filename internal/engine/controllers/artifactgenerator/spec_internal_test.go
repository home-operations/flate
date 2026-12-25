package artifactgenerator

import (
	"fmt"
	"strings"
	"testing"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	sourcewatcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestArtifactGenerator_Validation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		edit  func(map[string]any, map[string]any, map[string]any, map[string]any)
		valid bool
	}{
		{"omitted_strategy", func(_, _, _, _ map[string]any) {}, true},
		{"sources_required", func(spec, _, _, _ map[string]any) { delete(spec, "sources") }, false},
		{"sources_empty", func(spec, _, _, _ map[string]any) { spec["sources"] = []any{} }, false},
		{"sources_type", func(spec, _, _, _ map[string]any) { spec["sources"] = "repo" }, false},
		{"source_type", func(spec, _, _, _ map[string]any) { spec["sources"] = []any{"repo"} }, false},
		{"path_pattern_type", func(spec, _, _, _ map[string]any) { spec["pathPattern"] = 12 }, false},
		{"sources_at_cap", func(spec, _, _, _ map[string]any) {
			sources := make([]any, 0, 1000)
			for i := range 1000 {
				sources = append(sources, map[string]any{"alias": fmt.Sprintf("repo%d", i), "name": "repo", "kind": sourcev1.GitRepositoryKind})
			}
			spec["sources"] = sources
		}, true},
		{"sources_over_cap", func(spec, _, _, _ map[string]any) {
			sources := make([]any, 0, 1001)
			for i := range 1001 {
				sources = append(sources, map[string]any{"alias": fmt.Sprintf("repo%d", i), "name": "repo", "kind": sourcev1.GitRepositoryKind})
			}
			spec["sources"] = sources
		}, false},
		{"duplicate_alias", func(spec, source, _, _ map[string]any) { spec["sources"] = []any{source, source} }, false},
		{"alias_at_cap", func(_, source, _, _ map[string]any) { source["alias"] = strings.Repeat("a", 63) }, true},
		{"alias_over_cap", func(_, source, _, _ map[string]any) { source["alias"] = strings.Repeat("a", 64) }, false},
		{"alias_required", func(_, source, _, _ map[string]any) { delete(source, "alias") }, false},
		{"alias_syntax", func(_, source, _, _ map[string]any) { source["alias"] = "UPPER" }, false},
		{"source_name_at_cap", func(_, source, _, _ map[string]any) { source["name"] = strings.Repeat("a", 253) }, true},
		{"source_name_over_cap", func(_, source, _, _ map[string]any) { source["name"] = strings.Repeat("a", 254) }, false},
		{"source_name_required", func(_, source, _, _ map[string]any) { delete(source, "name") }, false},
		{"namespace_at_cap", func(_, source, _, _ map[string]any) { source["namespace"] = strings.Repeat("a", 63) }, true},
		{"namespace_over_cap", func(_, source, _, _ map[string]any) { source["namespace"] = strings.Repeat("a", 64) }, false},
		{"null_namespace", func(_, source, _, _ map[string]any) { source["namespace"] = nil }, false},
		{"namespace_type", func(_, source, _, _ map[string]any) { source["namespace"] = 1 }, false},
		{"null_source", func(spec, _, _, _ map[string]any) { spec["sources"] = []any{nil} }, false},
		{"copy_type", func(_, _, output, _ map[string]any) { output["copy"] = "invalid" }, false},
		{"copy_entry_type", func(_, _, output, _ map[string]any) { output["copy"] = []any{"invalid"} }, false},
		{"exclude_type", func(_, _, _, op map[string]any) { op["exclude"] = "invalid" }, false},
		{"exclude_entry_type", func(_, _, _, op map[string]any) { op["exclude"] = []any{1} }, false},
		{"metadata_string_map", func(spec, _, _, _ map[string]any) {
			spec["commonMetadata"] = map[string]any{"labels": map[string]string{"app": "test"}}
		}, true},
		{"metadata_type", func(spec, _, _, _ map[string]any) { spec["commonMetadata"] = "invalid" }, false},
		{"metadata_value_type", func(spec, _, _, _ map[string]any) {
			spec["commonMetadata"] = map[string]any{"labels": map[string]any{"app": 1}}
		}, false},
		{"explicit_empty_namespace", func(_, source, _, _ map[string]any) { source["namespace"] = "" }, false},
		{"unsupported_kind", func(_, source, _, _ map[string]any) { source["kind"] = "HelmRepository" }, false},
		{"oci_source", func(_, source, _, _ map[string]any) { source["kind"] = "OCIRepository" }, true},
		{"bucket_source", func(_, source, _, _ map[string]any) { source["kind"] = "Bucket" }, true},
		{"chart_source", func(_, source, _, _ map[string]any) { source["kind"] = "HelmChart" }, true},
		{"artifact_source", func(_, source, _, _ map[string]any) { source["kind"] = "ExternalArtifact" }, true},
		{"path_pattern_at_cap", func(spec, _, _, _ map[string]any) { spec["pathPattern"] = "@repo/" + strings.Repeat("a", 1018) }, true},
		{"path_pattern_over_cap", func(spec, _, _, _ map[string]any) { spec["pathPattern"] = strings.Repeat("a", 1025) }, false},
		{"artifacts_required", func(spec, _, _, _ map[string]any) { delete(spec, "artifacts") }, false},
		{"artifacts_type", func(spec, _, _, _ map[string]any) { spec["artifacts"] = "output" }, false},
		{"artifacts_at_cap", func(spec, _, _, op map[string]any) {
			outputs := make([]any, 0, 1000)
			for i := range 1000 {
				outputs = append(outputs, map[string]any{"name": fmt.Sprintf("output%d", i), "copy": []any{op}})
			}
			spec["artifacts"] = outputs
		}, true},
		{"artifacts_over_cap", func(spec, _, _, op map[string]any) {
			outputs := make([]any, 0, 1001)
			for i := range 1001 {
				outputs = append(outputs, map[string]any{"name": fmt.Sprintf("output%d", i), "copy": []any{op}})
			}
			spec["artifacts"] = outputs
		}, false},
		{"duplicate_template_name", func(spec, _, output, _ map[string]any) { spec["artifacts"] = []any{output, output} }, false},
		{"default_namespace_duplicate", func(spec, _, _, op map[string]any) {
			spec["artifacts"] = append(spec["artifacts"].([]any), map[string]any{"name": "output", "namespace": "apps", "copy": []any{op}})
		}, false},
		{"same_name_across_namespaces", func(spec, _, _, op map[string]any) {
			spec["artifacts"] = append(spec["artifacts"].([]any), map[string]any{"name": "output", "namespace": "other", "copy": []any{op}})
		}, true},
		{"invalid_namespace", func(_, _, output, _ map[string]any) { output["namespace"] = "not_valid" }, false},
		{"long_authored_template", func(spec, _, output, _ map[string]any) {
			spec["pathPattern"] = "@repo/{app}"
			output["name"] = strings.Repeat("{app}", 204)
			output["namespace"] = strings.Repeat("{app}", 204)
		}, true},
		{"inputs_known", func(_, _, output, _ map[string]any) { output["inputsFrom"] = "@repo/settings.yaml" }, true},
		{"inputs_artifact", func(_, _, output, _ map[string]any) { output["inputsFrom"] = "@artifact/settings.yaml" }, true},
		{"inputs_unknown_alias", func(_, _, output, _ map[string]any) { output["inputsFrom"] = "@missing/settings.yaml" }, false},
		{"inputs_empty_path", func(_, _, output, _ map[string]any) { output["inputsFrom"] = "@repo/" }, false},
		{"inputs_bad_selector", func(_, _, output, _ map[string]any) { output["inputsFrom"] = "settings.yaml" }, false},
		{"inputs_no_pattern", func(_, _, output, _ map[string]any) { output["inputsFrom"] = "@repo/{app}/settings.yaml" }, false},

		{"output_name_required", func(_, _, output, _ map[string]any) { delete(output, "name") }, false},
		{"output_name_at_cap", func(_, _, output, _ map[string]any) { output["name"] = strings.Repeat("a", 253) }, true},
		{"output_name_over_cap", func(_, _, output, _ map[string]any) { output["name"] = strings.Repeat("a", 254) }, false},
		{"copy_required", func(_, _, output, _ map[string]any) { delete(output, "copy") }, false},
		{"selector_at_cap", func(_, source, output, _ map[string]any) {
			source["alias"] = strings.Repeat("a", 63)
			output["revision"] = "@" + strings.Repeat("a", 63)
		}, true},
		{"selector_over_cap", func(_, _, output, _ map[string]any) { output["originRevision"] = "@" + strings.Repeat("a", 64) }, false},
		{"selector_prefix", func(_, _, output, _ map[string]any) { output["revision"] = "repo" }, false},
		{"selector_with_path", func(_, _, output, _ map[string]any) { output["revision"] = "@repo/" }, false},
		{"unknown_revision", func(_, _, output, _ map[string]any) { output["revision"] = "@missing" }, false},
		{"absent_origin_alias", func(_, _, output, _ map[string]any) { output["originRevision"] = "@missing" }, false},
		{"from_required", func(_, _, _, op map[string]any) { delete(op, "from") }, false},
		{"from_at_cap", func(_, _, _, op map[string]any) { op["from"] = "@repo/" + strings.Repeat("a", 1018) }, true},
		{"from_over_cap", func(_, _, _, op map[string]any) { op["from"] = "@repo/" + strings.Repeat("a", 1019) }, false},
		{"to_required", func(_, _, _, op map[string]any) { delete(op, "to") }, false},
		{"to_at_cap", func(_, _, _, op map[string]any) { op["to"] = "@artifact/" + strings.Repeat("a", 1014) }, true},
		{"to_over_cap", func(_, _, _, op map[string]any) { op["to"] = "@artifact/" + strings.Repeat("a", 1015) }, false},
		{"exclude_at_cap", func(_, _, _, op map[string]any) { op["exclude"] = make([]string, 100) }, true},
		{"exclude_over_cap", func(_, _, _, op map[string]any) { op["exclude"] = make([]string, 101) }, false},
		{"exclude_pattern_at_cap", func(_, _, _, op map[string]any) { op["exclude"] = []string{strings.Repeat("a", 1024)} }, true},
		{"exclude_pattern_over_cap", func(_, _, _, op map[string]any) { op["exclude"] = []string{strings.Repeat("a", 1025)} }, false},
		{"exclude_glob_invalid", func(_, _, _, op map[string]any) { op["exclude"] = []string{"["} }, false},
		{"strategy_empty", func(_, _, _, op map[string]any) { op["strategy"] = "" }, false},
		{"strategy_null", func(_, _, _, op map[string]any) { op["Strategy"] = nil }, true},
		{"strategy_null_keeps_empty", func(_, _, _, op map[string]any) {
			op["Strategy"], op["strategy"] = "", nil
		}, false},
		{"strategy_valid_replaces_empty", func(_, _, _, op map[string]any) {
			op["Strategy"], op["strategy"] = "", sourcewatcherv1.OverwriteStrategy
		}, true},
		{"strategy_empty_replaces_valid", func(_, _, _, op map[string]any) {
			op["Strategy"], op["strategy"] = sourcewatcherv1.MergeStrategy, ""
		}, false},
		{"copy_collision_reuses_operation", func(_, _, output, op map[string]any) {
			op["Strategy"] = ""
			output["Copy"], output["copy"] = output["copy"], []any{map[string]any{"strategy": nil}}
		}, false},
		{"artifacts_collision_reuses_output", func(spec, _, output, op map[string]any) {
			op["strategy"] = ""
			spec["Artifacts"], spec["artifacts"] = []any{output}, []any{map[string]any{"copy": []any{map[string]any{
				"strategy": sourcewatcherv1.OverwriteStrategy,
			}}}}
		}, true},
		{"strategy_invalid", func(_, _, _, op map[string]any) { op["strategy"] = "Append" }, false},
		{"explicit_overwrite", func(_, _, _, op map[string]any) { op["strategy"] = sourcewatcherv1.OverwriteStrategy }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testArtifactGeneratorValidationCase2(t, testArtifactGeneratorValidationCase2Inputs{tc: &tc})
		},
		)
	}
}

func TestValidateGlob_BraceBound(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, pattern string
		valid         bool
	}{
		{"at_cap", "{" + strings.Repeat("a,", 20) + "z}", true},
		{"over_cap", "{" + strings.Repeat("a,", 21) + "z}", false},
		{"escaped_commas", "{" + strings.Repeat(`a\,`, 21) + "z}", true},
		{"outside_braces", strings.Repeat("a,", 21), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			{
				err := validateGlob(tc.pattern)
				assert.FatalIf(t, (err == nil) != tc.valid, "validateGlob() = %v; valid=%v", err, tc.valid)
			}
		})
	}
}

func testArtifactGeneratorValidationCase(t *testing.T, testCaseInput *struct {
	name string

	edit  func(map[string]any, map[string]any, map[string]any, map[string]any)
	valid bool
},
) {
	t.Helper()

	source := map[string]any{"alias": "repo", "name": "repo", "kind": sourcev1.GitRepositoryKind}
	op := map[string]any{"from": "@repo/file", "to": "@artifact/file"}
	output := map[string]any{"name": "output", "copy": []any{op}}
	spec := map[string]any{"sources": []any{source}, "artifacts": []any{output}}
	testCaseInput.edit(spec, source, output, op)
	decoded, err := (&manifest.RawObject{Spec: spec}).ArtifactGeneratorSpec()
	if err == nil {
		_, err = validateSpec(&decoded, "apps")
	}
	assert.FatalIf(
		t,
		(err == nil) != testCaseInput.valid,
		"specification validation = %v; valid=%v",
		err,
		testCaseInput.valid,
	)
	assert.FatalIf(t, (testCaseInput.name == "from_required" || testCaseInput.name == "to_required") &&
		!strings.Contains(
			err.Error(),
			"copy operation outside API bounds",
		), "required path diagnostic = %v", err)
	switch testCaseInput.name {
	case "strategy_empty",
		"strategy_null_keeps_empty",
		"strategy_empty_replaces_valid",
		"copy_collision_reuses_operation":
		assert.Equal(t, err.Error(), `unsupported strategy ""`)
	case "strategy_invalid":
		assert.Equal(t, err.Error(), `unsupported strategy "Append"`)
	}
}

type testArtifactGeneratorValidationCase2Inputs struct {
	tc *struct {
		name  string
		edit  func(map[string]any, map[string]any, map[string]any, map[string]any)
		valid bool
	}
}

func testArtifactGeneratorValidationCase2(t *testing.T, testCaseInput testArtifactGeneratorValidationCase2Inputs) {
	t.Helper()

	testArtifactGeneratorValidationCase(t, testCaseInput.tc)
}

func TestValidateSpec_NamespaceMetadataSource(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, path, pattern, inputsFrom, want string
	}{
		{name: "known_alias", path: "@repo/metadata.yaml"},
		{name: "artifact_alias", path: "@artifact/metadata.yaml"},
		{name: "capture_with_pattern", path: "@repo/{Tenant}.yaml", pattern: "@repo/{Tenant}"},
		{
			name: "capture_without_pattern", path: "@repo/{Tenant}.yaml",
			want: `namespaces metadata fromSource path "@repo/{Tenant}.yaml" uses capture placeholders but pathPattern is not set`,
		},
		{
			name: "unknown_alias", path: "@unknown/metadata.yaml",
			want: `namespaces metadata fromSource path "@unknown/metadata.yaml": source alias 'unknown' not found`,
		},
		{
			name: "bad_format", path: "@repo/",
			want: `namespaces metadata fromSource path "@repo/": path must be in the format '@<alias>/<path>'`,
		},
		{
			name: "output_before_namespace_metadata", inputsFrom: "@unknown/inputs.yaml", path: "metadata.yaml",
			want: `artifact output inputsFrom "@unknown/inputs.yaml": source alias 'unknown' not found`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			spec := manifest.ArtifactGeneratorSpec{
				PathPattern: tc.pattern,
				Sources: []sourcewatcherv1.SourceReference{
					{Alias: "repo", Name: "repo", Kind: manifest.KindGitRepository},
				},
				OutputArtifacts: []sourcewatcherv1.OutputArtifact{{
					Name:       "output",
					InputsFrom: tc.inputsFrom,
					Copy:       []sourcewatcherv1.CopyOperation{{From: "@repo/file", To: "@artifact/file"}},
				}},
				ManagedNamespaces: &sourcewatcherv1.ManagedNamespaces{
					Metadata: &sourcewatcherv1.ManagedNamespacesMetadata{
						FromSource: &sourcewatcherv1.NamespaceMetadataFromSource{Path: tc.path},
					},
				},
			}
			_, err := validateSpec(&spec, "apps")
			if tc.want == "" {
				assert.NoError(t, err)
				return
			}
			assert.FatalIf(t, err == nil, "expected spec validation error")
			assert.Equal(t, err.Error(), tc.want)
		})
	}
}
