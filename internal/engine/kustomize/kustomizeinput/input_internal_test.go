package kustomizeinput

import (
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"

	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/yaml"
	syaml "sigs.k8s.io/yaml"
)

//nolint:staticcheck // Kustomize still accepts bases and the separate JSON and strategic patch lists.
func TestKustomization_Inputs(t *testing.T) {
	t.Parallel()
	selected := types.Kustomization{Resources: []string{"../base"}}
	ignored := types.Kustomization{Resources: []string{"ignored"}}
	shadow := yaml.MustParse(manifesttest.YAML(ignored))
	shadow.Field("resources").Key.YNode().Value = "Resources"
	body := manifesttest.YAML(selected)
	alias := func(scalar bool) string {
		doc := yaml.MustParse(body)
		node := doc.Field("resources").Value.YNode()
		if scalar {
			node = node.Content[0]
		}
		target := *node
		target.Anchor = "input"
		*node = yaml.Node{Kind: yaml.AliasNode, Alias: &target, Value: target.Anchor}
		doc.YNode().Content = append(
			[]*yaml.Node{yaml.NewScalarRNode(target.Anchor).YNode(), &target},
			doc.YNode().Content...)
		return doc.MustString()
	}
	for _, tc := range []struct {
		name, body, want string
		role             Role
	}{
		{"resource", manifesttest.Resources("../base"), "../base", Resource},
		{"base", manifesttest.YAML(types.Kustomization{Bases: []string{"../base"}}), "../base", Resource},
		{"component", manifesttest.YAML(types.Kustomization{Components: []string{"../common"}}), "../common", Component},
		{"patch", manifesttest.YAML(types.Kustomization{Patches: []types.Patch{{Path: "../patch"}}}), "../patch", File},
		{"json patch", manifesttest.YAML(types.Kustomization{PatchesJson6902: []types.Patch{{Path: "../patch"}}}), "../patch", File},
		{"strategic patch", manifesttest.YAML(types.Kustomization{PatchesStrategicMerge: []types.PatchStrategicMerge{"../patch"}}), "../patch", File},
		{"replacement", manifesttest.YAML(types.Kustomization{Replacements: []types.ReplacementField{{Path: "../rules"}}}), "../rules", File},
		{"configuration", manifesttest.YAML(types.Kustomization{Configurations: []string{"../config"}}), "../config", File},
		{"crd", manifesttest.YAML(types.Kustomization{Crds: []string{"../crd"}}), "../crd", File},
		{"schema", manifesttest.YAML(types.Kustomization{OpenAPI: map[string]string{"path": "../schema"}}), "../schema", File},
		{"generator file", manifesttest.YAML(types.Kustomization{ConfigMapGenerator: []types.ConfigMapArgs{{Name: "data", FileSources: []string{"key=../input"}}}}), "../input", File},
		{"secret file", manifesttest.YAML(types.Kustomization{SecretGenerator: []types.SecretArgs{{Name: "data", FileSources: []string{"../input"}}}}), "../input", File},
		{"environment", manifesttest.YAML(types.Kustomization{ConfigMapGenerator: []types.ConfigMapArgs{{Name: "data", EnvSources: []string{"../env"}}}}), "../env", File},
		{"singular environment", manifesttest.YAML(types.Kustomization{SecretGenerator: []types.SecretArgs{{Name: "data", EnvSource: "../env"}}}), "../env", File},
		{"generator", manifesttest.YAML(types.Kustomization{Generators: []string{"../plugin"}}), "../plugin", Configuration},
		{"transformer", manifesttest.YAML(types.Kustomization{Transformers: []string{"../plugin"}}), "../plugin", Configuration},
		{"validator", manifesttest.YAML(types.Kustomization{Validators: []string{"../plugin"}}), "../plugin", Configuration},
		{"case precedence", shadow.MustString() + body, "../base", Resource},
		{"sequence alias", alias(false), "../base", Resource},
		{"scalar alias", alias(true), "../base", Resource},
		{"merged mapping", manifesttest.MergeDefaults(nil, selected), "../base", Resource},
		{"merge precedence", manifesttest.MergeDefaults(nil, selected, ignored), "../base", Resource},
		{"explicit merge override", manifesttest.MergeDefaults(yaml.MustParse(body), ignored), "../base", Resource},
		{"inline patch", manifesttest.YAML(types.Kustomization{Patches: []types.Patch{{Patch: "some content"}}}), "", File},
		{"invalid file source", manifesttest.YAML(types.Kustomization{ConfigMapGenerator: []types.ConfigMapArgs{{Name: "data", FileSources: []string{"a=b=c", "=path", "key="}}}}), "", File},
		{"non-file generator", manifesttest.YAML(types.Kustomization{ConfigMapGenerator: []types.ConfigMapArgs{{Name: "data", LiteralSources: []string{"key=value"}}}}), "", File},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var doc types.Kustomization
			assert.NoError(t, syaml.Unmarshal([]byte(tc.body), &doc))
			refs := slices.Collect(Kustomization(&doc))
			if tc.want == "" {
				assert.FatalIf(t, len(refs) != 0, "unexpected input: %+v", refs)
				return
			}
			assert.FatalIf(
				t,
				len(refs) != 1 || refs[0].Path != tc.want || refs[0].Role != tc.role,
				"inputs = %+v; want %s in role %v",
				refs,
				tc.want,
				tc.role,
			)
			assert.FatalIf(t, refs[0].Node != nil, "%v", "typed inventory retained a YAML node")
			var tree yaml.Node
			assert.NoError(t, yaml.Unmarshal([]byte(tc.body), &tree))
			refs[0].Bind(&tree)
			before := refs[0].Node.Value
			refs[0].Rewrite("rewritten")
			assert.FatalIf(
				t,
				before == refs[0].Node.Value || refs[0].Node.Value == "",
				"%v",
				"reference lost its rewrite location",
			)
			if tc.name == "generator file" && refs[0].Node.Value != "key=rewritten" {
				t.Fatalf("generator key lost: %q", refs[0].Node.Value)
			}
			if tc.name == "secret file" {
				refs[0].Rewrite("again")
				if refs[0].Node.Value != "input=again" {
					t.Fatalf("generator key lost on repeated rewrite: %q", refs[0].Node.Value)
				}
			}
		})
	}
}

func TestPlugin_Inputs(t *testing.T) {
	t.Parallel()
	prefix := manifesttest.Builtin("join", &builtins.PrefixTransformerPlugin{Prefix: "app-"})
	combined := prefix.DeepCopy()
	combined.SetKind("PrefixSuffixTransformer")
	unknown := manifesttest.Builtin("other", &builtins.ConfigMapGeneratorPlugin{FileSources: []string{"hidden"}})
	unknown.SetKind("Unknown")
	for _, tc := range []struct {
		plugin *unstructured.Unstructured
		want   string
		known  bool
	}{
		{manifesttest.Builtin("files", &builtins.ConfigMapGeneratorPlugin{FileSources: []string{"key=../data"}}), "../data", true},
		{manifesttest.Builtin("envs", &builtins.SecretGeneratorPlugin{EnvSources: []string{"../env"}}), "../env", true},
		{manifesttest.Builtin("env", &builtins.SecretGeneratorPlugin{EnvSource: "ignored"}), "", true},
		{manifesttest.Builtin("patch", &builtins.PatchTransformerPlugin{Path: "../patch"}), "../patch", true},
		{manifesttest.Builtin("json", &builtins.PatchJson6902TransformerPlugin{Path: "../patch"}), "../patch", true},
		{manifesttest.Builtin("merge", &builtins.PatchStrategicMergeTransformerPlugin{Paths: []types.PatchStrategicMerge{"../patch"}}), "../patch", true},
		{manifesttest.Builtin("rules", &builtins.ReplacementTransformerPlugin{ReplacementList: []types.ReplacementField{{Path: "../rules"}}}), "../rules", true},
		{manifesttest.Builtin("value", &builtins.ValueAddTransformerPlugin{TargetFilePath: "../target"}), "../target", true},
		{manifesttest.Builtin("namespace", &builtins.NamespaceTransformerPlugin{Namespace: "apps"}), "", true},
		{manifesttest.Builtin("policy", &builtins.IAMPolicyGeneratorPlugin{}), "", true},
		{manifesttest.Builtin("annotations", &builtins.AnnotationsTransformerPlugin{Annotations: map[string]string{"owner": "apps"}}), "", true},
		{manifesttest.Builtin("hash", &builtins.HashTransformerPlugin{}), "", true},
		{manifesttest.Builtin("image", &builtins.ImageTagTransformerPlugin{ImageTag: types.Image{Name: "app", NewTag: "test"}}), "", true},
		{manifesttest.Builtin("labels", &builtins.LabelTransformerPlugin{Labels: map[string]string{"owner": "apps"}}), "", true},
		{combined, "", true},
		{prefix, "", true},
		{manifesttest.Builtin("suffix", &builtins.SuffixTransformerPlugin{Suffix: "-app"}), "", true},
		{manifesttest.Builtin("replica", &builtins.ReplicaCountTransformerPlugin{Replica: types.Replica{Name: "app", Count: 2}}), "", true},
		{unknown, "", false},
	} {
		t.Run(tc.plugin.GetKind()+"/"+tc.plugin.GetName(), func(t *testing.T) {
			t.Parallel()
			var doc yaml.Node
			assert.NoError(t, yaml.Unmarshal([]byte(manifesttest.YAML(tc.plugin)), &doc))
			refs, known := Plugin(&doc)
			assert.FatalIf(t, known != tc.known || tc.want == "" && len(refs) != 0 ||
				tc.want != "" &&
					(len(refs) != 1 || refs[0].Path != tc.want), "Plugin = %+v, %v; want %q, %v", refs, known, tc.want, tc.known)
		})
	}
}

func TestKustomization_InlineConfiguration(t *testing.T) {
	t.Parallel()
	generator := manifesttest.Builtin("data", &builtins.ConfigMapGeneratorPlugin{FileSources: []string{"input"}})
	doc := types.Kustomization{
		Generators: []string{manifesttest.YAML(generator)},
		PatchesStrategicMerge: []types.PatchStrategicMerge{ //nolint:staticcheck // Kustomize still accepts inline strategic merge patches.
			types.PatchStrategicMerge(manifesttest.YAML(manifesttest.ConfigMap("", "data", nil))),
		},
	}
	refs := slices.Collect(Kustomization(&doc))
	assert.FatalIf(
		t,
		len(refs) != 1 || refs[0].Role != Configuration || !refs[0].Inline,
		"inline discrimination = %+v",
		refs,
	)
}

func TestKustomization_InputFields(t *testing.T) {
	t.Parallel()
	doc := types.Kustomization{
		Resources: []string{"a", "b"},
		Patches:   []types.Patch{{Patch: "inline"}, {Path: "c"}},
		OpenAPI:   map[string]string{"path": "schema"},
		ConfigMapGenerator: []types.ConfigMapArgs{
			{FileSources: []string{"d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n"}},
			{EnvSources: []string{"o"}},
		},
	}
	body := manifesttest.YAML(doc)
	refs := slices.Collect(Kustomization(&doc))
	want := []string{
		".resources[0]", ".resources[1]", ".patches[1].path", ".openapi.path",
		".configMapGenerator[0].files[0]", ".configMapGenerator[0].files[1]", ".configMapGenerator[0].files[2]",
		".configMapGenerator[0].files[3]", ".configMapGenerator[0].files[4]", ".configMapGenerator[0].files[5]",
		".configMapGenerator[0].files[6]", ".configMapGenerator[0].files[7]", ".configMapGenerator[0].files[8]",
		".configMapGenerator[0].files[9]", ".configMapGenerator[0].files[10]", ".configMapGenerator[1].envs[0]",
	}
	assert.FatalIf(t, len(refs) != len(want), "inputs = %+v; want %d", refs, len(want))
	var prefix []string
	for ref := range Kustomization(&doc) {
		prefix = append(prefix, ref.Path)
		if len(prefix) == 2 {
			break
		}
	}
	assert.FatalIf(t, !slices.Equal(prefix, []string{"a", "b"}), "stopped inputs = %v", prefix)
	var tree yaml.Node
	assert.NoError(t, yaml.Unmarshal([]byte(body), &tree))
	for i, ref := range refs {
		ref.Bind(&tree)
		assert.FatalIf(
			t,
			ref.Node == nil || ref.Node.Value != ref.Path,
			"input %d rewrite location does not match %q",
			i,
			ref.Path,
		)
		if ref.FieldPath() != want[i] {
			t.Errorf("input %d field = %q; want %q", i, ref.FieldPath(), want[i])
		}
	}
}

func TestConfigurationPreservesOrdering_FieldScope(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, path string
		preserves  bool
	}{
		{name: "values", path: "spec/valuesFrom/name", preserves: true},
		{name: "ordering", path: "spec/dependsOn[]/name"},
		{name: "suspension", path: "spec/suspend"},
		{name: "identity", path: "metadata/namespace"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			config := []byte(testutil.NameReferences("", &types.FieldSpec{Path: tc.path}, manifest.KindConfigMap))
			assert.Equal(t, ConfigurationPreservesOrdering(config), tc.preserves)
		})
	}
}
