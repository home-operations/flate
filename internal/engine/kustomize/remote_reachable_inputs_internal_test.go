package kustomize

import (
	"context"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	kyaml "sigs.k8s.io/kustomize/kyaml/yaml"

	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type remoteInputCase struct {
	name, control, subpath, want, wantErr string
	files, replies, gitFiles              map[string]string
}

func TestPreflightRemoteResources_ReachableInputs(t *testing.T) {
	t.Parallel()
	targets := &builtins.ValueAddTransformerPlugin{}
	targets.Targets = slices.Grow(targets.Targets, 1)[:1]
	targets.Targets[0].FieldPath = "metadata/namespace"
	base := manifesttest.Resources("cm.yaml")
	patch := manifesttest.YAML(manifesttest.ConfigMap("", "demo", map[string]string{"marker": "patched"}))
	control := func(recipe *types.Kustomization) string {
		recipe.Resources = []string{"cm.yaml"}
		return manifesttest.YAML(recipe)
	}
	configMap := func(input types.KvPairSources) string {
		arg := types.ConfigMapArgs{Name: "generated", KvPairSources: input}
		return control(&types.Kustomization{ConfigMapGenerator: []types.ConfigMapArgs{arg}})
	}
	secret := func(input types.KvPairSources) string {
		arg := types.SecretArgs{Name: "generated", KvPairSources: input}
		return control(&types.Kustomization{SecretGenerator: []types.SecretArgs{arg}})
	}
	generator := func(file string) string { return control(&types.Kustomization{Generators: []string{file}}) }
	transformer := control(&types.Kustomization{Transformers: []string{"p.yaml"}})
	target := &types.Selector{Kind: manifest.KindConfigMap, Name: "demo"}
	replacement := types.Replacement{
		Source:  &types.SourceSelector{Kind: manifest.KindConfigMap, Name: "demo", FieldPath: "metadata.name"},
		Targets: []*types.TargetSelector{{Select: target, FieldPaths: []string{"data.marker"}}},
	}
	pluginInput := manifesttest.Builtin(
		"generated",
		&builtins.ConfigMapGeneratorPlugin{FileSources: []string{"local.txt", "$URL/file.txt"}},
	)
	plugin := manifesttest.YAML(pluginInput)
	mixed := manifesttest.Manifests(
		pluginInput,
		manifesttest.Builtin("other", &builtins.SecretGeneratorPlugin{EnvSources: []string{"$URL/env"}}),
	)
	aliased := kyaml.MustParse(control(&types.Kustomization{ConfigMapGenerator: []types.ConfigMapArgs{
		{Name: "first", FileSources: []string{"$URL/file.txt"}},
		{Name: "second", FileSources: []string{"$URL/file.txt"}},
	}}))
	items, _ := aliased.Field("configMapGenerator").Value.Elements()
	files := items[0].Field("files").Value.YNode()
	files.Anchor = "files"
	items[1].Field("files").Value.SetYNode(&kyaml.Node{Kind: kyaml.AliasNode, Alias: files, Value: files.Anchor})
	externalPlugin := manifesttest.Builtin(
		"external",
		&builtins.ConfigMapGeneratorPlugin{FileSources: []string{"$URL/data"}},
	)
	externalPlugin.SetAPIVersion("example.org/v1")
	upper := func(resource string) string {
		return strings.Replace(manifesttest.Resources(resource), "resources", "Resources", 1)
	}
	cases := []remoteInputCase{
		{
			name:    "resource",
			control: manifesttest.Resources("$URL/resource.yaml"),
			replies: map[string]string{"/resource.yaml": cmYAML("remote")},
			want:    "name: remote",
		},
		{
			name: "base",
			//nolint:staticcheck // Kustomize still accepts this input in existing repositories.
			control: manifesttest.YAML(types.Kustomization{Bases: []string{"$URL/resource.yaml"}}),
			replies: map[string]string{"/resource.yaml": cmYAML("remote")},
			want:    "name: remote",
		},
		{
			name:    "patch",
			control: control(&types.Kustomization{Patches: []types.Patch{{Path: "$URL/patch.yaml"}}}),
			replies: map[string]string{"/patch.yaml": patch},
			want:    "marker: patched",
		},
		{
			name: "json-patch",
			control: control(
				//nolint:staticcheck // Deprecated JSON patch input.
				&types.Kustomization{PatchesJson6902: []types.Patch{{Target: target, Path: "$URL/patch.json"}}},
			),
			replies: map[string]string{"/patch.json": manifesttest.JSONPatch("replace", "/data/marker", "patched")},
			want:    "marker: patched",
		},
		{
			name: "strategic-patch",
			control: control(
				//nolint:staticcheck // This test exercises Kustomize support for a deprecated field.
				&types.Kustomization{PatchesStrategicMerge: []types.PatchStrategicMerge{"$URL/patch.yaml"}},
			),
			replies: map[string]string{"/patch.yaml": patch},
			want:    "marker: patched",
		},
		{
			name: "replacement",
			control: control(
				&types.Kustomization{Replacements: []types.ReplacementField{{Path: "$URL/replacement.yaml"}}},
			),
			replies: map[string]string{"/replacement.yaml": manifesttest.YAML(replacement)},
			want:    "marker: demo",
		},
		{
			name: "configuration",
			control: manifesttest.YAML(
				types.Kustomization{Resources: []string{"cm.yaml"}, Configurations: []string{"$URL/config.yaml"}},
			),
			replies: map[string]string{
				"/config.yaml": manifesttest.YAML(map[string][]types.FieldSpec{"nameReference": {}}),
			},
			want: "name: demo",
		},
		{
			name: "crd",
			control: manifesttest.YAML(
				types.Kustomization{Resources: []string{"cm.yaml"}, Crds: []string{"$URL/crd.json"}},
			),
			replies: map[string]string{"/crd.json": "{}"},
			want:    "name: demo",
		},
		{
			name:    "openapi",
			control: control(&types.Kustomization{OpenAPI: map[string]string{"path": "$URL/schema.json"}}),
			replies: map[string]string{"/schema.json": `{"swagger":"2.0","definitions":{}}`},
			want:    "name: demo",
		},
		{
			name:    "inferred-key",
			control: configMap(types.KvPairSources{FileSources: []string{"$URL/file.txt"}}),
			replies: map[string]string{"/file.txt": "contents"},
			want:    "file.txt: contents",
		},
		{
			name:    "explicit-key",
			control: configMap(types.KvPairSources{FileSources: []string{"chosen=$URL/file.txt"}}),
			replies: map[string]string{"/file.txt": "contents"},
			want:    "chosen: contents",
		},
		{
			name:    "invalid-key-grammar",
			control: configMap(types.KvPairSources{FileSources: []string{"key=$URL/file.txt=extra"}}),
			wantErr: "key name or file path contains '='",
		},
		{
			name:    "invalid-empty-key",
			control: configMap(types.KvPairSources{FileSources: []string{"=$URL/file.txt"}}),
			wantErr: "missing key name",
		},
		{
			name:    "configmap-envs",
			control: configMap(types.KvPairSources{EnvSources: []string{"$URL/env"}}),
			replies: map[string]string{"/env": "marker=env-value\n"},
			want:    "marker: env-value",
		},
		{
			name:    "configmap-env",
			control: configMap(types.KvPairSources{EnvSource: "$URL/env"}),
			replies: map[string]string{"/env": "marker=env-value\n"},
			want:    "marker: env-value",
		},
		{
			name:    "secret-files",
			control: secret(types.KvPairSources{FileSources: []string{"$URL/file.txt"}}),
			replies: map[string]string{"/file.txt": "contents"},
			want:    "file.txt: Y29udGVudHM=",
		},
		{
			name:    "secret-envs",
			control: secret(types.KvPairSources{EnvSources: []string{"$URL/env"}}),
			replies: map[string]string{"/env": "marker=secret\n"},
			want:    "marker: c2VjcmV0",
		},
		{
			name:    "secret-env",
			control: secret(types.KvPairSources{EnvSource: "$URL/env"}),
			replies: map[string]string{"/env": "marker=secret\n"},
			want:    "marker: c2VjcmV0",
		},
		{
			name:    "case-shadowed-resource",
			control: manifesttest.Resources("child"),
			files: map[string]string{
				"child/kustomization.yaml": upper("../cm.yaml") + manifesttest.Resources("$URL/resource.yaml"),
			},
			replies: map[string]string{"/resource.yaml": cmYAML("remote")},
			want:    "name: remote",
		},
		{
			name:    "case-shadowed-data",
			control: manifesttest.Resources("child"),
			files: map[string]string{
				"child/kustomization.yaml": manifesttest.Resources("../cm.yaml") + upper("$URL/data"),
			},
			want: "name: demo",
		},
		{
			name:    "case-insensitive-control",
			control: manifesttest.Resources("child"),
			files:   map[string]string{"child/kustomization.yaml": upper("$URL/resource.yaml")},
			replies: map[string]string{"/resource.yaml": cmYAML("remote")},
			want:    "name: remote",
		},
		{
			name:    "local-parent-alternate-control",
			control: manifesttest.Resources("child"),
			files:   map[string]string{"child/Kustomization": manifesttest.Resources("$URL/resource.yaml")},
			replies: map[string]string{"/resource.yaml": cmYAML("remote")},
			want:    "name: remote",
		},
		{
			name:    "outside-component",
			subpath: "selected",
			control: manifesttest.YAML(
				types.Kustomization{Resources: []string{"cm.yaml"}, Components: []string{"../component"}},
			),
			files: map[string]string{
				"component/kustomization.yml": manifesttest.YAML(
					types.Kustomization{
						APIVersion: types.ComponentVersion,
						Kind:       types.ComponentKind,
						Patches:    []types.Patch{{Path: "$URL/patch.yaml"}},
					},
				),
			},
			replies: map[string]string{"/patch.yaml": patch},
			want:    "marker: patched",
		},
		{
			name:    "generated-component",
			subpath: "selected",
			control: base,
			files: map[string]string{
				"component/kustomization.yaml": manifesttest.YAML(
					types.Kustomization{
						APIVersion: types.ComponentVersion,
						Kind:       types.ComponentKind,
						Patches:    []types.Patch{{Path: "$URL/patch.yaml"}},
					},
				),
			},
			replies: map[string]string{"/patch.yaml": patch},
			want:    "marker: patched",
		},
		{
			name: "coalesced-resource-patch",
			control: manifesttest.YAML(
				types.Kustomization{
					Resources: []string{"$URL/shared.yaml"},
					Patches:   []types.Patch{{Path: "$URL/shared.yaml"}},
				},
			),
			replies: map[string]string{"/shared.yaml": cmYAML("remote")},
			want:    "name: remote",
		},
		{
			name:    "fetched-git-input",
			control: manifesttest.Resources("file:///example.invalid/o/r.git//selected?ref=main"),
			gitFiles: map[string]string{
				"selected/kustomization.yaml": manifesttest.YAML(
					types.Kustomization{Resources: []string{"cm.yaml"}, Components: []string{"../component"}},
				),
				"selected/cm.yaml": cmYAML("demo"),
				"component/kustomization.yaml": manifesttest.YAML(
					types.Kustomization{
						APIVersion: types.ComponentVersion,
						Kind:       types.ComponentKind,
						ConfigMapGenerator: []types.ConfigMapArgs{
							{Name: "generated", FileSources: []string{"$URL/file.txt"}},
						},
					},
				),
			},
			replies: map[string]string{"/file.txt": "contents"},
			want:    "file.txt: contents",
		},
		{
			name: "plugin-git-directory",
			control: manifesttest.YAML(
				types.Kustomization{
					Resources:  []string{"cm.yaml"},
					Generators: []string{"file:///example.invalid/o/r.git//plugins?ref=main"},
				},
			),
			gitFiles: map[string]string{
				"plugins/kustomization.yaml": manifesttest.Resources("g.yaml"),
				"plugins/g.yaml":             plugin,
			},
			replies: map[string]string{"/file.txt": "contents"},
			want:    "local.txt: owner",
		},
		{
			name:    "plugin-file",
			control: generator("conf/g.yaml"),
			files:   map[string]string{"conf/g.yaml": plugin},
			replies: map[string]string{"/file.txt": "contents"},
			want:    "file.txt: contents",
		},
		{
			name:    "plugin-inline-multidoc",
			control: generator(mixed),
			replies: map[string]string{"/file.txt": "contents", "/env": "marker=secret\n"},
			want:    "marker: c2VjcmV0",
		},
		{
			name:    "git-looking-file",
			control: control(&types.Kustomization{Patches: []types.Patch{{Path: "$URL/repo.git//patch.yaml"}}}),
			replies: map[string]string{"/repo.git//patch.yaml": patch},
			want:    "marker: patched",
		},
		{
			name:    "plugin-inline",
			control: generator(plugin),
			replies: map[string]string{"/file.txt": "contents"},
			want:    "file.txt: contents",
		},
		{
			name:    "plugin-directory-owner",
			control: generator("plugins"),
			files: map[string]string{
				"plugins/kustomization.yaml": manifesttest.Resources("conf/g.yaml"),
				"plugins/conf/g.yaml":        plugin,
			},
			replies: map[string]string{"/file.txt": "contents"},
			want:    "local.txt: owner",
		},
		{
			name:    "plugin-multidoc",
			control: generator("$URL/g.yaml"),
			replies: map[string]string{
				"/g.yaml": manifesttest.Manifests(
					manifesttest.Builtin(
						"generated",
						&builtins.ConfigMapGeneratorPlugin{FileSources: []string{"local.txt", "$URL/file.txt"}},
					),
					manifesttest.Builtin("other", &builtins.SecretGeneratorPlugin{EnvSources: []string{"$URL/env"}}),
				),
				"/file.txt": "contents",
				"/env":      "marker=secret\n",
			},
			want: "marker: c2VjcmV0",
		},
		{
			name:    "plugin-secret-files",
			control: generator("g.yaml"),
			files: map[string]string{
				"g.yaml": manifesttest.YAML(
					manifesttest.Builtin(
						"generated",
						&builtins.SecretGeneratorPlugin{FileSources: []string{"$URL/file.txt"}},
					),
				),
			},
			replies: map[string]string{"/file.txt": "contents"},
			want:    "file.txt: Y29udGVudHM=",
		},
		{
			name:    "plugin-case-insensitive-files",
			control: generator("g.yaml"),
			files:   map[string]string{"g.yaml": strings.ReplaceAll(plugin, "files:", "Files:")},
			replies: map[string]string{"/file.txt": "contents"},
			want:    "file.txt: contents",
		},
		{
			name:    "plugin-local-directory",
			control: generator("plugins"),
			files: map[string]string{
				"plugins/kustomization.yaml": manifesttest.Resources("g.yaml"),
				"plugins/g.yaml": manifesttest.YAML(
					manifesttest.Builtin(
						"generated",
						&builtins.ConfigMapGeneratorPlugin{FileSources: []string{"local.txt"}},
					),
				),
			},
			want: "local.txt: owner",
		},
		{
			name:    "plugin-directory-two-owners",
			control: manifesttest.Resources("a", "b"),
			files: map[string]string{
				"a/kustomization.yaml": manifesttest.YAML(
					types.Kustomization{NamePrefix: "a-", Generators: []string{"../plugins"}},
				),
				"b/kustomization.yaml": manifesttest.YAML(
					types.Kustomization{NamePrefix: "b-", Generators: []string{"../plugins"}},
				),
				"plugins/kustomization.yaml":        manifesttest.Resources("nested"),
				"plugins/nested/kustomization.yaml": manifesttest.Resources("../g.yaml"),
				"plugins/g.yaml":                    plugin,
				"a/local.txt":                       "owner-a",
				"b/local.txt":                       "owner-b",
			},
			replies: map[string]string{"/file.txt": "contents"},
			want:    "local.txt: owner-b",
		},
		{
			name:    "plugin-patch",
			control: transformer,
			files: map[string]string{
				"p.yaml": manifesttest.YAML(
					manifesttest.Builtin("patch", &builtins.PatchTransformerPlugin{Path: "$URL/patch.yaml"}),
				),
			},
			replies: map[string]string{"/patch.yaml": patch},
			want:    "marker: patched",
		},
		{
			name:    "plugin-json",
			control: transformer,
			files: map[string]string{
				"p.yaml": manifesttest.YAML(
					manifesttest.Builtin(
						"patch",
						&builtins.PatchJson6902TransformerPlugin{
							Target: &types.Selector{Kind: "ConfigMap", Name: "demo"},
							Path:   "$URL/patch.json",
						},
					),
				),
			},
			replies: map[string]string{"/patch.json": manifesttest.JSONPatch("replace", "/data/marker", "patched")},
			want:    "marker: patched",
		},
		{
			name:    "plugin-strategic",
			control: transformer,
			files: map[string]string{
				"p.yaml": manifesttest.YAML(
					manifesttest.Builtin(
						"patch",
						&builtins.PatchStrategicMergeTransformerPlugin{
							Paths: []types.PatchStrategicMerge{"$URL/patch.yaml"},
						},
					),
				),
			},
			replies: map[string]string{"/patch.yaml": patch},
			want:    "marker: patched",
		},
		{
			name:    "plugin-replacement-validator",
			control: control(&types.Kustomization{Validators: []string{"p.yaml"}}),
			files: map[string]string{
				"p.yaml": manifesttest.YAML(
					manifesttest.Builtin(
						"replace",
						&builtins.ReplacementTransformerPlugin{
							ReplacementList: []types.ReplacementField{{Path: "$URL/replacement.yaml"}},
						},
					),
				),
			},
			replies: map[string]string{
				"/replacement.yaml": strings.ReplaceAll(manifesttest.YAML(replacement), "metadata.name", "data.marker"),
			},
			want: "marker: initial",
		},
		{
			name:    "plugin-valueadd",
			control: transformer,
			files: map[string]string{
				"p.yaml": manifesttest.YAML(
					manifesttest.Builtin(
						"add",
						&builtins.ValueAddTransformerPlugin{Value: "injected", TargetFilePath: "$URL/targets.yaml"},
					),
				),
			},
			replies: map[string]string{"/targets.yaml": manifesttest.YAML(targets)},
			want:    "namespace: injected",
		},
		{
			name: "directory-resource-and-plugin-role",
			control: manifesttest.YAML(
				types.Kustomization{Resources: []string{"plugins"}, Generators: []string{"plugins"}},
			),
			files: map[string]string{
				"plugins/kustomization.yaml": manifesttest.Resources("g.yaml"),
				"plugins/g.yaml":             plugin,
			},
			replies: map[string]string{"/file.txt": "contents"},
			want:    "files: $URL/file.txt",
		},
		{
			name: "resource-and-plugin-role",
			control: manifesttest.YAML(
				types.Kustomization{Resources: []string{"conf/g.yaml"}, Generators: []string{"conf/g.yaml"}},
			),
			files:   map[string]string{"conf/g.yaml": plugin},
			replies: map[string]string{"/file.txt": "contents"},
			want:    "files: $URL/file.txt",
		},
		{
			name:    "two-plugin-owners",
			control: manifesttest.Resources("a", "b"),
			files: map[string]string{
				"a/kustomization.yaml": manifesttest.YAML(
					types.Kustomization{NamePrefix: "a-", Generators: []string{"../g.yaml"}},
				),
				"b/kustomization.yaml": manifesttest.YAML(
					types.Kustomization{NamePrefix: "b-", Generators: []string{"../g.yaml"}},
				),
				"g.yaml":      plugin,
				"a/local.txt": "owner-a",
				"b/local.txt": "owner-b",
			},
			replies: map[string]string{"/file.txt": "contents"},
			want:    "local.txt: owner-b",
		},
		{
			name:    "inline-plugin-strategic-data",
			control: transformer,
			files: map[string]string{
				"p.yaml": manifesttest.YAML(
					manifesttest.Builtin(
						"patch",
						&builtins.PatchStrategicMergeTransformerPlugin{
							Paths: []types.PatchStrategicMerge{
								types.PatchStrategicMerge(strings.ReplaceAll(patch, "patched", "$URL/data")),
							},
						},
					),
				),
			},
			want: "marker: $URL/data",
		},
		{
			name: "replacement-field-data",
			control: control(
				&types.Kustomization{
					Replacements: []types.ReplacementField{
						{
							Source: replacement.Source,
							Targets: []*types.TargetSelector{
								{
									Select:     &types.Selector{Kind: manifest.KindConfigMap},
									FieldPaths: []string{"data.[$URL/data]"},
									Options:    &types.FieldOptions{Create: true},
								},
							},
						},
					},
				},
			),
			want: "$URL/data: demo",
		},
		{
			name:    "unreachable-sibling",
			control: base,
			files:   map[string]string{"unused/kustomization.yaml": manifesttest.Resources("$URL/unreachable")},
			want:    "name: demo",
		},
		{
			name: "literal-and-inline-data",
			control: control(
				&types.Kustomization{
					ConfigMapGenerator: []types.ConfigMapArgs{
						{Name: "literal", LiteralSources: []string{"website=$URL/data"}},
					},
					//nolint:staticcheck // This test exercises Kustomize support for a deprecated field.
					PatchesStrategicMerge: []types.PatchStrategicMerge{
						types.PatchStrategicMerge(
							manifesttest.YAML(
								manifesttest.ConfigMap("", "demo", map[string]string{"marker": "$URL/data"}),
							),
						),
					},
				},
			),
			want: "website: $URL/data",
		},
		{
			name:    "unknown-plugin-data",
			control: generator("g.yaml"),
			files: map[string]string{
				"g.yaml": manifesttest.YAML(externalPlugin),
			},
			wantErr: "external plugins disabled",
		},
		{
			name:    "malformed-plugin",
			control: generator("g.yaml"),
			files: map[string]string{
				"g.yaml": manifesttest.Truncated(manifesttest.Builtin("broken", &builtins.ConfigMapGeneratorPlugin{})),
			},
			wantErr: "kustomize build ",
		},
		{
			name:    "malformed-remote-plugin",
			control: generator("$URL/g.yaml"),
			replies: map[string]string{
				"/g.yaml": manifesttest.Truncated(manifesttest.Builtin("broken", &builtins.ConfigMapGeneratorPlugin{})),
			},
			wantErr: "preflight:",
		},
		{
			name:    "plugin-directory-cycle",
			control: generator("plugins"),
			files:   map[string]string{"plugins/kustomization.yaml": manifesttest.Resources("..")},
			wantErr: "cycle",
		},
		{
			name:    "malformed-root-control",
			subpath: "broken",
			control: "resources: [\n",
			wantErr: "flux kustomize generator: error converting YAML to JSON:",
		},
		{
			name:    "malformed-reachable-control",
			control: manifesttest.Resources("child"),
			files:   map[string]string{"child/kustomization.yaml": "resources: [\n"},
			wantErr: "kustomize build ",
		},
		{
			name:    "cycle",
			control: manifesttest.Resources("child"),
			files:   map[string]string{"child/kustomization.yaml": manifesttest.Resources("..")},
			wantErr: "cycle",
		},
		{
			name:    "fetch-failure",
			control: control(&types.Kustomization{Patches: []types.Patch{{Path: "$URL/missing"}}}),
			replies: map[string]string{"/missing": "404"},
			wantErr: ".patches[0].path",
		},
		{
			name:    "aliased-operand",
			control: aliased.MustString(),
			replies: map[string]string{"/file.txt": "contents"},
			want:    "file.txt: contents",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testPreflightRemoteResourcesReachableInputsCase(
				t,
				&tc,
			)
		},
		)
	}
}

func testPreflightRemoteResourcesReachableInputsCase(
	t *testing.T,
	testCaseInput *remoteInputCase,
) {
	t.Helper()
	var marked atomic.Int32
	var url string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		marked.Add(1)
		body, ok := testCaseInput.replies[r.URL.Path]
		if !ok || body == "404" {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, strings.ReplaceAll(body, "$URL", url))
	}))
	t.Cleanup(srv.Close)
	url = srv.URL
	files := map[string]string{
		filepath.Join(testCaseInput.subpath, "kustomization.yaml"): testCaseInput.control,
		filepath.Join(testCaseInput.subpath, "cm.yaml"): manifesttest.YAML(
			manifesttest.ConfigMap("", "demo", map[string]string{"marker": "initial"}),
		),
		filepath.Join(testCaseInput.subpath, "local.txt"): "owner",
	}
	maps.Copy(files, testCaseInput.files)
	for name, body := range files {
		files[name] = strings.ReplaceAll(body, "$URL", url)
	}
	root := testutil.WriteTree(t, files)
	cache := newTestTreeCache(t, "")
	if testCaseInput.gitFiles != nil {
		gitFiles := make(map[string]string, len(testCaseInput.gitFiles))
		for name, body := range testCaseInput.gitFiles {
			gitFiles[name] = strings.ReplaceAll(body, "$URL", url)
		}
		withFakeGitBase(t, cache, fakeWorktree(t, gitFiles), nil)
	}
	spec := &manifest.Kustomization{Name: "demo", Namespace: "flux-system", Path: "./"}
	if testCaseInput.name == "generated-component" {
		spec.Components = []string{"../component"}
	}
	before := manifest.Fingerprint(spec)
	out, _, err := testutil.RenderMaps(
		Render(
			t.Context(),
			cache,
			RenderRequest{Source: localSource(t, root), Label: root, SubPath: testCaseInput.subpath, Spec: spec},
			sourcecache.RetryConfig{},
		),
	)
	if testCaseInput.wantErr != "" {
		assert.FatalIf(
			t,
			err == nil || !strings.Contains(err.Error(), testCaseInput.wantErr),
			"error=%v, want %q",
			err,
			testCaseInput.wantErr,
		)
		assert.FatalIf(
			t,
			testCaseInput.name == "plugin-directory-cycle" && !strings.Contains(err.Error(), remoteResourcePrefix),
			"cycle diagnostic lost private view: %v",
			err,
		)
	} else if err != nil || !hasRenderField(out, strings.SplitN(strings.ReplaceAll(testCaseInput.want, "$URL", url), ": ", 2)[0], strings.SplitN(strings.ReplaceAll(testCaseInput.want, "$URL", url), ": ", 2)[1]) {
		t.Fatalf("render: %s, %v; want %q", out, err, testCaseInput.want)
	}
	assert.FatalIf(
		t,
		strings.Contains(testCaseInput.name, "two-owners") && !hasRenderField(out, "local.txt", "owner-a"),
		"first owner's relative operand was lost: %s",
		out,
	)
	assert.FatalIf(
		t,
		marked.Load() != int32(len(testCaseInput.replies)),
		"requests=%d want=%d",
		marked.Load(),
		len(testCaseInput.replies),
	)
	for path := range testCaseInput.replies {
		_, _ = cache.remoteInputs.Acquire(t.Context(), &source.HTTPRequest{URL: url + path})
	}
	assert.FatalIf(
		t,
		marked.Load() != int32(len(testCaseInput.replies)),
		"preflight bypassed shared acquisition: requests=%d want=%d",
		marked.Load(),
		len(testCaseInput.replies),
	)
	if testCaseInput.name == "git-looking-file" {
		rec := newReadSet(root)
		view := newTreeFS(localSource(t, root).FS, root, rec)
		{
			err := preflightRemoteResources(t.Context(), cache, view, root)
			assert.NoError(t, err)
		}
		snapFrame, err := testDecodeFrame(t, testRenderFrame(t, new(rec.snapshot()), testRenderEncoding(t, out)))
		snap := snapFrame.Header.Reads
		assert.FatalIf(
			t,
			err != nil || len(snap.Remotes) != 1 || snap.Remotes[0].Input.Operation != remoteHTTP,
			"admitted file operation: %+v, %v",
			snap,
			err,
		)
		replay := newTestTreeCache(t, "")
		replay.SetGitBaseFetcher(
			func(context.Context, GitBaseRequest, sourcecache.RetryConfig) (*store.SourceArtifact, error) {
				t.Error("file replay reclassified the admitted HTTP operation")
				return nil, manifest.ErrInput
			},
		)
		{
			valid, err := snap.stillValid(t.Context(), replay, view, false)
			assert.FatalIf(t, err != nil || !valid, "file frame replay: %t, %v", valid, err)
		}
		assert.FatalIf(t, marked.Load() != 2, "HTTP initial/replay: requests=%d", marked.Load())
	}
	assert.FatalIf(t, manifest.Fingerprint(spec) != before, "%s", "stored Flux specification mutated")
	for name, body := range files {
		got, err := os.ReadFile(filepath.Join(root, name))
		assert.FatalIf(t, err != nil || string(got) != body, "source mutation %s: %q, %v", name, got, err)
	}
	{
		matches, _ := filepath.Glob(filepath.Join(root, remoteResourcePrefix+"*"))
		assert.FatalIf(t, len(matches) != 0, "overlay escaped to disk: %v", matches)
	}
}
