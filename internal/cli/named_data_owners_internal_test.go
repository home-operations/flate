package cli

import (
	"cmp"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/engine/orchestrator"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func runNamedScopeFailedDataOwnerName(t *testing.T, tc *struct {
	name     string
	kind     string
	extra    string
	optional bool
	broken   bool
	absent   bool
	chain    bool
}, selectedYAML *string,
) {
	t.Helper()

	root := writeNamedScopeFixture(t)
	appendScopeSpec(
		t,
		root,
		"cluster/hr.yaml",
		fmt.Sprintf("  valuesFrom: [{kind: %s, name: values, optional: %t}]\n", tc.kind, tc.optional),
	)
	testutil.WriteFile(
		t,
		root,
		"cluster/producer.yaml",
		testutil.KustomizationYAML(
			"producer",
			"flux-system",
			"  interval: 10m\n  path: ./values\n  sourceRef: {kind: GitRepository, name: flux-system, namespace: flux-system}\n",
		),
	)
	if tc.chain {
		appendScopeSpec(t, root, "cluster/producer.yaml", "  dependsOn: [{name: producer-chain}]\n")
		testutil.WriteFile(
			t,
			root,
			"cluster/producer-chain.yaml",
			testutil.KustomizationYAML(
				"producer-chain",
				"flux-system",
				"  path: ./values\n  dependsOn: [{name: missing-producer-root, namespace: other}]\n  sourceRef: {kind: GitRepository, name: flux-system, namespace: flux-system}\n",
			),
		)
	}
	inputFile := "values/input.yaml"
	resources := "resources: [input.yaml"
	if tc.broken {
		resources += ", missing.yaml"
	}
	testutil.WriteFile(t, root, "values/kustomization.yaml", resources+"]\n")
	input := "apiVersion: v1\nkind: " + tc.kind + "\nmetadata: {name: values, namespace: apps}\ndata:\n  values.yaml: 'greeting: hello'\n"
	if tc.absent {
		input = "apiVersion: external-secrets.io/v1\nkind: ExternalSecret\nmetadata: {name: values-producer, namespace: apps}\nspec:\n  target: {name: values}\n  dataFrom: [{extract: {key: values}}]\n"
	}
	testutil.WriteFile(t, root, inputFile, input)
	var allowed []string
	if tc.extra != "" {
		allowed = []string{manifest.KindSecret, manifest.KindConfigMap}
	}
	cfg := orchestrator.Config{CacheDir: t.TempDir(), Concurrency: 2, AllowMissingKinds: allowed}
	runs, err := renderTreesForTest(t.Context(), t,
		[]orchestrator.Tree{
			{
				ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
				Path:     filepath.Join(root, "cluster"),
				RepoRoot: root,
			},
		},
		cfg,
	)
	assert.FatalIf(t, len(runs) != 1, "missing run: %v", err)
	run := runs[0]
	res, runErr := run.Result, run.Err
	assert.FatalIf(t, run.Orchestrator == nil || res == nil, "%v", "full-mode fixture did not complete")
	hr := testutil.HelmReleaseID("apps", "selected")
	producer := testutil.KustomizationID("flux-system", "producer")
	requiredFailure := tc.broken && !tc.optional && !tc.absent
	_, readerFailed := res.Failed[hr]
	assert.FatalIf(
		t,
		(len(outputByParent(res.Manifests)[hr]) == 0) != requiredFailure || readerFailed != requiredFailure ||
			len(res.Blocked[hr]) != 0,
		"consumer did not render independently: failed=%v blocked=%v",
		res.Failed,
		res.Blocked,
	)
	{
		_, failed := res.Failed[producer]
		assert.FatalIf(
			t,
			failed != tc.broken,
			"producer failure=%t, want %t: %v",
			failed,
			tc.broken,
			res.Failed,
		)
	}
	args := []string{
		"build",
		"hr",
		"selected",
		"--path",
		filepath.Join(root, "cluster"),
		"--cache-dir",
		t.TempDir(),
		"--concurrency",
		"2",
	}
	if tc.extra != "" {
		args = append(args, tc.extra)
	}
	cli := runCLI(t, args...)
	stdout, stderr, code := cli.stdout, cli.stderr, cli.code
	projectedResults0, projectionErrors0 := orchestrator.Select([]orchestrator.Rendered{run}, runErr,
		[]manifest.NamedResource{{Group: hr.Group, Kind: hr.Kind, Name: hr.Name}}, nil)
	selection, selectedErr, _ := projectedResults0, projectionErrors0.Selected, projectionErrors0.Remaining
	assert.FatalIf(t, len(selection) != 1, "selection failed: %v", selectedErr)
	if _, failed := selection[0].Failed[producer]; failed != requiredFailure ||
		(selectedErr != nil) != requiredFailure {
		t.Fatalf(
			"required owner failure projection violated: failed=%v unrelated=%v error=%v",
			selection[0].Failed,
			selection[0].Unrelated,
			selectedErr,
		)
	}
	for warningIndex := range selection[0].Unrelated {
		warning := selection[0].Unrelated[warningIndex]
		assert.FatalIf(
			t,
			requiredFailure && warning.Resource == producer,
			"required owner became unrelated: %+v",
			warning,
		)
	}

	assert.FatalIf(
		t,
		(code == 1) != requiredFailure || strings.Contains(stdout, "selected-rendered") == requiredFailure,
		"authored owner policy violated: %d %s\n%s",
		code,
		stdout,
		stderr,
	)
	if !requiredFailure {
		assertOwnerIndependentYAML(t, selectedYAML, stdout)
	}
	assert.FatalIf(
		t,
		requiredFailure && !strings.Contains(stderr, "values"),
		"required input failure missing: %s",
		stderr,
	)
	assertDataOwnerChain(t, tc.chain, stderr)
	assert.FatalIf(
		t,
		tc.broken && strings.Contains(stderr, "producer") == tc.absent,
		"producer diagnostic policy violated: %s",
		stderr,
	)
	if tc.absent && tc.broken {
		const warning = `[OmittedValues] HelmRelease apps/selected: valuesFrom Secret/apps/values omitted from offline render: cannot read key "values.yaml" offline because the input is produced in the cluster with unknown data; supply a readable document`
		assert.Equal(t, strings.Count(stderr, warning), 1)
		assert.Equal(t, strings.Count(stderr, "[OmittedValues]"), 1)
	}
}

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_DataProducerFailure_ConsumerScope(t *testing.T) {
	for _, kind := range []string{manifest.KindSecret, manifest.KindConfigMap} {
		write := func(revision string) string {
			t.Helper()
			root := writeNamedScopeFixture(t)
			appendScopeSpec(t, root, "cluster/ks.yaml",
				"  postBuild: {substituteFrom: [{kind: "+kind+", name: scope-input}]}\n")
			testutil.WriteFile(t, root, "cluster/producer.yaml",
				testutil.KustomizationYAML(
					"producer",
					"flux-system",
					"  path: ./values\n  sourceRef: {kind: GitRepository, name: flux-system, namespace: flux-system}\n",
				))
			testutil.WriteFile(t, root, "values/kustomization.yaml", "resources: [input.yaml, missing.yaml]\n")
			testutil.WriteFile(t, root, "values/input.yaml",
				"apiVersion: objectbucket.io/v1alpha1\nkind: ObjectBucketClaim\n"+
					"metadata: {name: scope-input, namespace: flux-system}\nspec: {generateBucketName: scope}\n")
			testutil.WriteFile(t, root, "selected/cm.yaml",
				"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: selected, namespace: apps}\n"+
					"data: {greeting: '${GREETING:=hello}', revision: "+revision+"}\n")
			return filepath.Join(root, "cluster")
		}
		orig, current := write("before"), write("after")
		for _, tc := range []struct {
			name string
			args []string
			code int
		}{
			{name: "full", args: []string{"build", "all"}, code: 1},
			{name: "narrow", args: []string{"build", "ks", "selected"}},
			{name: "changed", args: []string{"diff", "ks", "--path-orig", orig}},
		} {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				tc.args = append(
					tc.args,
					"--path",
					current,
					"--cache-dir",
					t.TempDir(),
					"--concurrency",
					"2",
					"--output",
					"json",
				)
				got := runCLI(t, tc.args...)
				assert.FatalIf(t, got.code != tc.code, "exit=%d, want %d: %s", got.code, tc.code, got.stderr)
				assert.Equal(t, strings.Contains(got.stderr, "missing.yaml"), tc.name == "full")
				warning := fmt.Sprintf("substituteFrom %s %q could not be read offline", kind, "scope-input")
				want := map[string]any{"greeting": "hello", "revision": "after"}
				if tc.name == "changed" {
					assert.Equal(t, strings.Count(got.stderr, "[UnresolvedSubstitution]"), 2)
					assert.Equal(t, strings.Count(got.stderr, "[UnresolvedSubstitution] orig snapshot: "+warning), 1)
					assert.Equal(t, strings.Count(got.stderr, "[UnresolvedSubstitution] current snapshot: "+warning), 1)
					var result struct {
						Changes []diff.Change `json:"Changes"`
					}
					assert.NoError(t, json.Unmarshal([]byte(got.stdout), &result))
					assert.Equal(t, len(result.Changes), 1)
					var old, current map[string]any
					assert.NoError(t, json.Unmarshal(result.Changes[0].Old, &old))
					assert.NoError(t, json.Unmarshal(result.Changes[0].New, &current))
					assert.Diff(t, current["data"], any(want))
					want["revision"] = "before"
					assert.Diff(t, old["data"], any(want))
				} else {
					assert.Equal(t, strings.Count(got.stderr, "[UnresolvedSubstitution]"), 1)
					assert.Equal(t, strings.Count(got.stderr, "[UnresolvedSubstitution] "+warning), 1)
					var documents []map[string]any
					assert.NoError(t, json.Unmarshal([]byte(got.stdout), &documents))
					var found bool
					for _, doc := range documents {
						if manifest.DocKind(doc) == manifest.KindConfigMap &&
							manifest.DocMetadata(doc).Name == "selected" {
							found = true
							assert.Diff(t, doc["data"], any(want))
						}
					}
					assert.Equal(t, found, true)
				}
			})
		}
	}
}

func assertDataOwnerChain(t *testing.T, chain bool, diagnostic string) {
	t.Helper()
	assert.FatalIf(t, chain && (!strings.Contains(diagnostic, "producer-chain") ||
		!strings.Contains(diagnostic, "missing-producer-root")), "producer's transitive root missing: %s", diagnostic)
}

func assertOwnerIndependentYAML(t *testing.T, selected *string, output string) {
	t.Helper()
	*selected = cmp.Or(*selected, output)
	assert.FatalIf(t, output != *selected, "producer health changed selected YAML: want %s, got %s", *selected, output)
}

func runNamedScopeSubstituteOwnersName(t *testing.T, tc *struct {
	name     string
	secret   bool
	self     bool
	broken   bool
	absent   bool
	required bool
},
) {
	t.Helper()

	root := writeNamedScopeFixture(t)
	kind := "ConfigMap"
	if tc.secret {
		kind = "Secret"
	}
	appendScopeSpec(
		t,
		root,
		"cluster/ks.yaml",
		fmt.Sprintf(
			"  postBuild:\n    substituteFrom: [{kind: %s, name: scope-input, optional: %t}]\n",
			kind,
			!tc.self && !tc.required,
		),
	)
	if !tc.absent {
		testutil.WriteFile(
			t,
			root,
			"cluster/producer.yaml",
			testutil.KustomizationYAML(
				"producer",
				"flux-system",
				"  path: ./values\n  sourceRef: {kind: GitRepository, name: flux-system, namespace: flux-system}\n",
			),
		)
		resources := "resources: [input.yaml"
		if tc.broken {
			resources += ", missing.yaml"
		}
		testutil.WriteFile(t, root, "values/kustomization.yaml", resources+"]\n")
		input := "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: scope-input, namespace: flux-system}\ndata: {SCOPE: ready}\n"
		if tc.secret {
			input = "apiVersion: external-secrets.io/v1\nkind: ExternalSecret\nmetadata: {name: scope-input, namespace: flux-system}\nspec:\n  dataFrom: [{extract: {key: scope-input}}]\n"
		}
		testutil.WriteFile(t, root, "values/input.yaml", input)
		if tc.self {
			testutil.WriteFile(t, root, "selected/kustomization.yaml", "resources: [cm.yaml, input.yaml]\n")
			testutil.WriteFile(t, root, "selected/input.yaml", input)
		}
	}
	flags := commonFlags{path: filepath.Join(root, "cluster"), cacheDir: t.TempDir(), concurrency: 2}
	runs, runErr := renderTreesForTest(t.Context(), t, flags.bindInputTrees(inputTrees(false)), buildOrchCfg(&flags))
	assert.FatalIf(t, len(runs) != 1, "missing run: %v", runErr)
	run := runs[0]
	res := run.Result
	id := testutil.KustomizationID("flux-system", "selected")
	requiredFailure := tc.broken && tc.required
	assert.FatalIf(t, res == nil || (len(outputByParent(res.Manifests)[id]) == 0) != requiredFailure ||
		(len(res.Blocked[id]) != 0) != requiredFailure, "consumer did not render independently: %+v", res)
	cli := runCLI(
		t,
		"build",
		"ks",
		"selected",
		"--path",
		flags.path,
		"--cache-dir",
		t.TempDir(),
		"--concurrency",
		"2",
	)
	out, stderr, code := cli.stdout, cli.stderr, cli.code
	assert.FatalIf(
		t,
		(code == 1) != requiredFailure || strings.Contains(out, "name: selected") == requiredFailure,
		"substitution owner policy: code=%d output=%s diagnostics=%s",
		code,
		out,
		stderr,
	)
	assert.FatalIf(
		t,
		tc.broken && strings.Contains(stderr, "producer") == tc.secret,
		"producer failure policy violated: %s",
		stderr,
	)
}
