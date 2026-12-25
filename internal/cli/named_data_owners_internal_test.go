package cli

import (
	"cmp"
	"path/filepath"
	"strings"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/engine/orchestrator"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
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
	editScopeObject(t,
		root,
		"cluster/hr.yaml", func(hr *helmv2.HelmRelease) {
			hr.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: tc.kind, Name: "values", Optional: tc.optional}}
		})
	producerKS := manifesttest.KustomizationFrom(
		"flux-system",
		"producer",
		"./values",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	producerKS.Spec.Interval.Duration = 10 * time.Minute
	testutil.WriteFile(
		t,
		root,
		"cluster/producer.yaml",
		manifesttest.Manifests(producerKS),
	)
	if tc.chain {
		editScopeObject(t, root, "cluster/producer.yaml", func(owner *kustomizev1.Kustomization) {
			owner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "producer-chain"}}
		})
		producerChainKS := manifesttest.KustomizationFrom(
			"flux-system",
			"producer-chain",
			"./values",
			manifesttest.GitSource("flux-system", "flux-system"),
		)
		producerChainKS.Spec.DependsOn = []kustomizev1.DependencyReference{
			{Name: "missing-producer-root", Namespace: "other"},
		}
		testutil.WriteFile(
			t,
			root,
			"cluster/producer-chain.yaml",
			manifesttest.Manifests(producerChainKS),
		)
	}
	inputFile := "values/input.yaml"
	resources := []string{"input.yaml"}
	if tc.broken {
		resources = append(resources, "missing.yaml")
	}
	testutil.WriteFile(t, root, "values/kustomization.yaml", manifesttest.Resources(resources...))
	values := manifesttest.YAML(map[string]string{"greeting": "hello"})
	var input runtime.Object = manifesttest.ConfigMap("apps", "values", map[string]string{"values.yaml": values})
	if tc.absent {
		input = secretProducer("apps", "values-producer", "values", "values")
	} else if tc.kind == manifest.KindSecret {
		input = &corev1.Secret{
			Name:      "values",
			Namespace: "apps",
			Data:      map[string][]byte{"values.yaml": []byte(values)},
		}
	}
	testutil.WriteFile(t, root, inputFile, manifesttest.Manifests(input))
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
	editScopeObject(t,
		root,
		"cluster/ks.yaml", func(owner *kustomizev1.Kustomization) {
			owner.Spec.PostBuild = &kustomizev1.PostBuild{
				SubstituteFrom: []kustomizev1.SubstituteReference{
					{Kind: kind, Name: "scope-input", Optional: !tc.self && !tc.required},
				},
			}
		})
	if !tc.absent {
		testutil.WriteFile(
			t,
			root,
			"cluster/producer.yaml",
			manifesttest.Manifests(
				manifesttest.KustomizationFrom(
					"flux-system",
					"producer",
					"./values",
					manifesttest.GitSource("flux-system", "flux-system"),
				),
			),
		)
		resources := []string{"input.yaml"}
		if tc.broken {
			resources = append(resources, "missing.yaml")
		}
		testutil.WriteFile(t, root, "values/kustomization.yaml", manifesttest.Resources(resources...))
		input := manifesttest.YAML(
			manifesttest.ConfigMap("flux-system", "scope-input", map[string]string{"SCOPE": "ready"}),
		)
		if tc.secret {
			input = manifesttest.Manifests(secretProducer("flux-system", "scope-input", "", "scope-input"))
		}
		testutil.WriteFile(t, root, "values/input.yaml", input)
		if tc.self {
			testutil.WriteFile(t, root, "selected/kustomization.yaml", manifesttest.Resources("cm.yaml", "input.yaml"))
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
