package cli

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	workBenchOrigin              = "https://example.test/large-tree.git"
	workBenchEditedOutput        = 0
	workBenchSelectedConsumers   = 124
	workBenchOwners              = 360
	workBenchChains              = 6
	workBenchEditChains          = 4
	workBenchGenerators          = 6
	workBenchOutputsPerGenerator = 4
	workBenchArtifacts           = workBenchGenerators * workBenchOutputsPerGenerator
)

func workBenchCommitOptions() *git.CommitOptions {
	return &git.CommitOptions{Author: &object.Signature{
		Name: "fixture", Email: "fixture@example.test", When: time.Unix(1_700_000_000, 0).UTC(),
	}}
}

//nolint:gocritic // unnamedResult conflicts with nonamedreturns.
func workBenchLargeFiles(b, parent *testing.B) (map[string]string, []string) {
	b.Helper()
	const clusterSource = "  sourceRef: {kind: GitRepository, name: cluster}\n"
	serverURL := workBenchRemoteServer(b, parent.Cleanup)
	files := workBenchHTTPFiles(serverURL)
	files["flux/release-00.yaml"] = workBenchOCIRelease(serverURL, 0)
	files["flux/cluster.yaml"] = "apiVersion: source.toolkit.fluxcd.io/v1\nkind: GitRepository\n" +
		"metadata: {name: cluster, namespace: apps}\nspec: {url: '" + workBenchOrigin + "', interval: 1h}\n"
	files["flux/bootstrap.yaml"] = testutil.KustomizationYAML("bootstrap", "apps", "  path: ./flux\n"+clusterSource)
	files[workBenchComponentPath()] = "apiVersion: kustomize.config.k8s.io/v1alpha1\nkind: Component\n" +
		"commonAnnotations: {shared: old}\n"
	files["flux/set.yaml"] = `apiVersion: fluxcd.controlplane.io/v1
kind: ResourceSet
metadata: {name: parent, namespace: apps}
spec:
  resources:
    - apiVersion: fluxcd.controlplane.io/v1
      kind: ResourceSet
      metadata: {name: child, namespace: apps}
      spec:
        resources:
          - apiVersion: v1
            kind: ConfigMap
            metadata: {name: nested-output, namespace: apps}
`

	//nolint:usetesting // The row reports setup errors and the parent owns the directory.
	externalDir, err := os.MkdirTemp("", "flate-workbench-")
	if err != nil {
		b.Fatalf("create external benchmark repository: %v", err)
	}
	parent.Cleanup(func() {
		if cleanupErr := os.RemoveAll(externalDir); cleanupErr != nil {
			parent.Errorf("remove external benchmark repository: %v", cleanupErr)
		}
	})
	external, err := filepath.EvalSymlinks(externalDir)
	if err != nil {
		b.Fatalf("resolve external benchmark repository: %v", err)
	}
	testutil.WriteFile(b, external, "cm.yaml",
		"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: external-output, namespace: apps}\n")
	testutil.WriteFile(b, external, "kustomization.yaml", "resources: [cm.yaml]\n")
	externalRepo := testutil.GitInit(b, external)
	externalCommit := testutil.GitCommitAll(b, externalRepo, "external", workBenchCommitOptions())
	externalURL := url.URL{Scheme: "file", Path: external}
	files["flux/external.yaml"] = "apiVersion: source.toolkit.fluxcd.io/v1\nkind: GitRepository\n" +
		"metadata: {name: external, namespace: apps}\nspec:\n  url: '" + externalURL.String() +
		"'\n  ref: {commit: " + externalCommit.String() + "}\n  interval: 1h\n"
	files["flux/external-build.yaml"] = testutil.KustomizationYAML("external-build", "apps",
		"  path: ./\n  sourceRef: {kind: GitRepository, name: external}\n")

	var resources strings.Builder
	resources.WriteString("resources:\n")
	for _, name := range []string{
		"cluster", "bootstrap", "repo", "release", "release-00", "set", "external", "external-build",
	} {
		fmt.Fprintf(&resources, "  - %s.yaml\n", name)
	}
	for i := range workBenchGenerators {
		name := workBenchGeneratorName(i)
		var generator strings.Builder
		fmt.Fprintf(&generator, `apiVersion: source.extensions.fluxcd.io/v1beta1
kind: ArtifactGenerator
metadata: {name: %s, namespace: apps}
spec:
  sources: [{alias: repo, kind: GitRepository, name: cluster}]
  artifacts:
`, name)
		for j := range workBenchOutputsPerGenerator {
			output := i*workBenchOutputsPerGenerator + j
			fmt.Fprintf(&generator, "    - name: %s\n      copy:\n        - from: \"@repo/%s/**\"\n"+
				"          to: \"@artifact/\"\n", workBenchArtifactName(output), workBenchArtifactInput(output))
		}
		files["flux/"+name+".yaml"] = generator.String()
		fmt.Fprintf(&resources, "  - %s.yaml\n", name)
	}
	affected := workBenchWorkloads(files, &resources)
	files["flux/kustomization.yaml"] = resources.String()
	return files, affected
}

func workBenchArtifactName(index int) string {
	return fmt.Sprintf("artifact-%02d", index)
}

func workBenchArtifactInput(output int) string {
	return "artifact-inputs/" + workBenchArtifactName(output)
}

func workBenchComponentPath() string {
	return workBenchArtifactInput(workBenchEditedOutput) + "/shared/kustomization.yaml"
}

func workBenchGeneratorName(index int) string {
	return fmt.Sprintf("generator-%02d", index)
}

func workBenchComponentEligible(index int) bool {
	return index%workBenchChains < workBenchEditChains
}

func workBenchWorkloads(files map[string]string, resources *strings.Builder) []string {
	random := rand.New(rand.NewPCG(1729, 0))
	var affected []string
	unaffected := 0
	for i := range workBenchOwners {
		name := fmt.Sprintf("workload-%03d", i)
		path := "apps/" + name
		spec := "  path: ./" + path + "\n"
		if i >= workBenchChains {
			prior := i - workBenchChains*(1+random.IntN(min(i/workBenchChains, 3)))
			spec += fmt.Sprintf("  dependsOn: [{name: workload-%03d}]\n", prior)
		}
		native := "resources: [cm.yaml]\n"
		output := workBenchEditedOutput
		if workBenchComponentEligible(i) && random.IntN(2) == 0 {
			native += "components: [../../shared]\n"
			affected = append(affected, name)
		} else {
			output = (workBenchEditedOutput + 1 + unaffected%(workBenchArtifacts-1)) % workBenchArtifacts
			unaffected++
		}
		artifact := workBenchArtifactName(output)
		spec += "  sourceRef: {kind: ExternalArtifact, name: " + artifact + "}\n"
		files["flux/"+name+".yaml"] = testutil.KustomizationYAML(name, "apps", spec)
		fmt.Fprintf(resources, "  - %s.yaml\n", name)
		input := workBenchArtifactInput(output) + "/" + path
		files[input+"/cm.yaml"] = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: " + name + ", namespace: apps}\n"
		files[input+"/kustomization.yaml"] = native
	}
	return affected
}

func (tc *workBenchCase) prepareLargeTreeHead(b *testing.B, repo *git.Repository, base string, args []string) []string {
	b.Helper()
	wt, err := repo.Worktree()
	if err != nil {
		b.Fatal(err)
	}
	componentPath := workBenchComponentPath()
	wantHead := base
	if tc.edited != 0 {
		testutil.WriteFile(
			b,
			wt.Filesystem().Root(),
			componentPath,
			strings.Replace(tc.files[componentPath], "shared: old", "shared: new", 1),
		)
		baseRef := "HEAD"
		if !tc.dirty {
			baseRef = base
			wantHead = testutil.GitCommitAll(b, repo, "edit component", workBenchCommitOptions()).String()
		}
		args = append(args, "--base", baseRef)
	}
	head, err := repo.Head()
	if err != nil {
		b.Fatal(err)
	}
	status, err := wt.Status()
	if err != nil {
		b.Fatal(err)
	}
	if head.Hash().String() != wantHead || (tc.edited != 0 && !tc.dirty && wantHead == base) {
		b.Fatalf("unexpected Git history: base=%s head=%s expected=%s", base, head.Hash(), wantHead)
	}
	if tc.dirty {
		change := status[componentPath]
		if len(status) != 1 || change == nil || change.Staging != git.Unmodified || change.Worktree != git.Modified {
			b.Fatalf("wanted one unstaged component change, got %s", status)
		}
	} else if !status.IsClean() {
		b.Fatalf("wanted a clean worktree, got %s", status)
	}
	b.Logf("Git state base=%s head=%s dirty=%t generators=%d artifacts=%d workloads=%d component=%s",
		base, head.Hash(), tc.dirty, workBenchGenerators, workBenchArtifacts, workBenchOwners, componentPath)
	return args
}

func (tc *workBenchCase) validateLargeTree(
	b *testing.B,
	prep workBenchPreparation,
	stdout, stderr *bytes.Buffer,
) {
	b.Helper()
	switch tc.argv[0] {
	case "build":
		validateWorkBenchLargeBuild(b, stdout.Bytes())
	case "test":
		validateWorkBenchLargeRoster(b, tc.files, stdout.String())
	case "diff":
		tc.validateLargeTreeDiff(b, prep, stdout, stderr)
	}
}

func validateWorkBenchLargeBuild(b *testing.B, stream []byte) {
	b.Helper()
	docs, err := testutil.SplitDocs(stream)
	if err != nil {
		b.Fatal(err)
	}
	objects := make(map[manifest.NamedResource]bool, len(docs))
	for _, doc := range docs {
		objects[manifest.DocIdentity(doc)] = true
	}
	configMap := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps"}
	for _, name := range []string{"release", "release-00", "nested-output", "external-output"} {
		configMap.Name = name
		if !objects[configMap] {
			b.Fatalf("build missing ConfigMap %s", name)
		}
	}
	for i := range workBenchOwners {
		configMap.Name = fmt.Sprintf("workload-%03d", i)
		if !objects[configMap] {
			b.Fatalf("build missing %s", configMap)
		}
	}
	generator := manifest.NamedResource{
		Group:     manifest.SourceExtensionsDomain,
		Kind:      manifest.KindArtifactGenerator,
		Namespace: "apps",
	}
	for i := range workBenchGenerators {
		generator.Name = workBenchGeneratorName(i)
		if !objects[generator] {
			b.Fatalf("build missing %s", generator)
		}
	}
	artifact := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindExternalArtifact,
		Namespace: "apps",
	}
	for i := range workBenchArtifacts {
		artifact.Name = workBenchArtifactName(i)
		if !objects[artifact] {
			b.Fatalf("build missing %s", artifact)
		}
	}
}

func validateWorkBenchLargeRoster(b *testing.B, files map[string]string, stream string) {
	b.Helper()
	names := make([]string, 0, workBenchOwners)
	for _, file := range slices.Sorted(maps.Keys(files)) {
		if !strings.HasPrefix(file, "flux/") || file == "flux/kustomization.yaml" {
			continue
		}
		docs, err := testutil.SplitDocs([]byte(files[file]))
		if err != nil {
			b.Fatalf("parse test roster declaration %s: %v", file, err)
		}
		for _, doc := range docs {
			id := manifest.DocIdentity(doc)
			if id.KindInfo().Test {
				names = append(names, id.Namespace+"/"+id.Name)
			}
		}
	}
	slices.Sort(names)
	if strings.Count(stream, "\n  ✓  ") != len(names) ||
		!strings.Contains(stream, fmt.Sprintf("\n  ✓ %d passed   ", len(names))) {
		_, verdict, _ := strings.Cut(strings.TrimSpace(stream), "\n\n")
		b.Fatalf("unexpected test roster: %d passing rows, verdict %q", strings.Count(stream, "\n  ✓  "), verdict)
	}
	for _, name := range names {
		if !strings.Contains(stream, " "+name+"\n") {
			b.Fatalf("test roster missing %s", name)
		}
	}
}

func (tc *workBenchCase) validateLargeTreeDiff(
	b *testing.B,
	prep workBenchPreparation,
	stdout, stderr *bytes.Buffer,
) {
	b.Helper()
	diff := stdout.String()
	for _, name := range tc.affected {
		if !strings.Contains(diff, "\n+++ ConfigMap apps/"+name+" ") {
			b.Fatalf("component diff missing %s", name)
		}
	}
	for _, prefix := range []string{"\n+++ ConfigMap ", "shared: old\n", "shared: new\n"} {
		if got := strings.Count(diff, prefix); got != tc.owners {
			b.Fatalf("component diff has %d occurrences of %q, want %d", got, prefix, tc.owners)
		}
	}
	builds := workBenchBuildPaths(stderr.String())
	for i := range workBenchOwners {
		if !workBenchComponentEligible(i) {
			path := fmt.Sprintf("apps/workload-%03d", i)
			if builds[path] != 0 {
				b.Fatalf("diff built unrelated workload %s", path)
			}
		}
	}
	if !tc.warm {
		tc.validateColdArtifactWork(b, stderr.String(), builds)
		return
	}
	prep.reset(false)
	var coldOut, coldErr bytes.Buffer
	if code := Run(
		prep.args,
		&coldOut,
		&coldErr,
		RunConfig{},
	); code != 0 ||
		!bytes.Equal(coldOut.Bytes(), stdout.Bytes()) {
		b.Fatalf("cold control exit=%d or changed output: %s", code, &coldErr)
	}
	cold := workBenchBuildPaths(coldErr.String())
	if cold["flux"] <= builds["flux"] {
		b.Fatalf(
			"warm seed did not reuse the bootstrap render: path=flux cold-builds=%d warm-builds=%d",
			cold["flux"],
			builds["flux"],
		)
	}
	b.Logf("render reuse path=flux cold-builds=%d warm-builds=%d", cold["flux"], builds["flux"])
}

func (tc *workBenchCase) validateColdArtifactWork(b *testing.B, diagnostic string, builds map[string]int) {
	b.Helper()
	work, err := testutil.DecodeReconcileWork(diagnostic)
	if err != nil {
		b.Fatal(err)
	}
	evaluated := [2]map[string]bool{{}, {}}
	apps := [2]map[string]bool{{}, {}}
	generatorName := workBenchGeneratorName(workBenchEditedOutput / workBenchOutputsPerGenerator)
	generator := "ArtifactGenerator.source.extensions.fluxcd.io/apps/" + generatorName
	const consumerPrefix = "Kustomization.kustomize.toolkit.fluxcd.io/apps/"
	for i := range work.Records {
		row := &work.Records[i]
		if row.Counts.Completed == 0 || row.Counts.Failures != 0 || row.Input == "" {
			continue
		}
		side := row.Tree.Side
		switch {
		case row.Phase == manifest.WorkEvaluation && row.Owner == generator:
			evaluated[side][row.Input] = true
		case row.Phase == manifest.WorkKustomize && strings.HasPrefix(row.Owner, consumerPrefix):
			apps[side][strings.TrimPrefix(row.Owner, consumerPrefix)] = true
		}
	}
	for side := range evaluated {
		if len(evaluated[side]) != workBenchOutputsPerGenerator {
			b.Fatalf(
				"side %d: %s completed %d distinct output evaluations, want %d",
				side,
				generator,
				len(evaluated[side]),
				workBenchOutputsPerGenerator,
			)
		}
		selected := 0
		for _, name := range tc.affected {
			if !apps[side][name] || builds["apps/"+name] == 0 {
				b.Fatalf("side %d: cold diff did not build component consumer %s", side, name)
			}
			selected++
		}
		if selected != workBenchSelectedConsumers {
			b.Fatalf("side %d: built %d component consumers, want %d", side, selected, workBenchSelectedConsumers)
		}
		b.Logf("side=%d generator=%s output-evaluations=%d selected-consumers=%d names=%v",
			side, generator, len(evaluated[side]), selected, tc.affected)
	}
}

func workBenchBuildPaths(diagnostic string) map[string]int {
	paths := map[string]int{}
	for _, path := range testutil.KustomizeBuildPaths(diagnostic) {
		paths[strings.TrimPrefix(path, "./")]++
	}
	return paths
}

func TestBenchmarkWorkCLI_LargeTreeSetupFailure(t *testing.T) {
	t.Parallel()
	tmp := filepath.Join(t.TempDir(), "blocked")
	testutil.WriteFileAt(t, tmp, "regular file")
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	const row = "BenchmarkWorkCLI/large-tree/committed-diff/cold/allocations"
	cmd := exec.CommandContext(
		t.Context(),
		executable,
		"-test.run=^$",
		"-test.bench=^"+strings.ReplaceAll(row, "/", "$/^")+"$",
		"-test.benchtime=1x",
	)
	// testing.B.TempDir gives GOTMPDIR precedence, so the parent setup must also reach TMPDIR.
	cmd.Env = append(os.Environ(), "TMPDIR="+tmp, "GOTMPDIR=")
	output, err := cmd.CombinedOutput()
	if _, ok := errors.AsType[*exec.ExitError](err); !ok {
		t.Fatalf("expected benchmark subprocess to fail, got %v:\n%s", err, output)
	}
	if !bytes.Contains(output, []byte("--- FAIL: "+row+"\n")) {
		t.Fatalf("missing failure for %s:\n%s", row, output)
	}
	if !bytes.Contains(output, []byte("mkdir "+tmp+string(os.PathSeparator))) ||
		!bytes.Contains(output, []byte("not a directory")) {
		t.Fatalf("missing temporary directory error:\n%s", output)
	}
}

func benchmarkWorkLargeTree(b *testing.B) {
	parent := b
	var files map[string]string
	var affected []string
	var previousDiff [sha256.Size]byte
	for _, tc := range []workBenchCase{
		{name: "build", argv: []string{"build", "all"}, operationLimit: 8 * time.Second, setupLimit: 12 * time.Second},
		{name: "test", argv: []string{"test", "all"}, operationLimit: 8 * time.Second, setupLimit: 12 * time.Second},
		{name: "committed-diff", argv: []string{"diff", "all", "-o", "diff"}, edited: 1},
		{name: "dirty-diff", argv: []string{"diff", "all", "-o", "diff"}, edited: 1, dirty: true},
		{name: "committed-diff", argv: []string{"diff", "all", "-o", "diff"}, edited: 1, warm: true},
	} {
		tc.largeTree = true
		tc.benchmarkArms(b, func(b *testing.B, peak bool) {
			b.Helper()
			if files == nil {
				files, affected = workBenchLargeFiles(b, parent)
			}
			tc.files = files
			if tc.edited != 0 {
				tc.affected = affected
				tc.owners = len(affected)
				tc.operationLimit = 14 * time.Second
				tc.setupLimit = 32 * time.Second
			}
			output := benchmarkWorkRun(b, &tc, peak)
			b.Logf("output sha256=%x", output)
			if tc.edited == 0 {
				return
			}
			if previousDiff != ([sha256.Size]byte{}) && previousDiff != output {
				b.Fatalf("diff outputs differ: previous=%x current=%x", previousDiff, output)
			}
			previousDiff = output
		})
	}
}
