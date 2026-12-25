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

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/object"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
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
	serverURL := workBenchRemoteServer(b, parent.Cleanup)
	files := workBenchHTTPFiles(serverURL)
	files["flux/release-00.yaml"] = workBenchOCIRelease(serverURL, 0)
	cluster := &sourcev1.GitRepository{
		Name:      "cluster",
		Namespace: benchNamespace,
		Spec:      sourcev1.GitRepositorySpec{URL: workBenchOrigin, Interval: metav1.Duration{Duration: time.Hour}},
	}
	files["flux/cluster.yaml"] = benchManifest(cluster).MustString()
	bootstrap := benchOwner("bootstrap", "./flux")
	bootstrap.Spec.Interval = metav1.Duration{}
	files["flux/bootstrap.yaml"] = benchManifest(bootstrap).MustString()
	files[workBenchComponentPath()] = benchComponent(benchInitial)
	child := &fluxopv1.ResourceSet{
		Name:      "child",
		Namespace: benchNamespace,
		Spec: fluxopv1.ResourceSetSpec{
			Resources: []*apix.JSON{manifesttest.JSON(manifesttest.ConfigMap(benchNamespace, "nested-output", nil))},
		},
	}
	files[benchSetFile] = benchManifest(&fluxopv1.ResourceSet{
		Name: "parent", Namespace: benchNamespace,
		Spec: fluxopv1.ResourceSetSpec{Resources: []*apix.JSON{manifesttest.JSON(benchManifest(child))}},
	}).MustString()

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
	testutil.WriteFile(
		b,
		external,
		"cm.yaml",
		benchManifest(manifesttest.ConfigMap(benchNamespace, "external-output", nil)).MustString(),
	)
	testutil.WriteFile(b, external, "kustomization.yaml", manifesttest.Resources("cm.yaml"))
	externalRepo := testutil.GitInit(b, external)
	externalCommit := testutil.GitCommitAll(b, externalRepo, "external", workBenchCommitOptions())
	externalURL := url.URL{Scheme: "file", Path: external}
	source := cluster.DeepCopy()
	source.Name = "external"
	source.Spec.URL = externalURL.String()
	source.Spec.Reference = &sourcev1.GitRepositoryRef{Commit: externalCommit.String()}
	files["flux/external.yaml"] = benchManifest(source).MustString()
	consumer := benchOwner("external-build", "./")
	consumer.Spec.Interval = metav1.Duration{}
	consumer.Spec.SourceRef.Name = source.Name
	files["flux/external-build.yaml"] = benchManifest(consumer).MustString()

	entry := &types.Kustomization{Resources: []string{
		"cluster.yaml",
		"bootstrap.yaml",
		"repo.yaml",
		"release.yaml",
		"release-00.yaml",
		"set.yaml",
		"external.yaml",
		"external-build.yaml",
	}}
	for i := range workBenchGenerators {
		alias := watcherv1.SourceReference{Alias: "repo", Kind: sourcev1.GitRepositoryKind, Name: cluster.Name}
		generator := &watcherv1.ArtifactGenerator{
			Name: workBenchGeneratorName(i), Namespace: cluster.Namespace,
			Spec: watcherv1.ArtifactGeneratorSpec{Sources: []watcherv1.SourceReference{alias}},
		}
		for j := range workBenchOutputsPerGenerator {
			output := i*workBenchOutputsPerGenerator + j
			generator.Spec.OutputArtifacts = append(generator.Spec.OutputArtifacts, watcherv1.OutputArtifact{
				Name: workBenchArtifactName(output),
				Copy: []watcherv1.CopyOperation{
					{
						From: "@" + alias.Alias + "/" + workBenchArtifactInput(output) + "/**",
						To:   "@" + watcherv1.ArtifactAlias + "/",
					},
				},
			})
		}
		files["flux/"+generator.Name+".yaml"] = benchManifest(generator).MustString()
		entry.Resources = append(entry.Resources, generator.Name+".yaml")
	}
	affected := workBenchWorkloads(files, entry)
	files["flux/kustomization.yaml"] = manifesttest.YAML(entry)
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

func workBenchWorkloads(files map[string]string, entry *types.Kustomization) []string {
	random := rand.New(rand.NewPCG(1729, 0))
	var affected []string
	unaffected := 0
	for i := range workBenchOwners {
		name := fmt.Sprintf("workload-%03d", i)
		path := "apps/" + name
		owner := benchOwner(name, "./"+path)
		owner.Spec.Interval = metav1.Duration{}
		if i >= workBenchChains {
			prior := i - workBenchChains*(1+random.IntN(min(i/workBenchChains, 3)))
			owner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: fmt.Sprintf("workload-%03d", prior)}}
		}
		native := types.Kustomization{Resources: []string{"cm.yaml"}}
		output := workBenchEditedOutput
		if workBenchComponentEligible(i) && random.IntN(2) == 0 {
			native.Components = []string{"../../shared"}
			affected = append(affected, name)
		} else {
			output = (workBenchEditedOutput + 1 + unaffected%(workBenchArtifacts-1)) % workBenchArtifacts
			unaffected++
		}
		owner.Spec.SourceRef = kustomizev1.CrossNamespaceSourceReference{
			Kind: sourcev1.ExternalArtifactKind,
			Name: workBenchArtifactName(output),
		}
		files["flux/"+name+".yaml"] = benchManifest(owner).MustString()
		entry.Resources = append(entry.Resources, name+".yaml")
		input := workBenchArtifactInput(output) + "/" + path
		files[input+"/cm.yaml"] = benchManifest(manifesttest.ConfigMap(benchNamespace, name, nil)).MustString()
		files[input+"/kustomization.yaml"] = manifesttest.YAML(native)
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
			benchComponent(benchChanged),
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
	generator := manifest.NamedResource{
		Kind:      watcherv1.ArtifactGeneratorKind,
		Group:     watcherv1.GroupVersion.Group,
		Namespace: benchNamespace,
		Name:      generatorName,
	}.String()
	consumerPrefix := kustomizev1.KustomizationKind + "." + kustomizev1.GroupVersion.Group + "/" + benchNamespace + "/"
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
