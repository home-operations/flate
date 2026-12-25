package cli

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"crypto/sha256"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime/metrics"
	"strconv"
	"strings"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/config"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	"helm.sh/helm/v4/pkg/helmpath"
	"helm.sh/helm/v4/pkg/registry"
	repov1 "helm.sh/helm/v4/pkg/repo/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"oras.land/oras-go/v2/content"
	"sigs.k8s.io/kustomize/api/types"
	kyaml "sigs.k8s.io/kustomize/kyaml/yaml"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type workBenchValidation struct {
	output [sha256.Size]byte
	work   manifest.WorkCounts
}

type workBenchPreparation struct {
	args  []string
	reset func(warm bool)
}

func workBenchRemoteCases(b *testing.B) []workBenchCase {
	b.Helper()
	serverURL := workBenchRemoteServer(b, b.Cleanup)
	ociFiles := map[string]string{}
	for i := range 16 {
		ociFiles[fmt.Sprintf(
			"flux/release-%02d.yaml",
			i,
		)] = workBenchOCIRelease(serverURL, i)
	}
	httpFiles := workBenchHTTPFiles(serverURL)
	shared := maps.Clone(httpFiles)
	for i := range 8 {
		shared[fmt.Sprintf("flux/release-%02d.yaml", i)] = benchHTTPRelease("release-" + strconv.Itoa(i))
	}
	return []workBenchCase{
		{name: "acquisition/oci-simultaneous", files: ociFiles, argv: []string{"build", "all"}},
		{name: "acquisition/large-index", files: httpFiles, argv: []string{"build", "all"}},
		{name: "acquisition/cold-shared-source", files: shared, argv: []string{"build", "all"}},
	}
}

func workBenchOCIRelease(serverURL string, index int) string {
	hr := benchRelease(fmt.Sprintf("release-%02d", index))
	hr.Spec.Chart.Kind = sourcev1.OCIRepositoryKind
	hr.Spec.Chart.Spec.OCIRepositorySpec = sourcev1.OCIRepositorySpec{
		URL: fmt.Sprintf(
			"%s://%s/%s-%02d",
			registry.OCIScheme,
			strings.TrimPrefix(serverURL, "http://"),
			benchChart,
			index,
		),
		Insecure:  true,
		Reference: &sourcev1.OCIRepositoryRef{Tag: benchVersion},
	}
	return benchManifest(hr).MustString()
}

func benchHTTPRelease(name string) string {
	hr := benchRelease(name)
	hr.Spec.Interval = metav1.Duration{}
	hr.Spec.Chart.Spec = helmv2.HelmChartTemplateSpec{
		Chart: benchChart, Version: benchVersion,
		SourceRef: &helmv2.CrossNamespaceObjectReference{Kind: sourcev1.HelmRepositoryKind, Name: "repo"},
	}
	return benchManifest(hr).MustString()
}

func workBenchHTTPFiles(serverURL string) map[string]string {
	repo := &sourcev1.HelmRepository{
		Name: "repo", Namespace: benchNamespace,
		Spec: sourcev1.HelmRepositorySpec{URL: serverURL, Interval: metav1.Duration{Duration: time.Hour}},
	}
	return map[string]string{
		"flux/repo.yaml": benchManifest(repo).MustString(),
		benchReleaseFile: benchHTTPRelease("release"),
	}
}

func workBenchDiffCases(base map[string]string, count int) []workBenchCase {
	edits := workBenchEdits(count)
	cases := make([]workBenchCase, 0, 2*len(edits))
	for _, edit := range edits {
		before := maps.Clone(base)
		maps.Copy(before, edit.prepare)
		after := maps.Clone(before)
		maps.Copy(after, edit.changes)
		edited := len(edit.changes)
		for _, warm := range []bool{false, true} {
			cases = append(
				cases,
				workBenchCase{
					name:   "diff/" + edit.name,
					before: before,
					files:  after,
					argv: []string{
						"diff",
						"all",
						"-o",
						"diff",
					},
					warm:   warm,
					edited: edited,
					owners: edit.owners,
				},
			)
		}
	}
	return cases
}

func workBenchProof(b *testing.B, diagnostic string) manifest.WorkCounts {
	b.Helper()
	work, err := testutil.DecodeReconcileWork(diagnostic)
	if err != nil {
		b.Fatal(err)
	}
	totals := work.Totals
	if work.Summaries != 2 || totals.FileEntries == 0 || totals.RawKeyPrepares == 0 {
		b.Fatalf("missing paired work proof: summaries=%d files=%d raw keys=%d",
			work.Summaries, totals.FileEntries, totals.RawKeyPrepares)
	}
	return totals
}

func newHeapSampler() heapSampler {
	s := heapSampler{command: make(chan bool), result: make(chan uint64), joined: make(chan struct{})}
	go func() {
		defer close(s.joined)
		ticker := time.NewTicker(time.Millisecond)
		ticker.Stop()
		defer ticker.Stop()
		var baseline, peak uint64
		samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
		sample := func() uint64 {
			metrics.Read(samples)
			heap := samples[0].Value.Uint64()
			peak = max(peak, heap)
			return heap
		}
		for {
			select {
			case start, ok := <-s.command:
				if !ok {
					return
				}
				if start {
					peak = 0
					baseline = sample()
					ticker.Reset(time.Millisecond)
					s.result <- 0
				} else {
					ticker.Stop()
					sample()
					s.result <- peak - baseline
				}
			case <-ticker.C:
				sample()
			}
		}
	}()
	return s
}

type heapSampler struct {
	command chan bool
	result  chan uint64
	joined  chan struct{}
}

func workBenchCases() []workBenchCase {
	const count = 16
	base := workBenchFiles(count)
	cases := workBenchScopeCases(base)
	cases = append(cases, workBenchDiffCases(base, count)...)
	historyBefore := maps.Clone(base)
	historyBefore["charts/demo/requirements.yaml"] = manifesttest.YAML(
		map[string][]chartv2.Dependency{"dependencies": {}},
	)
	historyAfter := maps.Clone(historyBefore)
	historyAfter[benchReleaseFile] = benchLocalRelease(benchChanged)
	cases = append(
		cases,
		workBenchCase{
			name:   "diff/decoder-history",
			before: historyBefore,
			files:  historyAfter,
			argv: []string{
				"diff",
				"all",
				"-o",
				"diff",
			},
			warm:   true,
			edited: 1,
			owners: 1,
		},
	)
	cases = append(cases, workBenchComplexityCases()...)
	cases = append(
		cases,

		workBenchCase{
			name:  "full/large",
			files: workBenchFiles(1000),
			argv: []string{
				"build",
				"all",
			},
			operationLimit: 2500 * time.Millisecond,
			setupLimit:     2 * time.Second,
		},

		workBenchCase{name: "full/warm", files: base, argv: []string{"build", "all"}, warm: true},
	)
	for _, workers := range []int{1, 4, 16} {
		cases = append(
			cases,
			workBenchCase{
				name: fmt.Sprintf(
					"full/concurrency_%d",
					workers,
				),
				files: base,
				argv: []string{
					"build",
					"all",
					"--concurrency",
					strconv.Itoa(
						workers,
					),
				},
			},
		)
	}
	large := maps.Clone(base)
	large[benchTemplateFile] = manifesttest.YAML(
		manifesttest.ConfigMap(
			benchNamespace,
			"release-output",
			map[string]string{"payload": `{{ repeat 262144 "x" }}`},
		),
	)
	cases = append(
		cases,
		workBenchCase{
			name:  "output/large-json",
			files: large,
			argv:  []string{"build", "all", "-o", "json"},
			warm:  true,
		},
	)
	multi := map[string]string{}
	entry := types.Kustomization{}
	for _, cluster := range []string{"alpha", "omega"} {
		owner := benchOwner(cluster, "./"+cluster+"/app")
		owner.Spec.SourceRef = kustomizev1.CrossNamespaceSourceReference{}
		multi[cluster+"/flux.yaml"] = benchManifest(owner).MustString()
		multi[cluster+"/app/kustomization.yaml"] = manifesttest.YAML(
			&types.Kustomization{Resources: []string{"cm.yaml"}},
		)
		multi[cluster+"/app/cm.yaml"] = manifesttest.YAML(manifesttest.ConfigMap(benchNamespace, cluster, nil))
		entry.Resources = append(entry.Resources, "../"+cluster+"/flux.yaml")
	}
	multi["flux/kustomization.yaml"] = manifesttest.YAML(&entry)
	cases = append(cases, workBenchCase{name: "clusters/two", files: multi, argv: []string{"build", "all"}})
	return cases
}

func benchmarkWorkRun(b *testing.B, tc *workBenchCase, peakArm bool) [sha256.Size]byte {
	b.Helper()
	setup := time.Now()
	preparation := prepareWorkBench(b, tc)
	args, reset := preparation.args, preparation.reset
	var stdout, stderr bytes.Buffer
	reset(tc.warm)
	proof := tc.validateRun(b, preparation, &stdout, &stderr)
	want, fileVisits, readerVisits, rawKeys := proof.output, proof.work.FileEntries, proof.work.ReaderEdges, proof.work.RawKeyPrepares

	var sampler heapSampler
	if peakArm {
		sampler = newHeapSampler()
		defer func() { close(sampler.command); <-sampler.joined }()
	}
	setupElapsed := time.Since(setup)
	operationLimit := cmp.Or(tc.operationLimit, 250*time.Millisecond)
	setupLimit := cmp.Or(tc.setupLimit, time.Second)
	b.ReportAllocs()
	var resetTime time.Duration
	var peak uint64
	var overruns int
	for b.Loop() {
		b.StopTimer()
		started := time.Now()
		reset(tc.warm)
		resetTime += time.Since(started)
		stdout.Reset()
		stderr.Reset()
		if peakArm {
			sampler.command <- true
			<-sampler.result
		}
		b.StartTimer()
		started = time.Now()
		code := Run(args, &stdout, &stderr, RunConfig{})
		elapsed := time.Since(started)
		b.StopTimer()
		if peakArm {
			sampler.command <- false
			peak = max(peak, <-sampler.result)
		}
		if elapsed > operationLimit {
			overruns++
		}
		if code != 0 || workBenchOutputDigest(tc.argv[0], stdout.Bytes()) != want {
			b.Fatalf("operation exit=%d output digest differs: %s", code, &stderr)
		}
		b.StartTimer()
	}
	b.ReportMetric(float64(setupElapsed.Nanoseconds()), "setup-ns")
	var setupOverruns float64
	if setupElapsed > setupLimit {
		setupOverruns = 1
	}
	b.ReportMetric(setupOverruns, "setup-overruns")
	b.ReportMetric(float64(setupLimit.Nanoseconds()), "setup-limit-ns")
	b.ReportMetric(float64(operationLimit.Nanoseconds()), "operation-limit-ns")
	b.ReportMetric(float64(resetTime.Nanoseconds())/float64(b.N), "reset-ns/op")
	b.ReportMetric(float64(overruns)/float64(b.N), "budget-overruns/op")
	b.ReportMetric(float64(len(tc.files)), "total-files")
	b.ReportMetric(float64(tc.edited), "edited-files")
	b.ReportMetric(float64(tc.owners), "changed-owners")
	if tc.edited != 0 {
		b.ReportMetric(float64(fileVisits), "file-visits")
		b.ReportMetric(float64(readerVisits), "reader-visits")
		b.ReportMetric(float64(rawKeys), "raw-key-prepares")
	}
	if peakArm {
		b.ReportMetric(float64(peak), "peak-heap-B")
	}
	return want
}

type workBenchCase struct {
	name           string
	files          map[string]string
	before         map[string]string
	argv           []string
	warm           bool
	largeTree      bool
	dirty          bool
	affected       []string
	edited, owners int
	operationLimit time.Duration
	setupLimit     time.Duration
}

func (tc *workBenchCase) validateRun(
	b *testing.B,
	preparation workBenchPreparation,
	stdout, stderr *bytes.Buffer,
) workBenchValidation {
	b.Helper()
	if tc.edited != 0 {
		preparation.args = append(append([]string{}, preparation.args...), "--log-level", "debug")
	}
	if code := Run(preparation.args, stdout, stderr, RunConfig{}); code != 0 {
		b.Fatalf("prevalidation exit=%d: %s", code, stderr)
	}
	want := workBenchOutputDigest(tc.argv[0], stdout.Bytes())
	if (tc.before == nil || !strings.HasSuffix(tc.name, "/interval")) && stdout.Len() == 0 {
		b.Fatal("prevalidation produced no output")
	}
	var work manifest.WorkCounts
	if tc.edited != 0 {
		work = workBenchProof(b, stderr.String())
	}
	if tc.largeTree {
		tc.validateLargeTree(b, preparation, stdout, stderr)
	}

	return workBenchValidation{output: want, work: work}
}

func workBenchOutputDigest(command string, stream []byte) [sha256.Size]byte {
	if command == "test" {
		stream = []byte(testutil.NormalizeTestDuration(string(stream)))
	}
	return sha256.Sum256(stream)
}

func workBenchComplexityCases() []workBenchCase {
	cases := make([]workBenchCase, 0, 4)
	for _, count := range []int{100, 200} {
		before := workBenchFiles(1)
		app := benchApp(0)
		inputs := types.ConfigMapArgs{
			Name: "file-inputs",
		}
		for i := range count {
			name := fmt.Sprintf("files/input-%04d.txt", i)
			inputs.FileSources = append(inputs.FileSources, name)
			before["app/"+name] = "before\n"
		}
		app.ConfigMapGenerator = []types.ConfigMapArgs{inputs}
		before[benchAppPackage] = manifesttest.YAML(app)
		for _, mode := range []string{"logical-edit-many-files", "one-edited-file"} {
			after := maps.Clone(before)
			edited := count
			if mode == "one-edited-file" {
				edited = 1
			}
			for i := range edited {
				file := fmt.Sprintf("app/files/input-%04d.txt", i)
				after[file] = "after!\n"
			}
			cases = append(
				cases,
				workBenchCase{
					name: fmt.Sprintf(
						"complexity/%s/candidates_%d/edited_%d",
						mode,
						count,
						edited,
					),
					before: before,
					files:  after,
					argv: []string{
						"diff",
						"all",
						"-o",
						"diff",
					},
					warm:   true,
					edited: edited,
					owners: 1,
				},
			)
		}
	}
	return cases
}

func requireWorkBenchPersistence(b *testing.B, seed string) {
	b.Helper()
	owner, err := sourcecache.New(b.Context(), seed)
	if err != nil {
		b.Fatal(err)
	}
	persistent := owner.CanPersistRenders()
	if err := owner.Close(); err != nil {
		b.Fatal(err)
	}
	if !persistent {
		b.Fatal("warm rows require a clean VCS-stamped build with render persistence")
	}
}

func prepareWorkBench(b *testing.B, tc *workBenchCase) workBenchPreparation {
	b.Helper()
	root := testutil.WriteTree(b, tc.files)
	b.Setenv(envKey("registry-config"), testutil.AnonymousRegistry(b, "localhost"))
	repo := testutil.GitInit(b, root)
	cache := b.TempDir()
	seed := b.TempDir()
	args := append([]string{}, tc.argv...)
	args = append(args, "--path", filepath.Join(root, "flux"), "--cache-dir", cache)
	hasConcurrency := false
	for _, arg := range args {
		hasConcurrency = hasConcurrency || arg == "--concurrency"
	}
	if !hasConcurrency {
		args = append(args, "--concurrency", "4")
	}
	seedRoot := root
	var base string
	if tc.largeTree {
		if _, err := repo.CreateRemote(
			&config.RemoteConfig{Name: "origin", URLs: []string{workBenchOrigin}},
		); err != nil {
			b.Fatal(err)
		}
		base = testutil.GitCommitAll(b, repo, "base", workBenchCommitOptions()).String()
	}
	if tc.before != nil {
		seedRoot = testutil.WriteTree(b, tc.before)
		testutil.GitInit(b, seedRoot)
		args = append(args, "--path-orig", filepath.Join(seedRoot, "flux"))
	}
	if tc.warm {
		requireWorkBenchPersistence(b, seed)
		var stderr bytes.Buffer
		if code := Run(
			[]string{
				"build",
				"all",
				"--path",
				filepath.Join(seedRoot, "flux"),
				"--cache-dir",
				seed,
				"--concurrency",
				"4",
			},
			io.Discard,
			&stderr, RunConfig{},
		); code != 0 {
			if tc.before != nil {
				b.Fatalf("accepted BASE seed: %s", &stderr)
			}
			b.Fatalf("accepted seed: %s", &stderr)
		}
	}
	if tc.largeTree {
		args = tc.prepareLargeTreeHead(b, repo, base, args)
	}
	reset := func(warm bool) {
		if err := os.RemoveAll(cache); err != nil {
			b.Fatal(err)
		}
		if err := os.MkdirAll(cache, 0o750); err != nil {
			b.Fatal(err)
		}
		if warm {
			testutil.CopyTree(b, seed, cache)
		}
	}
	return workBenchPreparation{args: args, reset: reset}
}

func workBenchRemoteServer(b *testing.B, cleanup func(func())) string {
	b.Helper()
	metadata := &chartv2.Metadata{APIVersion: chartv2.APIVersionV2, Name: benchChart, Version: benchVersion}
	template := benchManifest(manifesttest.ConfigMap(benchNamespace, "{{ .Release.Name }}", nil)).MustString()
	// Benchmark setup failures must remain attributed to their selected row, even with TMPDIR blocked.
	const chartMode = 0o644
	const filename = "chart.tgz"
	archive := testutil.TarGz(b, map[string]string{
		metadata.Name + "/" + chartutil.ChartfileName:             manifesttest.YAML(metadata),
		metadata.Name + "/" + chartutil.TemplatesDir + "/cm.yaml": template,
	}, chartMode, gzip.DefaultCompression)
	image := testutil.PackImage(b, metadata, archive)
	imageBytes, err := content.FetchAll(b.Context(), image.Store, image.Manifest)
	assert.NoError(b, err)
	blobs := make(map[string][]byte, len(image.Blobs))
	for _, blob := range image.Blobs {
		blobs[blob.Digest.String()], err = content.FetchAll(b.Context(), image.Store, blob)
		assert.NoError(b, err)
	}
	index := repov1.NewIndexFile()
	for i := range 1000 {
		version := *metadata
		version.Version = fmt.Sprintf("1.0.%d", i)
		assert.NoError(b, index.MustAdd(&version, filename, "", ""))
	}
	// Timestamp fields are absent from this metadata-only index workload.
	var view kyaml.RNode
	assert.NoError(b, view.UnmarshalJSON(manifesttest.JSON(index).Raw))
	assert.NoError(b, view.PipeE(kyaml.Clear("generated")))
	entries, err := view.Pipe(kyaml.Lookup("entries", benchChart))
	assert.NoError(b, err)
	assert.NoError(b, entries.VisitElements(func(entry *kyaml.RNode) error {
		entry.Field("urls").Value.YNode().Style = kyaml.FlowStyle
		return entry.PipeE(kyaml.Clear("created"))
	}))
	indexBytes := view.MustString()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/"+helmpath.CacheIndexFile(""):
			_, _ = io.WriteString(w, indexBytes)
		case r.URL.Path == "/"+filename:
			_, _ = w.Write(archive)
		case r.URL.Path == "/v2/":
		case strings.Contains(r.URL.Path, "/manifests/"):
			w.Header().Set("Content-Type", image.Manifest.MediaType)
			w.Header().Set("Docker-Content-Digest", image.Manifest.Digest.String())
			w.Header().Set("Content-Length", strconv.FormatInt(image.Manifest.Size, 10))
			if r.Method != http.MethodHead {
				_, _ = w.Write(imageBytes)
			}
		case strings.Contains(r.URL.Path, "/blobs/"):
			_, key, _ := strings.CutLast(r.URL.Path, "/")
			if body, ok := blobs[key]; ok {
				_, _ = w.Write(body)
			} else {
				http.NotFound(w, r)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	cleanup(server.Close)
	return server.URL
}

func workBenchScopeCases(base map[string]string) []workBenchCase {
	cases := make([]workBenchCase, 0, 6)
	for _, scope := range []struct {
		name string
		argv []string
	}{
		{"hr", []string{"build", "hr", "release"}},
		{"ks", []string{"build", "ks", "app"}},
		{"namespace", []string{"build", "all", "-n", "apps"}},
	} {
		for _, warm := range []bool{false, true} {
			cases = append(cases, workBenchCase{name: "scope/" + scope.name, files: base, argv: scope.argv, warm: warm})
		}
	}
	return cases
}

func BenchmarkWorkCLI(b *testing.B) {
	cases := workBenchCases()
	cases = append(cases, workBenchRemoteCases(b)...)
	for i := range cases {
		tc := &cases[i]
		tc.benchmarkArms(b, func(b *testing.B, peak bool) {
			b.Helper()
			benchmarkWorkRun(b, tc, peak)
		})
	}
	b.Run("large-tree", benchmarkWorkLargeTree)
}

func (tc *workBenchCase) benchmarkArms(b *testing.B, run func(*testing.B, bool)) {
	b.Helper()
	regime := "cold"
	if tc.warm {
		regime = "warm"
	}
	b.Run(tc.name+"/"+regime+"/allocations", func(row *testing.B) { run(row, false) })
	b.Run(tc.name+"/"+regime+"/peak", func(row *testing.B) { run(row, true) })
}
