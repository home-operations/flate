package artifactgenerator

import (
	"fmt"
	"io/fs"
	"sync/atomic"
	"testing"
	"testing/fstest"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/pkg/manifest"
)

type workloadFS struct {
	fs.FS

	opens atomic.Int64
	bytes atomic.Int64
}

func (f *workloadFS) Open(name string) (fs.File, error) {
	if name == "unselected" {
		return nil, fmt.Errorf("unselected source body opened")
	}
	file, err := f.FS.Open(name)
	if err != nil {
		return nil, err
	}
	f.opens.Add(1)
	return &workloadFile{File: file, bytes: &f.bytes}, nil
}

func (f *workloadFS) Stat(name string) (fs.FileInfo, error) { return fs.Stat(f.FS, name) }

type workloadFile struct {
	fs.File

	bytes *atomic.Int64
}

func (f *workloadFile) Read(data []byte) (int, error) {
	n, err := f.File.Read(data)
	f.bytes.Add(int64(n))
	return n, err
}

func generatedWorkload(tb testing.TB, count int) (*manifest.RawObject, map[string]any, *workloadFS) {
	tb.Helper()
	artifacts := make([]watcherv1.OutputArtifact, count)
	for i := range artifacts {
		artifacts[i] = watcherv1.OutputArtifact{
			Name: fmt.Sprintf("output-%04d", i),
			Copy: []watcherv1.CopyOperation{{From: "@repo/input", To: "@artifact/input"}},
		}
	}
	doc := manifesttest.Document(
		&watcherv1.ArtifactGenerator{
			Name:      "workload",
			Namespace: "apps",
			Spec: watcherv1.ArtifactGeneratorSpec{
				Sources: []watcherv1.SourceReference{
					{Alias: "repo", Kind: sourcev1.GitRepositoryKind, Name: "repo"},
				},
				OutputArtifacts: artifacts,
			},
		},
	)
	parsed, err := manifest.ParseDoc(doc, manifest.ParseDocOptions{})
	obj, doc := parsed.Object, parsed.Document
	if err != nil {
		tb.Fatal(err)
	}
	input := &workloadFS{
		FS: fstest.MapFS{"input": {Data: []byte("selected\n")}, "unselected": {Data: make([]byte, 1<<20)}},
	}
	return obj.(*manifest.RawObject), doc, input
}

func reconcileWorkload(tb testing.TB, owner *cache.Cache, child *store.Child, input *workloadFS) *store.Store {
	tb.Helper()
	st := store.New()
	st.AddObject(child.Obj, child.Doc)
	repo := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "repo",
	}
	st.SetArtifact(
		repo,
		&store.SourceArtifact{Kind: repo.Kind, FS: input, Key: "input", Content: "input", Digest: "sha256:input"},
	)
	c := New(st, task.NewBounded(2), owner)
	run := &execution{Controller: c}
	run.run.Init(c.Controller, child.Obj.Named())
	defer run.run.Close()
	if err := run.reconcile(tb.Context(), child.Obj.(*manifest.RawObject), manifest.DrainNone); err != nil {
		tb.Fatal(err)
	}
	return st
}

func BenchmarkArtifactGenerator_Outputs(b *testing.B) {
	benchmarkArtifactGeneratorOutputsSegment(b)
}

var _ fs.StatFS = (*workloadFS)(nil)

func benchmarkArtifactGeneratorOutputsSegment(b *testing.B) {
	b.Helper()
	for _, count := range []int{1, 100, 1000} {
		for _, backing := range []string{"memory", "persistent"} {
			for _, warm := range []bool{false, true} {
				b.Run(fmt.Sprintf("%d/%s/warm=%t", count, backing, warm), func(b *testing.B) {
					benchmarkArtifactGeneratorOutputsSegmentCase(b, &count, &backing, &warm)
				},
				)
			}
		}
	}
}

func benchmarkArtifactGeneratorOutputsSegmentCase(b *testing.B, count *int, backing *string, warm *bool) {
	b.Helper()
	obj, doc, input := generatedWorkload(b, (*count))
	root := ""
	if (*backing) == "persistent" {
		root = b.TempDir()
	}
	owner, err := cache.New(b.Context(), root)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := owner.Close(); err != nil {
			b.Error(err)
		}
	})
	if *warm {
		reconcileWorkload(b, owner, &store.Child{Obj: obj, Doc: doc}, input)
	}
	input.opens.Store(0)
	input.bytes.Store(0)
	measureGeneratedOutputs(
		b,
		&generatedOutputMeasurement{backing: &backing, warm: &warm, obj: &obj, doc: &doc, input: &input, owner: &owner},
	)
}

type generatedOutputMeasurement struct {
	backing **string
	warm    **bool
	obj     **manifest.RawObject
	doc     *map[string]any
	input   **workloadFS
	owner   **cache.Cache
}

func measureGeneratedOutputs(b *testing.B, statementInput *generatedOutputMeasurement) {
	b.Helper()
	for b.Loop() {
		if *(*statementInput.warm) {
			reconcileWorkload(
				b,
				(*statementInput.owner),
				&store.Child{Obj: (*statementInput.obj), Doc: (*statementInput.doc)},
				(*statementInput.input),
			)
			continue
		}
		coldRoot := ""
		if (*(*statementInput.backing)) == "persistent" {
			coldRoot = b.TempDir()
		}
		fresh, err := cache.New(b.Context(), coldRoot)
		if err != nil {
			b.Fatal(err)
		}
		reconcileWorkload(
			b,
			fresh, &store.Child{Obj: (*statementInput.obj), Doc: (*statementInput.doc)}, (*statementInput.input),
		)
		if err := fresh.Close(); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64((*statementInput.input).opens.Load())/float64(b.N), "input-opens/op")
	b.ReportMetric(float64((*statementInput.input).bytes.Load())/float64(b.N), "input-bytes/op")
}
