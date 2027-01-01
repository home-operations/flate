package cache

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"io/fs"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/google/go-cmp/cmp"

	"github.com/home-operations/flate/internal/engine/tree"
	"github.com/home-operations/flate/internal/testutil/cachetest"
)

func compressedForTest(t *testing.T, files fstest.MapFS) []byte {
	t.Helper()
	var data bytes.Buffer
	gz := gzip.NewWriter(&data)
	w := tar.NewWriter(gz)
	{
		err := w.AddFS(files)
		assert.FatalIf(t, err != nil, "%v", err)
	}
	{
		err := w.Close()
		assert.FatalIf(t, err != nil, "%v", err)
	}
	{
		err := gz.Close()
		assert.FatalIf(t, err != nil, "%v", err)
	}
	return data.Bytes()
}

func TestEvaluate(t *testing.T) {
	t.Parallel()
	merged := manifesttest.YAML(map[string]any{
		"array": []string{"new"}, "folded": "kept", "map": "scalar", "nullable": nil, "retained": true,
	})
	archive := compressedForTest(
		t,
		fstest.MapFS{"member.yaml": {Data: []byte("inside"), Mode: 0o755}, "empty": {Mode: fs.ModeDir | 0o755}},
	)
	for _, tc := range []struct {
		name       string
		operations []Copy
		want       map[string]string
		modes      map[string]fs.FileMode
		invalid    bool
	}{
		{"file_rename", []Copy{{From: "app/file", To: "renamed"}}, map[string]string{"renamed": "file"}, nil, false},
		{"file_slash_target", []Copy{{From: "app/file", To: "out/"}}, map[string]string{"out/file": "file"}, nil, false},
		{"file_directory_target", []Copy{{From: "empty", To: "out"}, {From: "app/file", To: "out/empty"}}, map[string]string{"out/empty/file": "file"}, nil, false},
		{"directory_nesting", []Copy{{From: "app/", To: "app/"}}, map[string]string{"app/app/file": "file", "app/app/deep/nested": "nested"}, nil, false},
		{"ordinary_double_star", []Copy{{From: "app/**", To: "out"}}, map[string]string{"out/file": "file", "out/deep/nested": "nested"}, nil, false},
		{"ordinary_glob_coordinates", []Copy{{From: "app/*/nested", To: "out"}}, map[string]string{"out/app/deep/nested": "nested"}, nil, false},
		{"ordinary_double_star_not_recursive", []Copy{{From: "**/nested", To: "out"}}, nil, nil, true},
		{"exclude_root_coordinates", []Copy{{From: "app", To: ".", Exclude: []string{"app/deep"}}}, map[string]string{"app/file": "file"}, nil, false},
		{"exclude_prefix_coordinates", []Copy{{From: "app/**", To: "out", Exclude: []string{"deep/nested"}}}, map[string]string{"out/file": "file"}, nil, false},
		{"exclude_basename", []Copy{{From: "app", To: ".", Exclude: []string{"nested"}}}, map[string]string{"app/file": "file"}, nil, false},
		{"direct_excluded_succeeds_empty", []Copy{{From: "app/file", To: "file", Exclude: []string{"file"}}}, map[string]string{}, nil, false},
		{"all_glob_matches_excluded", []Copy{{From: "app/*", To: ".", Exclude: []string{"*"}}}, nil, nil, true},
		{"no_glob_matches", []Copy{{From: "absent*", To: "."}}, nil, nil, true},
		{"source_absolute", []Copy{{From: "/file", To: "file"}}, nil, nil, true},
		{"source_parent", []Copy{{From: "app/../file", To: "file"}}, nil, nil, true},
		{"source_backslash", []Copy{{From: `app\file`, To: "file"}}, nil, nil, true},
		{"destination_absolute", []Copy{{From: "app/file", To: "/file"}}, nil, nil, true},
		{"destination_parent", []Copy{{From: "app/file", To: "app/../file"}}, nil, nil, true},
		{"copy_rejects_link", []Copy{{From: "link", To: "link"}}, nil, nil, true},
		{"merge_new_destination_plain_copy", []Copy{{From: "invalid.yaml", To: "values.yaml", Mode: MergeYAML}}, map[string]string{"values.yaml": "[invalid"}, nil, false},
		{"merge_directory_plain_copy", []Copy{{From: "base.yaml", To: "merge/invalid.yaml"}, {From: "merge", To: ".", Mode: MergeYAML}}, map[string]string{"merge/invalid.yaml": "[invalid"}, nil, false},
		{"merge_selected_file", []Copy{{From: "base.yaml", To: "values.yaml"}, {From: "overlay.yaml", To: "values.yaml", Mode: MergeYAML}}, map[string]string{"values.yaml": merged}, map[string]fs.FileMode{"values.yaml": 0o755}, false},
		{"merge_invalid_existing", []Copy{{From: "invalid.yaml", To: "values.yaml"}, {From: "overlay.yaml", To: "values.yaml", Mode: MergeYAML}}, nil, nil, true},
		{"extract_recursive_and_case", []Copy{{From: "**/*.TGZ", To: "out", Mode: ExtractArchive}}, map[string]string{"out/member.yaml": "inside"}, map[string]fs.FileMode{"out/member.yaml": 0o755, "out/empty": fs.ModeDir | 0o755}, false},
		{"extract_tar_gz", []Copy{{From: "archive.tar.gz", To: "out", Mode: ExtractArchive}}, map[string]string{"out/member.yaml": "inside"}, nil, false},
		{"extract_preserves_existing_mode", []Copy{{From: "plain", To: "out/member.yaml"}, {From: "archive.TGZ", To: "out", Mode: ExtractArchive}}, map[string]string{"out/member.yaml": "inside"}, map[string]fs.FileMode{"out/member.yaml": 0o600}, false},
		{"extract_skips_nontars", []Copy{{From: "*", To: "out", Mode: ExtractArchive}}, map[string]string{"out/member.yaml": "inside"}, nil, false},
		{"extract_excludes_archives_only", []Copy{{From: "*.TGZ", To: "out", Mode: ExtractArchive, Exclude: []string{"member.yaml"}}}, map[string]string{"out/member.yaml": "inside"}, nil, false},
		{"extract_direct_nontar", []Copy{{From: "archive.txt", To: ".", Mode: ExtractArchive}}, nil, nil, true},
		{"extract_direct_directory", []Copy{{From: "app", To: ".", Mode: ExtractArchive}}, nil, nil, true},
		{"extract_only_nontar_glob", []Copy{{From: "app/*", To: ".", Mode: ExtractArchive}}, map[string]string{}, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testEvaluateCase(t, testEvaluateCaseInputs{archive: &archive, tc: &tc})
		},
		)
	}
}

func TestEvaluate_Canceled(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	e := composition{
		request: Composition{Inputs: []CompositionInput{{FS: fstest.MapFS{"file": {Data: []byte("file")}}}}},
	}
	{
		err := e.apply(
			ctx,
			tree.NewBuilder(nil),
			&Copy{From: "file", To: "file"},
		)
		assert.FatalIf(t, !errors.Is(
			err,
			context.Canceled,
		), "evaluate() = %v", err)
	}
}

func TestCopyFile_MergeReadsInputOnce(t *testing.T) {
	t.Parallel()
	input := &compositionObservedFS{FS: fstest.MapFS{
		"values": {Data: []byte(manifesttest.YAML(map[string]int{"a": 2}))},
	}}
	builder := tree.NewBuilder(nil)
	assert.NoError(t, builder.AddFile("values", []byte(manifesttest.YAML(map[string]int{"a": 1})), 0o600))
	job := composition{request: Composition{Inputs: []CompositionInput{{FS: input}}}}
	assert.NoError(t, job.apply(t.Context(), builder, &Copy{From: "values", To: "values", Mode: MergeYAML}))
	// fs.Stat opens the file once for its metadata.
	assert.Equal(t, input.opens.Load(), int64(2))
}

func TestCopyPlan_SealedDirectory(t *testing.T) {
	t.Parallel()
	lower := &compositionObservedFS{FS: fstest.MapFS{"dir/file": {Data: []byte("lower"), Mode: 0o640}}}
	source := tree.NewBuilder(lower)
	assert.NoError(t, source.AddFile("target", []byte("target"), 0o600))
	assert.NoError(t, source.AddSymlink("dir/alias", "../target"))
	sealed, err := source.Build()
	assert.NoError(t, err)
	lower.opens.Store(0)
	wrapped := struct{ *tree.Tree }{sealed}
	job := composition{request: Composition{Inputs: []CompositionInput{{FS: wrapped}}}}
	output := tree.NewBuilder(nil)
	assert.NoError(t, job.apply(t.Context(), output, &Copy{From: "dir", To: "."}))
	assert.Diff(t, compositionFiles(t, output), map[string]compositionFile{
		"dir":       {Mode: fs.ModeDir | 0o755},
		"dir/file":  {Data: "lower", Mode: 0o640},
		"dir/alias": {Data: "target", Mode: 0o600},
	})
	// The lower filesystem opens the directory once, then checks and reads the regular file.
	assert.Equal(t, lower.opens.Load(), int64(3))
}

func TestCopyFile_Canceled(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	input := &compositionObservedFS{
		FS: fstest.MapFS{
			"file": {
				Data: []byte(
					manifesttest.YAML(map[string]int{"a": 1}) + "---\n" + manifesttest.YAML(map[string]int{"a": 2}),
				),
			},
		},
	}
	builder := tree.NewBuilder(nil)
	{
		err := builder.AddFile("existing", []byte(manifesttest.YAML(map[string]int{"a": 0})), 0o600)
		assert.FatalIf(t, err != nil, "%v", err)
	}
	{
		plan := copyPlan{input: input}
		err := plan.copyFile(
			ctx,
			builder,
			&Copy{From: "file", To: "existing", Mode: MergeYAML},
			nil,
		)
		assert.FatalIf(t, !errors.Is(
			err,
			context.Canceled,
		), "copyFile() = %v", err)
	}
	assert.FatalIf(t, input.opens.Load() != 0, "%v", "canceled copy opened input")
	{
		data, err := fs.ReadFile(builder, "existing")
		assert.FatalIf(
			t,
			err != nil || string(data) != manifesttest.YAML(map[string]int{"a": 0}),
			"canceled merge changed destination: %q, %v",
			data,
			err,
		)
	}
	{
		_, err := loadYAML(ctx, strings.NewReader(""))
		assert.FatalIf(t, !errors.Is(err, context.Canceled), "loadYAML() = %v", err)
	}
}

type testEvaluateCaseInputs struct {
	archive *[]byte
	tc      *struct {
		name string

		operations []Copy
		want       map[string]string
		modes      map[string]fs.FileMode
		invalid    bool
	}
}

func testEvaluateCase(t *testing.T, testCaseInput testEvaluateCaseInputs) {
	t.Helper()

	base := manifesttest.YAML(map[string]any{
		"array": []string{"old"}, "map": map[string]string{"key": "value"}, "nullable": "present", "retained": true,
	})
	// Exercise YAML boolean coercion when merging a raw value with a typed stream.
	base = strings.Replace(base, "true", "yes", 1)
	overlay := manifesttest.YAML(map[string]any{"array": []string{"discarded"}, "folded": "kept"}) + "---\n" +
		manifesttest.YAML(map[string]any{"array": []string{"new"}, "map": "scalar", "nullable": nil})
	owner := cachetest.New(t, "", New)
	e := composition{
		owner:  owner,
		maxAge: Forever,
		request: Composition{Inputs: []CompositionInput{{FS: fstest.MapFS{
			"app/file": {
				Data: []byte("file"),
			},
			"app/deep/nested": {Data: []byte("nested")},
			"empty":           {Mode: fs.ModeDir | 0o755},
			"plain":           {Data: []byte("plain"), Mode: 0o600},
			"base.yaml": {
				Data: []byte(base),
				Mode: 0o755,
			},
			"overlay.yaml": {
				Data: []byte(
					overlay,
				),
			},
			"invalid.yaml":       {Data: []byte("[invalid")},
			"merge/invalid.yaml": {Data: []byte("[invalid")},
			"archive.TGZ": {
				Data: (*testCaseInput.archive),
			},
			"archive.tar.gz":   {Data: (*testCaseInput.archive)},
			"archive.txt":      {Data: (*testCaseInput.archive)},
			"deep/archive.TGZ": {Data: (*testCaseInput.archive)},
		}}}},
	}
	if testCaseInput.tc.name == "copy_rejects_link" {
		e.request.Inputs[0].FS.(fstest.MapFS)["link"] = &fstest.MapFile{Mode: fs.ModeSymlink}
	}
	builder := tree.NewBuilder(nil)
	var err error
	for _, op := range testCaseInput.tc.operations {
		if err = e.apply(t.Context(), builder, &op); err != nil {
			break
		}
	}
	assert.FatalIf(
		t,
		(err != nil) != testCaseInput.tc.invalid,
		"evaluate() = %v; invalid=%v",
		err,
		testCaseInput.tc.invalid,
	)
	if testCaseInput.tc.invalid {
		return
	}
	got := map[string]string{}
	{
		err := fs.WalkDir(builder, ".", func(name string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				return nil
			}
			data, err := fs.ReadFile(builder, name)
			got[name] = string(data)
			return err
		})
		assert.FatalIf(t, err != nil, "%v", err)
	}
	{
		diff := cmp.Diff(testCaseInput.tc.want, got)
		assert.FatalIf(t, diff != "", "%v", diff)
	}
	for name, mode := range testCaseInput.tc.modes {
		info, err := fs.Stat(builder, name)
		assert.FatalIf(
			t,
			err != nil || info.Mode() != mode,
			"%s mode = %v, %v; want %v",
			name,
			info,
			err,
			mode,
		)
	}
}

type compositionObservedFS struct {
	fs.FS

	opens atomic.Int64
}

func (f *compositionObservedFS) Open(name string) (fs.File, error) {
	f.opens.Add(1)
	return f.FS.Open(name)
}

func BenchmarkComposition_Tree(b *testing.B) {
	source := tree.NewBuilder(nil)
	data := bytes.Repeat([]byte("x"), 1024)
	for i := range 256 {
		assert.NoError(b, source.AddFile("app/"+strconv.Itoa(i), data, 0o644))
	}
	input, err := source.Build()
	assert.NoError(b, err)
	job := composition{request: Composition{
		Inputs: []CompositionInput{{FS: input}},
		Copies: []Copy{{From: "app", To: "."}},
	}}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := job.produce(b.Context(), ProducerInput{Writer: io.Discard}); err != nil {
			b.Fatal(err)
		}
	}
}

func TestCompose_StagedCopy(t *testing.T) {
	t.Parallel()
	e := composition{request: Composition{Inputs: []CompositionInput{{FS: fstest.MapFS{
		"common/empty":       {Mode: fs.ModeDir | 0o755},
		"common/nested/file": {Data: []byte("shared"), Mode: 0o640},
	}}}}}
	op := Copy{From: "common/**", To: "out/", Staged: &StagedCopy{}}
	conflict := func() {
		t.Helper()
		builder := tree.NewBuilder(nil)
		assert.NoError(t, builder.AddDirectory("out/nested/file"))
		err := e.apply(t.Context(), builder, &op)
		assert.FatalIf(t, !errors.Is(err, tree.ErrConflict), "expected directory conflict, got %v", err)
		assert.Equal(t, err.Error(), "walkdir: addfile out/nested/file: file/directory conflict")
	}
	conflict()
	for _, local := range []string{"first", "second"} {
		builder := tree.NewBuilder(nil)
		assert.NoError(t, builder.AddFile("out/nested/local", []byte(local), 0o644))
		assert.NoError(t, builder.AddFile("out/nested/file", []byte("old"), 0o644))
		assert.NoError(t, e.apply(t.Context(), builder, &op))
		assert.Diff(t, compositionFiles(t, builder), map[string]compositionFile{
			"out":              {Mode: fs.ModeDir | 0o755},
			"out/empty":        {Mode: fs.ModeDir | 0o755},
			"out/nested":       {Mode: fs.ModeDir | 0o755},
			"out/nested/file":  {Data: "shared", Mode: 0o640},
			"out/nested/local": {Data: local, Mode: 0o644},
		})
	}
	conflict()
	op.Exclude = []string{"nested"}
	filtered := tree.NewBuilder(nil)
	assert.NoError(t, e.apply(t.Context(), filtered, &op))
	assert.Diff(t, compositionFiles(t, filtered), map[string]compositionFile{
		"out":       {Mode: fs.ModeDir | 0o755},
		"out/empty": {Mode: fs.ModeDir | 0o755},
	})
	optional := Copy{From: "missing/**", To: "out/", Optional: true, Staged: &StagedCopy{}}
	assert.NoError(t, e.apply(t.Context(), tree.NewBuilder(nil), &optional))
	optional.Optional = false
	err := e.apply(t.Context(), tree.NewBuilder(nil), &optional)
	assert.FatalIf(t, err == nil, "required copy accepted empty optional matches")
}
