package loader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/go-git/go-git/v6/plumbing"

	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestParseFile_ResultOwnership(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		cached  bool
		header  bool
		invalid bool
	}{
		{name: "Uncached"},
		{name: "CachedMissAndHit", cached: true},
		{name: "CachedDocumentFields", cached: true, header: true},
		{name: "UncachedPartialError", invalid: true},
		{name: "CachedPartialError", cached: true, invalid: true},
		{name: "CachedDocumentFieldsOnError", cached: true, header: true, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testParseFileResultOwnershipCase(t, &tc)
		},
		)
	}
}

func TestParseFile_NoTrackedObjects(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		body    string
		wantNil bool
	}{
		{name: "Empty", wantNil: true},
		{name: "RawOnly", body: manifesttest.Manifests(&metav1.PartialObjectMetadata{APIVersion: "example.io/v1", Kind: "Example", Name: "raw"})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			root := t.TempDir()
			testutil.WriteFile(t, root, "objects.yaml", tc.body)
			reader := readerForTest(root)
			path := filepath.Join(root, "objects.yaml")
			for range 2 {
				objects, err := reader.parseFile(t.Context(), path, manifest.ParseDocOptions{})
				assert.NoError(t, err)
				assert.Equal(t, len(objects), 0)
				assert.Equal(t, objects == nil, tc.wantNil)
			}
		})
	}
}

func TestParseFile_CompletedEmptyAndFailure(t *testing.T) {
	t.Parallel()
	for _, body := range []string{"", "key: first\nkey: duplicate\n"} {
		name := "empty"
		if body != "" {
			name = "failed"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			file := filepath.Join(root, "input.yaml")
			testutil.WriteFile(t, root, "input.yaml", body)
			reader := readerForTest(root)
			objects, err := reader.parseFile(t.Context(), file, manifest.ParseDocOptions{})
			assert.NoError(t, err)
			assert.Equal(t, len(objects), 0)
			before := reader.cache[file].objects
			assert.FatalIf(t, before == nil, "%s", "completed read was not retained")
			assert.NoError(t, os.Remove(file))
			objects, err = reader.parseFile(t.Context(), file, manifest.ParseDocOptions{})
			assert.NoError(t, err)
			assert.Equal(t, len(objects), 0)
			after := reader.cache[file].objects
			assert.Equal(t, len(after), len(before))
			assert.FatalIf(t, name == "failed" &&
				(len(after) != 1 || after[0].outcome.Ordinal != 0 || !errors.Is(after[0].outcome.Err, before[0].outcome.Err)), "failure replaced: %+v", after)
		})
	}
}

func TestParseFile_ReadFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		stream bool
		cause  error
	}{
		{name: "missing", cause: fs.ErrNotExist},
		{name: "permission", cause: fs.ErrPermission},
		{name: "stream", stream: true, cause: io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			file := filepath.Join(root, "input.yaml")
			input := &failingInputFS{
				FS: fstest.MapFS{
					"input.yaml": {
						Data: []byte(
							manifesttest.YAML(
								manifesttest.ConfigMap("", "prefix", nil),
							) + "---\npartial: [" + strings.Repeat(
								" ",
								1024,
							),
						),
					},
				},
				cause:  tc.cause,
				stream: tc.stream,
			}
			reader := readerForTest(root)
			reader.views[root] = input
			objects, err := reader.fileObjects(t.Context(), file, manifest.ParseDocOptions{})
			assert.NoError(t, err)
			want := 1
			if tc.stream {
				want++
				assert.Equal(t, objects[0].Obj.Named().Name, "prefix")
			}
			assert.Equal(t, len(objects), want)
			failure := objects[len(objects)-1]
			assert.FatalIf(t, failure.Obj != nil || failure.Doc != nil || failure.outcome.Document != nil ||
				failure.outcome.Ordinal != want-1 ||
				!errors.Is(failure.outcome.Err, tc.cause) ||
				!errors.Is(failure.outcome.Err, manifest.ErrInput) ||
				!errors.Is(failure.outcome.Err, manifest.ErrFlux), "invalid retained failure: %+v", failure)
			again, err := reader.fileObjects(t.Context(), file, manifest.ParseDocOptions{})
			assert.NoError(t, err)
			assert.Equal(t, len(again), want)
			assert.Equal(t, again[len(again)-1].outcome.Err, failure.outcome.Err)
			assert.Equal(t, input.opens, 1)
		})
	}
}

func TestDocumentReader_ObservationReadResults(t *testing.T) {
	t.Parallel()
	cause := errors.New("later read failed")
	wrappedEOF := fmt.Errorf("unexpected EOF: %w", io.EOF)
	for _, tc := range []struct {
		name    string
		readErr error
		cancel  bool
		wantErr error
	}{
		{name: "exact EOF", readErr: io.EOF},
		{name: "later error", readErr: cause, wantErr: cause},
		{name: "wrapped EOF", readErr: wrappedEOF, wantErr: wrappedEOF},
		{name: "later cancellation", cancel: true, wantErr: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			reads := 0
			reader := inputReadFunc(func(p []byte) (int, error) {
				reads++
				if reads == 1 {
					return copy(p, "\x00invalid\n"), nil
				}
				if tc.cancel {
					cancel()
				}
				return 0, tc.readErr
			})
			var objects []parsedObject
			observation, err := new(documentReader).prepareStream(ctx, reader, manifest.ParseDocOptions{},
				func(object parsedObject) { objects = append(objects, object) })
			assert.Equal(t, reads, 2)
			assert.Equal(t, observation.Complete, false)
			assert.Equal(t, len(observation.Objects), 0)
			if tc.cancel {
				assert.Equal(t, errors.Is(err, context.Canceled), true)
				assert.Equal(t, len(objects), 0)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, len(objects), 1)
			if tc.wantErr == nil {
				assert.NoError(t, observation.err)
			} else {
				assert.Equal(t, errors.Is(observation.err, tc.wantErr), true)
				assert.Equal(t, errors.Is(observation.err, manifest.ErrInput), true)
				assert.Equal(t, errors.Is(observation.err, manifest.ErrFlux), true)
			}
		})
	}
}

func TestParseFile_RunFailures(t *testing.T) {
	t.Parallel()
	for _, cause := range []error{fmt.Errorf("wrapped: %w", context.Canceled), fmt.Errorf("wrapped: %w", context.DeadlineExceeded), errSourceUnavailable} {
		t.Run(cause.Error(), func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			file := filepath.Join(root, "input.yaml")
			input := &failingInputFS{cause: cause}
			reader := readerForTest(root)
			reader.views[root] = input
			for range 2 {
				objects, err := reader.fileObjects(t.Context(), file, manifest.ParseDocOptions{})
				assert.FatalIf(
					t,
					objects != nil || !errors.Is(err, cause) || reader.cache[file].objects != nil,
					"run failure cached: objects=%v err=%v",
					objects,
					err,
				)
			}
			assert.Equal(t, input.opens, 2)
		})
	}
}

func TestParseFile_OpenRegularRejection(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	input, _, err := gittree.New(
		t.Context(),
		nil,
		plumbing.ZeroHash,
		gittree.ViewOptions{Mode: gittree.Source, Current: fstest.MapFS{
			"pipe.yaml": {Mode: fs.ModeNamedPipe | 0o600},
		}},
	)
	assert.NoError(t, err)
	reader := readerForTest(root)
	reader.views[root], reader.regular = input, true
	objects, err := reader.fileObjects(t.Context(), filepath.Join(root, "pipe.yaml"), manifest.ParseDocOptions{})
	assert.NoError(t, err)
	assert.FatalIf(t, len(objects) != 1 || objects[0].Obj != nil || objects[0].Doc != nil ||
		!errors.Is(objects[0].outcome.Err, fs.ErrNotExist), "OpenRegular rejection not retained: %+v", objects)
}

type failingInputFS struct {
	fs.FS

	cause  error
	stream bool
	opens  int
}

func (f *failingInputFS) Open(name string) (fs.File, error) {
	f.opens++
	if !f.stream {
		return nil, &fs.PathError{Op: "open", Path: name, Err: f.cause}
	}
	file, err := f.FS.Open(name)
	if err != nil {
		return nil, err
	}
	return failingInputFile{File: file, cause: f.cause}, nil
}

type failingInputFile struct {
	fs.File

	cause error
}

func (f failingInputFile) Read(p []byte) (int, error) {
	n, err := f.File.Read(p)
	if errors.Is(err, io.EOF) {
		return n, f.cause
	}
	return n, err
}

func testParseFileResultOwnershipCase(t *testing.T, testCaseInput *struct {
	name    string
	cached  bool
	header  bool
	invalid bool
},
) {
	t.Helper()

	root := t.TempDir()
	path := filepath.Join(root, "objects.yaml")
	externalSecret := &unstructured.Unstructured{
		Object: manifesttest.Document(
			&metav1.PartialObjectMetadata{
				APIVersion: "external-secrets.io/v1",
				Kind:       "ExternalSecret",
				Name:       "producer",
				Namespace:  "apps",
			},
		),
	}
	externalSecret.Object["spec"] = map[string]any{"target": map[string]any{"name": "generated"}}
	body := manifesttest.Manifests(manifesttest.ConfigMap("apps", "first", nil), externalSecret) + "---\n"
	if testCaseInput.invalid {
		body += manifesttest.YAML(
			&sourcev1.GitRepository{
				Kind:       sourcev1.GitRepositoryKind,
				APIVersion: sourcev1.GroupVersion.Group + "/",
				Name:       "invalid",
				Namespace:  "apps",
			},
		) + "---\n"
	} else {
		body += manifesttest.Manifests(
			manifesttest.ConfigMap("apps", "${APP}", nil),
			manifesttest.ConfigMap("${NAMESPACE}", "template-namespace", nil),
			&sourcev1.GitRepository{Namespace: "apps"},
		) + "---\n"
	}
	body += manifesttest.YAML(manifesttest.ConfigMap("apps", "last", nil))
	testutil.WriteFile(t, root, "objects.yaml", body)
	r := readerForTest(root)
	if !testCaseInput.cached {
		r.cache = nil
	}
	var header document
	if testCaseInput.header {
		header = document{body: &types.Kustomization{Namespace: "retained"}, file: "header.yaml", loaded: true}
		r.cache[path] = header
	}
	want := []string{"first", "last"}
	assertNames := func(objects []store.Child, names []string) {
		t.Helper()
		got := make([]string, 0, len(objects))
		for i := range objects {
			child := &objects[i]
			obj := child.Obj
			assert.FatalIf(t, obj == nil, "%s", "nil object in parse result")
			got = append(got, obj.Named().Name)
		}
		assert.Diff(t, got, names)
	}
	testParseFileResultOwnershipCaseCompletion(
		t,
		&testParseFileResultOwnershipCaseCompletionState{
			testCaseInput: &testCaseInput,
			path:          &path,
			r:             &r,
			header:        &header,
			want:          &want,
			assertNames:   &assertNames,
		},
	)
}

type testParseFileResultOwnershipCaseCompletionState struct {
	testCaseInput **struct {
		name    string
		cached  bool
		header  bool
		invalid bool
	}
	path        *string
	r           *documentReader
	header      *document
	want        *[]string
	assertNames *func(objects []store.Child, names []string)
}

func testParseFileResultOwnershipCaseCompletion(t *testing.T, scope *testParseFileResultOwnershipCaseCompletionState) {
	t.Helper()
	first, err := scope.r.parseFile(t.Context(), (*scope.path), manifest.ParseDocOptions{})
	(*scope.assertNames)(first, (*scope.want))
	assert.NoError(t, err)
	slices.Reverse(first)
	first[0] = store.Child{}
	second, err := scope.r.parseFile(t.Context(), (*scope.path), manifest.ParseDocOptions{})
	assert.NoError(t, err)
	(*scope.assertNames)(second, (*scope.want))
	slices.Reverse(second)
	second[0] = store.Child{}
	third, err := scope.r.parseFile(t.Context(), (*scope.path), manifest.ParseDocOptions{})
	assert.NoError(t, err)
	(*scope.assertNames)(third, (*scope.want))
	if (*scope.testCaseInput).cached {
		cached := scope.r.cache[(*scope.path)]
		var children []store.Child
		for i := range cached.objects {
			child := cached.objects[i]
			if child.outcome.Err == nil {
				children = append(children, child.Child)
			}
		}
		(*scope.assertNames)(children, []string{"first", "producer", "last"})
		var failure error
		for i := range cached.objects {
			child := cached.objects[i]
			if child.outcome.Err != nil {
				failure = child.outcome.Err
				assert.FatalIf(t, child.Obj != nil, "%s", "failed document retained an object")
			}
		}
		assert.FatalIf(
			t,
			!errors.Is(failure, manifest.ErrInput) || !errors.Is(failure, manifest.ErrFlux),
			"retained failure = %v",
			failure,
		)
		if (*scope.testCaseInput).invalid {
			invalid, ok := errors.AsType[*field.Error](failure)
			assert.FatalIf(t, !ok || invalid.Field != "apiVersion", "retained API error = %v", failure)
		}

		if _, ok := cached.objects[1].Obj.(*manifest.RawObject); !ok {
			t.Errorf("cached producer = %T, want raw object", cached.objects[1])
		}
		assert.FatalIf(t, cached.objects[0].Doc == nil || cached.objects[1].Doc != nil ||
			cached.objects[len(cached.objects)-1].Doc == nil, "%s", "only tracked objects should retain authoritative documents")
		targets := manifest.ProducerTargets(cached.objects[1].Obj)
		assert.FatalIf(
			t,
			len(targets) != 1 || targets[0].Name != "generated",
			"released raw document corrupted producer spec: %v",
			targets,
		)
		assert.Equal(t, cached.body, scope.header.body)
		assert.Equal(t, cached.file, scope.header.file)
		assert.Equal(t, cached.loaded, scope.header.loaded)
	}
}

type inputReadFunc func([]byte) (int, error)

func (r inputReadFunc) Read(p []byte) (int, error) { return r(p) }
