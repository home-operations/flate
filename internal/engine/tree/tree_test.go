package tree_test

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/home-operations/flate/internal/engine/tree"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
)

var (
	_ fs.ReadFileFS = (*tree.Tree)(nil)
	_ fs.ReadDirFS  = (*tree.Tree)(nil)
	_ fs.StatFS     = (*tree.Tree)(nil)
	_ fs.ReadLinkFS = (*tree.Tree)(nil)
)

func must(tb testing.TB, err error) {
	tb.Helper()
	if err != nil {
		tb.Fatal(err)
	}
}

func build(tb testing.TB, b *tree.Builder) *tree.Tree {
	tb.Helper()
	tr, err := b.Build()
	must(tb, err)
	return tr
}

func fixture(tb testing.TB) *tree.Tree {
	tb.Helper()
	b := tree.NewBuilder(nil)
	must(tb, b.Mount("empty", fstest.MapFS{".": {Mode: fs.ModeDir | 0o750}}))
	must(tb, b.AddFile("dir/a +@日本.yaml", []byte("alpha"), 0o640))
	must(tb, b.AddFile("dir/z.yaml", []byte("zulu"), 0o755))
	must(tb, b.AddSymlink("alias", "dir/a +@日本.yaml"))
	return build(tb, b)
}

func TestTree_FSContract(t *testing.T) {
	t.Parallel()
	tr := fixture(t)
	must(t, fstest.TestFS(tr, "empty", "dir/a +@日本.yaml", "dir/z.yaml", "alias"))
	info, err := tr.Stat("dir/z.yaml")
	must(t, err)
	assert.Equal(t, info.Mode(), fs.FileMode(0o755))
	assert.Equal(t, info.Size(), int64(4))
	must(t, fstest.TestFS(build(t, tree.NewBuilder(nil))))
}

//nolint:paralleltest // The test calls a helper that changes process-global state.
//nolint:paralleltest // This test changes process-global state.
func TestTree_PlainPathsDoNotAllocateMetadata(t *testing.T) {
	b := tree.NewBuilder(nil)
	must(t, b.AddFile("dir/real.yaml", []byte("x"), 0o644))
	must(t, b.AddSymlink("alias", "dir/real.yaml"))
	tr := build(t, b)
	mounted := tree.NewBuilder(nil)
	must(t, mounted.Mount(".", fstest.MapFS{".": {Mode: fs.ModeDir | 0o755}}))
	root := build(t, mounted)
	for name, run := range map[string]func(){
		"stat-file":         func() { _, _ = tr.Stat("dir/real.yaml") },
		"stat-dir":          func() { _, _ = tr.Stat("dir") },
		"stat-root":         func() { _, _ = tr.Stat(".") },
		"stat-mounted-root": func() { _, _ = root.Stat(".") },
		"lstat-link":        func() { _, _ = tr.Lstat("alias") },
		"readlink":          func() { _, _ = tr.ReadLink("alias") },
	} {
		t.Run(name, func(t *testing.T) { assert.Equal(t, testing.AllocsPerRun(100, run), 0.0) })
	}
}

func TestTree_OpenIndependentHandles(t *testing.T) {
	t.Parallel()
	tr := fixture(t)
	a, err := tr.Open("alias")
	must(t, err)
	defer a.Close()
	b, err := tr.Open("alias")
	must(t, err)
	defer b.Close()
	buf := make([]byte, 2)
	_, err = a.Read(buf)
	must(t, err)
	assert.Equal(t, string(buf), "al")
	var rest strings.Builder
	n, err := io.Copy(&rest, a)
	must(t, err)
	assert.Equal(t, n, int64(3))
	assert.Equal(t, rest.String(), "pha")
	n, err = io.Copy(&rest, a)
	must(t, err)
	assert.Equal(t, n, int64(0))
	data, err := io.ReadAll(b)
	must(t, err)
	assert.Equal(t, string(data), "alpha")
	info, err := a.Stat()
	must(t, err)
	want, err := tr.Stat("alias")
	must(t, err)
	assert.Equal(t, info.Name(), want.Name())
	assert.Equal(t, info.Mode(), want.Mode())
	must(t, a.Close())
	_, err = a.Read(buf)
	assert.Equal(t, errors.Is(err, fs.ErrClosed), true)
	_, err = io.Copy(io.Discard, a)
	assert.Equal(t, errors.Is(err, fs.ErrClosed), true)
	_, err = a.Stat()
	assert.Equal(t, errors.Is(err, fs.ErrClosed), true)
}

func TestTree_DirectoryHandle(t *testing.T) {
	t.Parallel()
	tr := fixture(t)
	f, err := tr.Open("dir")
	must(t, err)
	defer f.Close()
	d := f.(fs.ReadDirFile)
	entries, err := d.ReadDir(1)
	must(t, err)
	assert.Equal(t, entries[0].Name(), "a +@日本.yaml")
	entries[0] = nil
	entries, err = d.ReadDir(2)
	must(t, err)
	assert.Equal(t, len(entries), 1)
	assert.Equal(t, entries[0].Name(), "z.yaml")
	_, err = d.ReadDir(1)
	assert.Equal(t, err, io.EOF)
	entries, err = d.ReadDir(-1)
	must(t, err)
	assert.Equal(t, len(entries), 0)
	_, err = f.Read(make([]byte, 1))
	assert.Equal(t, errors.Is(err, fs.ErrInvalid), true)
	_, err = io.Copy(io.Discard, f)
	assert.Equal(t, errors.Is(err, fs.ErrInvalid), true)
	must(t, f.Close())
	_, err = d.ReadDir(1)
	assert.Equal(t, errors.Is(err, fs.ErrClosed), true)
}

func TestTree_MethodErrors(t *testing.T) {
	t.Parallel()
	tr := fixture(t)
	methods := []struct {
		name string
		call func(string) error
	}{
		{name: "open", call: func(p string) error {
			f, err := tr.Open(p)
			if err == nil {
				f.Close()
			}
			return err
		}},
		{name: "readfile", call: func(p string) error { _, err := tr.ReadFile(p); return err }},
		{name: "readdir", call: func(p string) error { _, err := tr.ReadDir(p); return err }},
		{name: "stat", call: func(p string) error { _, err := tr.Stat(p); return err }},
		{name: "lstat", call: func(p string) error { _, err := tr.Lstat(p); return err }},
		{name: "readlink", call: func(p string) error { _, err := tr.ReadLink(p); return err }},
	}
	for _, method := range methods {
		t.Run(method.name, func(t *testing.T) {
			t.Parallel()
			for _, p := range []string{"", "/dir", "../dir", "dir/../empty", "dir//z.yaml", "dir/", "dir/\x00"} {
				t.Run(fmt.Sprintf("%q", p), func(t *testing.T) {
					t.Parallel()
					err := method.call(p)
					assert.Equal(t, errors.Is(err, fs.ErrInvalid), true)
					pe, ok := errors.AsType[*fs.PathError](err)
					assert.FatalIf(t, !ok, "expected PathError, got %v", err)
					assert.Equal(t, pe.Path, p)
				})
			}
			assert.Equal(t, errors.Is(method.call("missing"), fs.ErrNotExist), true)
		})
	}
	_, err := tr.ReadFile("dir")
	assert.Equal(t, errors.Is(err, fs.ErrInvalid), true)
	_, err = tr.ReadDir("dir/z.yaml")
	assert.Equal(t, errors.Is(err, fs.ErrInvalid), true)
	_, err = tr.ReadLink("dir/z.yaml")
	assert.Equal(t, errors.Is(err, fs.ErrInvalid), true)
}

func TestTree_SymlinkContract(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(t, root, "file", "root")
	absoluteTarget := filepath.ToSlash(filepath.Join(root, "file"))
	absoluteTarget = strings.TrimPrefix(absoluteTarget, filepath.ToSlash(filepath.VolumeName(root)))
	b := tree.NewBuilder(nil)
	must(t, b.AddFile("file", []byte("root"), 0o600))
	must(t, b.AddFile("d/file", []byte("parent"), 0o600))
	must(t, b.AddFile("d/sub/file", []byte("child"), 0o600))
	links := []struct{ name, target string }{
		{name: "alias", target: "d/sub"},
		{name: "d/sub/up", target: "../file"},
		{name: "dangling", target: "missing"},
		{name: "empty-target", target: ""},
		{name: "loop", target: "loop"},
		{name: "escape", target: "../file"},
		{name: "absolute-absent", target: "/absent-target"},
		{name: "absolute-in-root", target: absoluteTarget},
		{name: "root-link", target: "."},
		{name: "pair-a", target: "pair-b"},
		{name: "pair-b", target: "pair-a"},
	}
	for _, link := range links {
		must(t, b.AddSymlink(link.name, link.target))
	}
	for i := range 9 {
		target := "file"
		if i < 8 {
			target = fmt.Sprintf("chain-%d", i+1)
		}
		must(t, b.AddSymlink(fmt.Sprintf("chain-%d", i), target))
	}
	tr := build(t, b)
	cases := []struct {
		name string
		want string
		err  error
	}{
		{name: "chain-1", want: "root"},
		{name: "chain-0", err: tree.ErrLoop},
		{name: "dangling", err: fs.ErrNotExist},
		{name: "empty-target", err: fs.ErrNotExist},
		{name: "loop", err: tree.ErrLoop},
		{name: "pair-a", err: tree.ErrLoop},
		{name: "escape", err: tree.ErrEscape},
		{name: "absolute-absent", err: tree.ErrEscape},
		{name: "absolute-in-root", err: tree.ErrEscape},
		{name: "alias/up", want: "parent"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testTreeSymlinkContractCase(t, &testTreeSymlinkContractCaseInputs{tr: &tr, tc: &tc})
		},
		)
	}
	p, err := tr.Resolve("alias/../file")
	must(t, err)
	assert.Equal(t, p, "d/file")
	p, err = tr.Resolve("root-link/d/./sub/../file")
	must(t, err)
	assert.Equal(t, p, "d/file")
	_, err = tr.Resolve("file/../d/file")
	assert.Equal(t, errors.Is(err, fs.ErrInvalid), true)
	_, err = tr.Resolve("alias/../../../file")
	assert.Equal(t, errors.Is(err, tree.ErrEscape), true)
	info, err := tr.Stat("root-link")
	must(t, err)
	assert.Equal(t, info.IsDir(), true)
	info, err = tr.Lstat("alias/up")
	must(t, err)
	assert.Equal(t, info.Mode().Type(), fs.ModeSymlink)
	target, err := tr.ReadLink("alias/up")
	must(t, err)
	assert.Equal(t, target, "../file")
	for _, link := range links {
		info, err := tr.Lstat(link.name)
		must(t, err)
		assert.Equal(t, info.Mode().Type(), fs.ModeSymlink)
		target, err := tr.ReadLink(link.name)
		must(t, err)
		assert.Equal(t, target, link.target)
	}
}

func TestTree_WalkRawLinkRoot(t *testing.T) {
	t.Parallel()
	b := tree.NewBuilder(nil)
	must(t, b.AddFile("dir/file", []byte("data"), 0o600))
	must(t, b.AddSymlink("alias", "dir"))
	tr := build(t, b)
	var raw, followed []string
	must(t, tr.WalkRaw("alias", func(p string, _ fs.DirEntry, err error) error {
		raw = append(raw, p)
		return err
	}))
	must(t, fs.WalkDir(tr, "alias", func(p string, _ fs.DirEntry, err error) error {
		followed = append(followed, p)
		return err
	}))
	assert.Diff(t, raw, []string{"alias"})
	assert.Diff(t, followed, []string{"alias", "alias/file"})
}

func TestTree_ConcurrentReaders(t *testing.T) {
	t.Parallel()
	for _, workers := range []int{2, 4} {
		t.Run(strconv.Itoa(workers), func(t *testing.T) {
			t.Parallel()
			testTreeConcurrentReadersCase(t, &workers)
		},
		)
	}
}

func TestTree_ReturnedSlicesAreCallerOwned(t *testing.T) {
	t.Parallel()
	for _, workers := range []int{2, 4} {
		t.Run(strconv.Itoa(workers), func(t *testing.T) {
			t.Parallel()
			testTreeReturnedSlicesAreCallerOwnedCase(
				t,
				&workers,
			)
		},
		)
	}
}

func TestTree_ResolveRejectsAbsoluteEmptyAndNUL(t *testing.T) {
	t.Parallel()
	tr := fixture(t)
	for name, want := range map[string]error{
		"/dir": tree.ErrEscape, "/": tree.ErrEscape, "": fs.ErrInvalid, "dir/\x00": fs.ErrInvalid,
	} {
		t.Run(fmt.Sprintf("%q", name), func(t *testing.T) {
			t.Parallel()
			_, err := tr.Resolve(name)
			assert.Equal(t, errors.Is(err, want), true)
		})
	}
}

func TestTree_SymlinkToParent(t *testing.T) {
	t.Parallel()
	b := tree.NewBuilder(nil)
	must(t, b.AddFile("file", []byte("root"), 0o600))
	must(t, b.AddFile("d/sub/leaf", []byte("leaf"), 0o600))
	must(t, b.AddSymlink("d/up", ".."))
	must(t, b.AddSymlink("d/sub/up2", "../.."))
	must(t, b.AddSymlink("d/self", "sub/.."))
	tr := build(t, b)
	for link, want := range map[string]string{"d/up": ".", "d/sub/up2": ".", "d/self": "d"} {
		p, err := tr.Resolve(link)
		must(t, err)
		assert.Equal(t, p, want)
		info, err := tr.Stat(link)
		must(t, err)
		assert.Equal(t, info.IsDir(), true)
		want, err := tr.Stat(want)
		must(t, err)
		entries, err := tr.ReadDir(link)
		must(t, err)
		wantEntries, err := tr.ReadDir(p)
		must(t, err)
		assert.Equal(t, len(entries), len(wantEntries))
		assert.Equal(t, info.Mode(), want.Mode())
	}
	data, err := tr.ReadFile("d/up/file")
	must(t, err)
	assert.Equal(t, string(data), "root")
}

func TestTree_WalkRawMatchesWalkDirSkips(t *testing.T) {
	t.Parallel()
	ref := fstest.MapFS{
		"a/f1": &fstest.MapFile{Data: []byte("1")}, "a/f2": &fstest.MapFile{Data: []byte("2")},
		"a/f3": &fstest.MapFile{Data: []byte("3")}, "b/g1": &fstest.MapFile{Data: []byte("4")},
		"b/g2": &fstest.MapFile{Data: []byte("5")}, "c": &fstest.MapFile{Data: []byte("6")},
	}
	b := tree.NewBuilder(nil)
	for name, f := range ref {
		must(t, b.AddFile(name, f.Data, 0o644))
	}
	tr := build(t, b)
	stop := errors.New("stop")
	for name, trigger := range map[string]struct {
		at  string
		ret error
	}{
		"skipdir-on-file": {at: "a/f1", ret: fs.SkipDir},
		"skipdir-on-dir":  {at: "b", ret: fs.SkipDir},
		"skipall-on-file": {at: "a/f2", ret: fs.SkipAll},
		"skipall-on-dir":  {at: "b", ret: fs.SkipAll},
		"error":           {at: "b/g1", ret: stop},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			walk := func(w func(fs.WalkDirFunc) error) ([]string, error) {
				var visited []string
				err := w(func(p string, _ fs.DirEntry, err error) error {
					visited = append(visited, p)
					if p == trigger.at {
						return trigger.ret
					}
					return err
				})
				return visited, err
			}
			want, wantErr := walk(func(fn fs.WalkDirFunc) error { return fs.WalkDir(ref, ".", fn) })
			got, gotErr := walk(func(fn fs.WalkDirFunc) error { return tr.WalkRaw(".", fn) })
			assert.Diff(t, got, want)
			assert.Equal(t, gotErr, wantErr)
		})
	}
}

func TestTree_StatNamesFollowedLinks(t *testing.T) {
	t.Parallel()
	b := tree.NewBuilder(nil)
	must(t, b.AddFile("dir/real.yaml", []byte("x"), 0o644))
	links := map[string]string{
		"alias": "dir/real.yaml", "dalias": "dir", "dir/nested-alias": "real.yaml", "root-link": ".",
	}
	ref := fstest.MapFS{
		".":             &fstest.MapFile{Mode: fs.ModeDir | 0o755},
		"dir":           &fstest.MapFile{Mode: fs.ModeDir | 0o755},
		"dir/real.yaml": &fstest.MapFile{Data: []byte("x"), Mode: 0o644},
	}
	for name, target := range links {
		must(t, b.AddSymlink(name, target))
		ref[name] = &fstest.MapFile{Data: []byte(target), Mode: fs.ModeSymlink | 0o777}
	}
	tr := build(t, b)
	for name := range links {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			want, err := fs.Stat(ref, name)
			must(t, err)
			assert.Equal(t, want.Name(), path.Base(name))
			info, err := fs.Stat(tr, name)
			must(t, err)
			assert.Equal(t, info.Name(), want.Name())
			assert.Equal(t, info.Mode(), want.Mode())
			assert.Equal(t, info.Size(), want.Size())
			f, err := tr.Open(name)
			must(t, err)
			defer f.Close()
			info, err = f.Stat()
			must(t, err)
			assert.Equal(t, info.Name(), want.Name())
			assert.Equal(t, info.Mode(), want.Mode())
			var root string
			must(t, fs.WalkDir(tr, name, func(p string, d fs.DirEntry, err error) error {
				if p == name && err == nil {
					root = d.Name()
					entryInfo, infoErr := d.Info()
					must(t, infoErr)
					assert.Equal(t, entryInfo.Name(), want.Name())
				}
				return err
			}))
			assert.Equal(t, root, want.Name())
		})
	}
	for _, name := range []string{".", "dir", "dir/real.yaml"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			info, err := tr.Stat(name)
			must(t, err)
			assert.Equal(t, info.Name(), path.Base(name))
		})
	}
}

type testTreeSymlinkContractCaseInputs struct {
	tr **tree.Tree
	tc *struct {
		name string
		want string
		err  error
	}
}

func testTreeSymlinkContractCase(t *testing.T, testCaseInput *testTreeSymlinkContractCaseInputs) {
	t.Helper()

	data, err := (*testCaseInput.tr).ReadFile(testCaseInput.tc.name)
	if testCaseInput.tc.err == nil {
		must(t, err)
		assert.Equal(t, string(data), testCaseInput.tc.want)
		return
	}
	assert.Equal(t, errors.Is(err, testCaseInput.tc.err), true)
	_, err = (*testCaseInput.tr).Open(testCaseInput.tc.name)
	assert.Equal(t, errors.Is(err, testCaseInput.tc.err), true)
	_, err = (*testCaseInput.tr).Stat(testCaseInput.tc.name)
	assert.Equal(t, errors.Is(err, testCaseInput.tc.err), true)
	_, err = (*testCaseInput.tr).ReadDir(testCaseInput.tc.name)
	assert.Equal(t, errors.Is(err, testCaseInput.tc.err), true)
}

func testTreeConcurrentReadersCase(t *testing.T, testCaseInput *int,
) {
	t.Helper()

	tr := fixture(t)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range *testCaseInput {
		wg.Go(func() {
			<-start
			for range 32 {
				data, err := fs.ReadFile(tr, "alias")
				if err != nil || string(data) != "alpha" {
					t.Errorf("ReadFile: %q, %v", data, err)
					return
				}
				if err := fstest.TestFS(tr, "empty", "dir/a +@日本.yaml", "alias"); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()
}

func testTreeReturnedSlicesAreCallerOwnedCase(
	t *testing.T,
	testCaseInput *int,
) {
	t.Helper()

	tr := fixture(t)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range *testCaseInput {
		wg.Go(func() {
			<-start
			mutateReturnedSlices(t, tr)
		})
	}
	close(start)
	wg.Wait()
}

func mutateReturnedSlices(t *testing.T, tr *tree.Tree) {
	t.Helper()
	for range 32 {
		data, err := tr.ReadFile("alias")
		if err != nil || string(data) != "alpha" {
			t.Errorf("ReadFile: %q, %v", data, err)
			return
		}
		data[0] = '!'
		entries, err := tr.ReadDir("dir")
		if err != nil || len(entries) != 2 || entries[0].Name() != "a +@日本.yaml" {
			t.Errorf("ReadDir: %v, %v", entries, err)
			return
		}
		entries[0] = nil
		f, err := tr.Open("dir")
		if err != nil {
			t.Error(err)
			return
		}
		entries, err = f.(fs.ReadDirFile).ReadDir(-1)
		f.Close()
		if err != nil || len(entries) != 2 || entries[0].Name() != "a +@日本.yaml" {
			t.Errorf("handle ReadDir: %v, %v", entries, err)
			return
		}
		entries[0] = nil
	}
}
