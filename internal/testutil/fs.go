// Package testutil is shared fixture scaffolding for tests across the
// repo — kept minimal so each test file stays self-describing.
package testutil

import (
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

// WriteFile writes body to root/rel, creating any missing parent
// directories. Fails the test on any I/O error.
//
// Accepts [testing.TB] so benchmarks (*testing.B) can share the same
// fixture helper as unit tests (*testing.T) — fixture building is
// part of the bench's setup phase, not the measured loop.
func WriteFile(tb testing.TB, root, rel, body string) {
	tb.Helper()
	writeFileWithParents(tb, filepath.Join(root, rel), body)
}

// WriteManifests writes Kubernetes objects as one ordered document stream.
func WriteManifests(tb testing.TB, root, rel string, objects ...runtime.Object) {
	tb.Helper()
	WriteFile(tb, root, rel, manifesttest.Manifests(objects...))
}

// WriteFileAt writes body to path (absolute or cwd-relative), creating
// any missing parent directories. Companion to WriteFile for callers
// that already hold a full path rather than a root+rel split.
func WriteFileAt(tb testing.TB, path, body string) {
	tb.Helper()
	writeFileWithParents(tb, path, body)
}

func writeFileWithParents(tb testing.TB, path, body string) {
	tb.Helper()
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		tb.Fatalf("mkdir %s: %v", dir, err)
	}
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		tb.Fatalf("write %s: %v", path, err)
	}
}

// CopyTree copies src into dst using fixture directory and file modes.
func CopyTree(tb testing.TB, src, dst string) {
	tb.Helper()
	err := filepath.WalkDir(src, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, path)
		target := filepath.Join(dst, rel)
		if entry.IsDir() {
			return os.MkdirAll(target, 0o750)
		}
		data, err := fs.ReadFile(os.DirFS(src), filepath.ToSlash(rel))
		if err != nil {
			return fmt.Errorf("read fixture file: %w", err)
		}
		WriteFileAt(tb, target, string(data))
		return nil
	})
	if err != nil {
		tb.Fatal(err)
	}
}

// TempDir resolves temporary-directory aliases so artifact paths and source roots agree.
func TempDir(tb testing.TB) string {
	tb.Helper()
	return resolvedDir(tb, tb.TempDir())
}

// SocketDir omits the test name because Unix socket paths have a fixed byte limit.
func SocketDir(tb testing.TB) string {
	tb.Helper()
	//nolint:usetesting // TempDir includes the full subtest name in the path.
	dir, err := os.MkdirTemp("", "flate-")
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			tb.Error(err)
		}
	})
	return resolvedDir(tb, dir)
}

func resolvedDir(tb testing.TB, dir string) string {
	tb.Helper()
	root, err := filepath.EvalSymlinks(dir)
	if err != nil {
		tb.Fatalf("evalsymlinks tempdir: %v", err)
	}
	return root
}

// WriteTree writes files beneath a symlink-resolved temporary directory.
func WriteTree(tb testing.TB, files map[string]string) string {
	tb.Helper()
	root := TempDir(tb)
	for _, name := range slices.Sorted(maps.Keys(files)) {
		WriteFile(tb, root, name, files[name])
	}
	return root
}
