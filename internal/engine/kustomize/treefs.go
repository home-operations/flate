package kustomize

import (
	"cmp"
	"errors"
	"io/fs"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	fluxfilesys "github.com/fluxcd/pkg/kustomize/filesys"
	"sigs.k8s.io/kustomize/kyaml/filesys"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/engine/tree"
	"github.com/home-operations/flate/pkg/manifest"
)

const overlayFileMode = 0o644

// treeFS adapts the common resolver to kyaml's OS mount names. Mutable state
// belongs to one render; only the sealed lower tree is shared.
type treeFS struct {
	work         manifest.WorkScope
	upper        *tree.Builder
	lower        fs.FS
	root         string
	rec          *readSet
	changed      map[string]struct{}
	contributors *entryContributors
	maxAge       time.Duration
	retry        cache.RetryConfig
	slot         *task.Service
	bases        map[remoteInput]string
	origins      []mountOrigin

	generationFailure *localPreparationFailure
}

type mountOrigin struct {
	path, source string
}

func newTreeFS(lower fs.FS, root string, rec *readSet) *treeFS {
	if mounted, ok := lower.(*gittree.ReferenceTree); ok {
		root = mounted.Root
		if rec != nil {
			rec.references = true
		}
	}
	return &treeFS{upper: tree.NewBuilder(lower), lower: lower, root: root, rec: rec}
}

// fromKyaml strips only a component-boundary mount prefix. Parent components
// stay unresolved until tree.Resolve follows any preceding link.
func fromKyaml(root, name string, separator byte) (string, error) {
	if separator == '\\' {
		root = strings.ReplaceAll(root, `\`, "/")
		name = strings.ReplaceAll(name, `\`, "/")
	}
	root = strings.TrimRight(root, "/")
	if name == root {
		return ".", nil
	}
	if len(name) > len(root) && strings.HasPrefix(name, root) && name[len(root)] == '/' {
		return cmp.Or(name[len(root)+1:], "."), nil
	}
	if strings.HasPrefix(name, "/") || (separator == '\\' && len(name) > 1 && name[1] == ':') {
		return "", &fs.PathError{Op: "mount", Path: name, Err: tree.ErrEscape}
	}
	return name, nil
}

func toKyaml(root, name string, separator byte) string {
	if name == "." {
		return root
	}
	if separator == '\\' {
		name = strings.ReplaceAll(name, "/", `\`)
	}
	return strings.TrimRight(root, string(separator)) + string(separator) + name
}

func treeError(op, name string, err error) error {
	if errors.Is(err, tree.ErrEscape) {
		return &fluxfilesys.ConstraintError{Op: op, Path: name, Err: err}
	}
	return err
}

func (t *treeFS) mount(name string) string {
	return toKyaml(t.root, name, filepath.Separator)
}

func (t *treeFS) rel(name string) (string, error) {
	rel, err := fromKyaml(t.root, name, filepath.Separator)
	return rel, treeError("mount", name, err)
}

func (t *treeFS) resolve(name string) (string, error) {
	rel, err := t.rel(name)
	if err == nil {
		rel, err = t.upper.Resolve(rel)
	}
	return rel, treeError("resolve", name, err)
}

// raw resolves intermediate links while retaining the final lexical node.
func (t *treeFS) raw(name string) (string, error) {
	rel, err := t.rel(name)
	if err != nil {
		return "", err
	}
	parent, leaf, found := strings.CutLast(rel, "/")
	if !found {
		return rel, nil
	}
	parent = cmp.Or(parent, ".")
	parent, err = t.upper.Resolve(parent)
	if err != nil {
		return "", treeError("resolve", name, err)
	}
	if parent == "." {
		return leaf, nil
	}
	return parent + "/" + leaf, nil
}

func (t *treeFS) writePath(name string) (string, error) {
	rel, err := t.raw(name)
	if errors.Is(err, fs.ErrNotExist) {
		raw, rawErr := t.rel(name)
		if rawErr == nil && fs.ValidPath(raw) {
			return raw, nil
		}
	}
	return rel, err
}

func (t *treeFS) modified(rel string) bool {
	for p := rel; ; p = path.Dir(p) {
		if _, ok := t.changed[p]; ok {
			return true
		}
		if p == "." {
			return false
		}
	}
}

// origin follows snapshot aliases before deciding whether a path belongs to
// the source. Remote coordinates remain canonical for preflight's visited keys.
func (t *treeFS) origin(rel string) (string, bool) {
	for {
		matched := false
		for _, mount := range slices.Backward(t.origins) {
			if rel != mount.path && !strings.HasPrefix(rel, mount.path+"/") {
				continue
			}
			if mount.source == "" {
				return rel, false
			}
			rel = path.Join(mount.source, strings.TrimPrefix(rel[len(mount.path):], "/"))
			matched = true
			break
		}
		if !matched {
			return rel, true
		}
	}
}

type observedPath struct {
	origin string
	path   string
	found  bool
}

func (t *treeFS) observed(name, rel string) observedPath {
	if t.rec == nil || t.rec.immutable || !fs.ValidPath(rel) {
		return observedPath{origin: "", path: "", found: false}
	}
	authored, err := t.rel(name)
	if err != nil {
		return observedPath{origin: "", path: "", found: false}
	}
	origin, local := t.origin(authored)
	if !local || t.modified(origin) {
		return observedPath{origin: "", path: "", found: false}
	}
	if origin == authored {
		return observedPath{origin: origin, path: name, found: true}
	}
	return observedPath{origin: origin, path: t.mount(origin), found: true}
}

func (t *treeFS) mark(relResult string) {
	if t.rec != nil && !t.rec.immutable {
		if rel, local := t.origin(relResult); local {
			if t.changed == nil {
				t.changed = make(map[string]struct{})
			}
			t.changed[rel] = struct{}{}
		}
	}
}

func (t *treeFS) probe(name, rel string) {
	observedResult1 := t.observed(name, rel)
	rel, recorded, local := observedResult1.origin, observedResult1.path, observedResult1.found
	if !local {
		return
	}
	info, err := fs.Stat(t.lower, rel)
	t.rec.recordNode(recorded, observedKind(err == nil, err == nil && info.IsDir()))
}

func (t *treeFS) Exists(name string) bool {
	rel, err := t.resolve(name)
	if err != nil {
		if raw, e := t.rel(name); e == nil {
			t.probe(name, raw)
		}
		return false
	}
	t.probe(name, rel)
	return true
}

func (t *treeFS) IsDir(name string) bool {
	rel, err := t.resolve(name)
	if err != nil {
		if raw, e := t.rel(name); e == nil {
			t.probe(name, raw)
		}
		return false
	}
	t.probe(name, rel)
	info, err := t.upper.Stat(rel)
	return err == nil && info.IsDir()
}

func (t *treeFS) ReadFile(name string) ([]byte, error) {
	rel, err := t.resolve(name)
	if err != nil {
		return nil, err
	}
	data, err := t.upper.ReadFile(rel)
	observedResult2 := t.observed(name, rel)
	if _, recorded, local := observedResult2.origin, observedResult2.path, observedResult2.found; local {
		t.rec.recordFile(recorded, data, err)
	}
	return data, treeError("read", name, err)
}

type readOnlyFile struct {
	fs.File

	name string
}

type namedInfo struct {
	fs.FileInfo

	name string
}

func (i namedInfo) Name() string { return i.name }

func (f readOnlyFile) Stat() (fs.FileInfo, error) {
	info, err := f.File.Stat()
	if err == nil && info.Name() != f.name {
		return namedInfo{FileInfo: info, name: f.name}, nil
	}
	//nolint:wrapcheck // The file adapter must preserve the underlying Stat error and FileInfo result.
	return info, err
}

func (f readOnlyFile) Write([]byte) (int, error) { return 0, fs.ErrPermission }

func (t *treeFS) Open(name string) (filesys.File, error) {
	rel, err := t.resolve(name)
	if err != nil {
		return nil, err
	}
	observedResult3 := t.observed(name, rel)
	if _, recorded, local := observedResult3.origin, observedResult3.path, observedResult3.found; local {
		data, readFileErr := t.upper.ReadFile(rel)
		t.rec.recordFile(recorded, data, readFileErr)
	}
	file, err := t.upper.Open(rel)
	if err != nil {
		return nil, treeError("open", name, err)
	}
	return readOnlyFile{File: file, name: filepath.Base(name)}, nil
}

func (t *treeFS) CleanedAbs(name string) (filesys.ConfirmedDir, string, error) {
	rel, err := t.resolve(name)
	if err != nil {
		return "", "", err
	}
	t.probe(name, rel)
	info, err := t.upper.Stat(rel)
	if err != nil {
		return "", "", treeError("stat", name, err)
	}
	if info.IsDir() {
		return filesys.ConfirmedDir(t.mount(rel)), "", nil
	}
	return filesys.ConfirmedDir(t.mount(path.Dir(rel))), path.Base(rel), nil
}

func entryNames(entries []fs.DirEntry) []string {
	names := make([]string, len(entries))
	for i, entry := range entries {
		names[i] = entry.Name()
	}
	return names
}

func (t *treeFS) ReadDir(name string) ([]string, error) {
	rel, err := t.resolve(name)
	if err != nil {
		return nil, err
	}
	entries, err := t.upper.ReadDir(rel)
	observedResult4 := t.observed(name, rel)
	if origin, recorded, local := observedResult4.origin, observedResult4.path, observedResult4.found; local {
		if lower, e := fs.ReadDir(t.lower, origin); e == nil {
			t.rec.recordDir(recorded, entryNames(lower))
		}
	}
	return entryNames(entries), treeError("readdir", name, err)
}

func (t *treeFS) Glob(string) ([]string, error) { return nil, fs.ErrPermission }

func (t *treeFS) Walk(name string, fn filepath.WalkFunc) error {
	rel, err := t.raw(name)
	if err != nil {
		return err
	}
	return t.upper.WalkRaw(rel, func(p string, entry fs.DirEntry, err error) error {
		mounted := t.mount(p)
		if err != nil {
			return fn(mounted, nil, err)
		}
		if _, resolveErr := t.upper.Resolve(p); errors.Is(resolveErr, tree.ErrEscape) {
			return treeError("walk", mounted, resolveErr)
		}
		info, err := entry.Info()
		observedResult5 := t.observed(mounted, p)
		if origin, recorded, local := observedResult5.origin, observedResult5.path, observedResult5.found; err == nil &&
			info.IsDir() &&
			local {
			if entries, e := fs.ReadDir(t.lower, origin); e == nil {
				t.rec.recordDir(recorded, entryNames(entries))
			}
		}
		return fn(mounted, info, err)
	})
}

func (t *treeFS) WriteFile(name string, data []byte) error {
	rel, err := t.writePath(name)
	if err != nil {
		return err
	}
	if err := t.upper.AddFile(rel, data, overlayFileMode); err != nil {
		return treeError("write", name, err)
	}
	t.mark(path.Clean(rel))
	return nil
}

func (t *treeFS) Mkdir(string) error     { return fs.ErrPermission }
func (t *treeFS) MkdirAll(string) error  { return fs.ErrPermission }
func (t *treeFS) RemoveAll(string) error { return fs.ErrPermission }

func (t *treeFS) Create(string) (filesys.File, error) {
	return nil, fs.ErrPermission
}
