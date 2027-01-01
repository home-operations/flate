package gittree

import (
	"cmp"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/home-operations/flate/internal/engine/source/sourceignore"
)

type localView struct {
	root           string
	operation      bool
	observations   sync.Map
	repositoryRoot string
	directories    map[string]membershipDirectory
}

type localPolicy struct {
	once    sync.Once
	matcher *sourceignore.Matcher
	err     error
}

func (p *localPolicy) load(input fs.FS) (*sourceignore.Matcher, error) {
	p.once.Do(func() {
		p.matcher, p.err = sourceignore.NewFS(input, nil, "", true)
	})
	return p.matcher, p.err
}

// The public wrapper and mounted state MUST share one allocation on loader paths.
func newLocal(root string, operation bool, policy *localPolicy) *FS {
	input := &struct {
		FS
		localView
	}{root: root, operation: operation}
	input.view = &input.localView
	input.snapshot = policy
	return &input.FS
}

// OperationView creates private local observations while retaining admitted membership.
func (g *FS) OperationView() *FS {
	if local, ok := g.view.(*localView); ok {
		input := newLocal(local.root, true, g.snapshot)
		input.location = g.location
		input.membership = g.membership
		input.Warnings = g.Warnings
		input.sameFiles = cmp.Or(g.sameFiles, g)
		return input
	}
	return g
}

func (o *ViewOptions) localCurrent(current *FS) *FS {
	if o.CurrentObserved {
		return current
	}
	observed := current.OperationView()
	observed.membership, observed.location = o.membership, o.Location
	return observed
}

func (g *localView) inspect(name string) (fs.FileInfo, string, error) {
	abs, err := g.mounted(name)
	var info fs.FileInfo
	if err == nil {
		info, err = g.localStat(name, abs)
	}
	if pathErr, ok := errors.AsType[*fs.PathError](err); ok && pathErr.Op != statOperation {
		err = &fs.PathError{Op: statOperation, Path: pathErr.Path, Err: pathErr.Err}
	}
	return info, abs, err
}

func (g *localView) ReadFile(name string) ([]byte, error) {
	f, err := g.Open(name)
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(f)
	return data, errors.Join(err, f.Close())
}

func (g *localView) OpenRegular(name string) (fs.File, error) {
	abs, err := g.mounted(name)
	if err != nil {
		return nil, err
	}
	return openLocalFile(abs)
}

//nolint:wrapcheck // Forward os.Open PathError fields for the admitted local file.
func openLocalFile(abs string) (fs.File, error) {
	return os.Open(abs)
}

type localObservation struct {
	listed  atomic.Bool // Publishes entries and listErr to lookups that must never force a listing.
	once    sync.Once
	info    fs.FileInfo
	err     error
	entries []fs.DirEntry
	listErr error
}

func (g *localView) Lstat(name string) (fs.FileInfo, error) {
	if err := validateLocalName(name); err != nil {
		return nil, err
	}
	return g.localStat(name, "")
}

func (g *localView) ReadDir(name string) ([]fs.DirEntry, error) {
	abs, err := g.mounted(name)
	if err != nil {
		return nil, err
	}
	if admitDirectoryErr := g.admitDirectory(name, abs); admitDirectoryErr != nil {
		return nil, admitDirectoryErr
	}
	if !g.operation {
		return g.readDir(name, abs)
	}
	cached := g.observation(name)
	cached.once.Do(func() {
		cached.entries, cached.listErr = g.readDir(name, abs)
		cached.listed.Store(true)
	})
	return slices.Clone(cached.entries), cached.listErr
}

func (g *localView) readDir(dir, abs string) ([]fs.DirEntry, error) {
	var entries []fs.DirEntry
	var err error
	if len(g.directories) != 0 {
		name, relErr := filepath.Rel(g.repositoryRoot, abs)
		if d, ok := g.directories[name]; relErr == nil && ok && d.err == nil {
			entries = slices.Clone(d.entries)
		}
	}
	if entries == nil {
		entries, err = os.ReadDir(abs)
	}
	return slices.DeleteFunc(entries, func(entry fs.DirEntry) bool {
		if g.operation && entry.Type()&fs.ModeSymlink != 0 && entry.Name() != gitDirectory {
			link := filepath.Join(abs, entry.Name())
			g.observations.LoadOrStore(
				path.Join(dir, entry.Name()),
				&localObservation{err: &fs.PathError{Op: statOperation, Path: link, Err: errRejectedLink}},
			)
		}
		return entry.Name() == gitDirectory || !entry.Type().IsRegular() && !entry.IsDir()
	}), err
}

func (g *localView) Open(name string) (fs.File, error) {
	abs, err := g.mounted(name)
	if err != nil {
		return nil, err
	}
	info, err := g.localStat(name, abs)
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		entries, err := g.ReadDir(name)
		if err != nil {
			return nil, err
		}
		return &gitFile{info: info, input: g, entries: entries}, nil
	}
	return openLocalFile(abs)
}

func (g *localView) ReadLink(name string) (string, error) {
	abs, err := g.mounted(name)
	if err != nil {
		return "", err
	}
	if _, localStatErr := g.localStat(name, abs); localStatErr != nil {
		return "", localStatErr
	}
	target, err := os.Readlink(abs)
	if err != nil {
		return "", err //nolint:wrapcheck // ReadLink forwards os.Readlink PathError fields for the mounted alias.
	}
	return target, nil
}

func validateLocalName(name string) error {
	if !fs.ValidPath(name) {
		return &fs.PathError{Op: openOperation, Path: name, Err: fs.ErrInvalid}
	}
	for component := range strings.SplitSeq(name, "/") {
		if component == gitDirectory {
			return &fs.PathError{Op: openOperation, Path: name, Err: fs.ErrNotExist}
		}
	}
	return nil
}

func (g *localView) mounted(name string) (string, error) {
	if err := validateLocalName(name); err != nil {
		return "", err
	}
	return g.hostPath(name), nil
}

func (g *localView) hostPath(name string) string {
	if name == "." {
		return g.root
	}
	return filepath.Join(g.root, filepath.FromSlash(name))
}

func (g *localView) observation(name string) *localObservation {
	if g.operation {
		if cached, ok := g.observations.Load(name); ok {
			return cached.(*localObservation) //nolint:errcheck // Only *localObservation may be published in this map.
		}
	}
	return nil
}

// Directory admission belongs to one operation; descriptors retain no observations.
//
//nolint:errorlint // Reuse requires the exact PathError and unwrapped cause.
func (g *localView) localStat(name, abs string) (fs.FileInfo, error) {
	var info fs.FileInfo
	var err error
	if observation := g.observation(name); observation != nil {
		info, err = observation.info, observation.err
	} else {
		info, err = g.statPath(name, abs)
		if g.operation && (err != nil || info.IsDir()) {
			candidate := &localObservation{info: info, err: err}
			cached, _ := g.observations.LoadOrStore(name, candidate)
			observation := cached.(*localObservation) //nolint:errcheck // localStat LoadOrStore publishes only *localObservation; corruption MUST panic.
			info, err = observation.info, observation.err
		}
	}
	if err == nil && info.Mode()&fs.ModeSymlink != 0 {
		return nil, &fs.PathError{Op: statOperation, Path: name, Err: errRejectedLink}
	}
	if errors.Is(err, fs.ErrNotExist) || err == nil && !info.Mode().IsRegular() && !info.IsDir() {
		if pathErr, ok := err.(*fs.PathError); ok && pathErr.Op == statOperation &&
			pathErr.Path == name && pathErr.Err == fs.ErrNotExist {
			return nil, pathErr
		}
		return nil, &fs.PathError{Op: statOperation, Path: name, Err: fs.ErrNotExist}
	}
	return info, err
}

func (g *localView) statPath(name, abs string) (fs.FileInfo, error) {
	parent := path.Dir(name)
	var listing *localObservation
	if name != "." {
		listing = g.observation(parent)
	}
	if listing != nil && listing.listed.Load() {
		if listing.listErr != nil {
			return nil, listing.listErr
		}
		entries := listing.entries
		i, found := slices.BinarySearchFunc(entries, path.Base(name), func(entry fs.DirEntry, base string) int {
			return cmp.Compare(entry.Name(), base)
		})
		if !found {
			if observation := g.observation(name); observation != nil {
				return observation.info, observation.err
			}
			return nil, &fs.PathError{Op: statOperation, Path: name, Err: fs.ErrNotExist}
		}
		return entries[i].Info() //nolint:wrapcheck // statPath forwards DirEntry.Info PathError fields from its captured parent listing.
	}
	if abs == "" {
		abs = g.hostPath(name)
	}
	if parent != "." {
		if err := g.admitDirectory(parent, filepath.Dir(abs)); err != nil {
			return nil, err
		}
	}
	//nolint:wrapcheck // statPath forwards os.Lstat PathError fields after ancestor admission.
	return os.Lstat(abs)
}

func (g *localView) admitDirectory(name, abs string) error {
	info, err := g.localStat(name, abs)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return &fs.PathError{Op: statOperation, Path: name, Err: fs.ErrNotExist}
	}
	return nil
}
