package testfixture

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/format/index"

	"github.com/home-operations/flate/internal/core/kustpath"
	"github.com/home-operations/flate/pkg/manifest"
)

// CopyCache gives one probe a writable copy of its starting cache state.
func CopyCache(tb testing.TB, cache, target string) string {
	tb.Helper()
	if cache == "" {
		return ""
	}
	if target == "" {
		target = filepath.Join(tb.TempDir(), "cache")
	}
	must(tb, os.RemoveAll(target))
	if _, err := os.Stat(cache); errors.Is(err, fs.ErrNotExist) {
		return target
	}
	must(tb, copyTree(cache, target, nil))
	return target
}

// DiffInput records the independently resolved command inputs for a fixture.
type DiffInput struct {
	Entry, Original, Revision, Implicit string
	BaseDir, Cache                      string
	SiblingGrants                       bool
}

// DiffSnapshot contains the base and head paths and their reference input identities.
type DiffSnapshot struct {
	Paths, Inputs [2]string
}

type referenceSnapshot struct {
	input     DiffInput
	directory string
	snapshot  DiffSnapshot
}

func (s *referenceSnapshot) matches(input *DiffInput, head, directory, worktree string) bool {
	return s.input == *input && s.snapshot.Paths[1] == head &&
		s.directory == directory && s.snapshot.Inputs[1] == worktree
}

// DiffSnapshots resolves full-build inputs independently of CLI baseline selection.
func (f *Fixture) DiffSnapshots(tb testing.TB, input *DiffInput) (DiffSnapshot, error) {
	tb.Helper()
	head, err := filepath.Abs(input.Entry)
	if err != nil {
		return DiffSnapshot{}, fmt.Errorf("head entry: %w", err)
	}
	if resolved, resolveErr := filepath.EvalSymlinks(head); resolveErr == nil {
		head = resolved
	}
	if input.BaseDir == "" {
		paths, pathErr := f.diffPaths(tb, head, input)
		return DiffSnapshot{Paths: paths}, pathErr
	}

	var worktree string
	if input.Cache == "" || kustpath.RelateHost(f.root, input.Cache).Contains() {
		worktree = referenceFiles(f.root)
	}
	directory, err := os.Getwd()
	must(tb, err)
	saved := &f.referenceSnapshot
	if worktree != "" && saved.matches(input, head, directory, worktree) {
		fingerprints := f.referenceInputs(saved.snapshot.Paths, input.BaseDir, worktree)
		if fingerprints[0] != "" && fingerprints == saved.snapshot.Inputs {
			return saved.snapshot, nil
		}
	}

	must(tb, os.RemoveAll(input.BaseDir))
	must(tb, os.Mkdir(input.BaseDir, 0o700))
	paths, err := f.diffPaths(tb, head, input)
	if err != nil {
		*saved = referenceSnapshot{}
		return DiffSnapshot{Paths: paths}, err
	}
	snapshot := DiffSnapshot{Paths: paths, Inputs: f.referenceInputs(paths, input.BaseDir, worktree)}
	*saved = referenceSnapshot{input: *input, directory: directory, snapshot: snapshot}
	return snapshot, nil
}

func (f *Fixture) diffPaths(tb testing.TB, head string, input *DiffInput) ([2]string, error) {
	tb.Helper()
	if input.Original != "" && input.Revision != "" {
		return [2]string{}, errors.New("conflicting baseline arguments")
	}
	if input.Original != "" {
		base, directoryErr := f.directorySnapshot(tb, input.Original, head, input.BaseDir)
		return [2]string{base, head}, directoryErr
	}
	base, err := f.historySnapshot(tb, head, input)
	return [2]string{base, head}, err
}

func (f *Fixture) referenceInputs(paths [2]string, baseDir, worktree string) [2]string {
	if worktree == "" {
		return [2]string{}
	}
	for _, path := range paths {
		if !kustpath.RelateHost(f.root, path).Contains() && !kustpath.RelateHost(baseDir, path).Contains() {
			return [2]string{}
		}
	}
	if !kustpath.RelateHost(baseDir, paths[0]).Contains() {
		return [2]string{worktree, worktree}
	}
	base := referenceFiles(baseDir)
	if base == "" {
		return [2]string{"", worktree}
	}
	return [2]string{manifest.Fingerprint([2]string{worktree, base}), worktree}
}

func referenceFiles(root string) string {
	type file struct {
		Path  string
		Mode  fs.FileMode
		Body  string
		Index *index.Index
	}
	var files []file
	collect := func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return fmt.Errorf("walk reference inputs: %w", walkErr)
		}
		info, err := entry.Info()
		if err != nil {
			return fmt.Errorf("stat reference input: %w", err)
		}
		input := file{Path: path, Mode: info.Mode()}
		switch {
		case info.IsDir():
		case !info.Mode().IsRegular():
			return fs.ErrInvalid
		case entry.Name() == "index" && filepath.Base(filepath.Dir(path)) == gitDirectory:
			input.Index, err = referenceIndex(filepath.Dir(filepath.Dir(path)))
		default:
			var data []byte
			data, err = os.ReadFile(path)
			input.Body = manifest.SHA256Hex(data)
		}
		if err != nil {
			return fmt.Errorf("read reference input: %w", err)
		}
		files = append(files, input)
		return nil
	}
	if filepath.WalkDir(root, collect) != nil {
		return ""
	}
	return manifest.Fingerprint(files)
}

func referenceIndex(root string) (*index.Index, error) {
	repo, err := git.PlainOpen(root)
	if err != nil {
		return nil, fmt.Errorf("open reference repository: %w", err)
	}
	idx, err := repo.Storer.Index()
	if err != nil {
		return nil, fmt.Errorf("read reference index: %w", err)
	}
	// The stat cache changes when checkout writes the same bytes again.
	idx.ModTime = time.Time{}
	for _, e := range idx.Entries {
		e.CreatedAt, e.ModifiedAt = time.Time{}, time.Time{}
		e.Dev, e.Inode = 0, 0
	}
	return idx, nil
}

func (f *Fixture) historySnapshot(tb testing.TB, head string, input *DiffInput) (string, error) {
	tb.Helper()
	root, repo := f.repositoryAt(head)
	if repo == nil {
		return "", fmt.Errorf("head entry %q is outside fixture Git history", head)
	}
	revision := input.Revision
	if revision == "" {
		if input.Implicit == "" {
			return "", errors.New("implicit baseline requires a declared fixture commit")
		}
		revision = f.commits[input.Implicit].String()
	}
	resolved, err := f.resolveSnapshot(repo, revision)
	if err != nil {
		return "", err
	}
	target := input.BaseDir
	if input.SiblingGrants {
		//nolint:usetesting // Granted ../ references must resolve from a sibling of the working copy.
		target, err = os.MkdirTemp(f.root, ".snapshot-")
		must(tb, err)
		tb.Cleanup(func() { must(tb, os.RemoveAll(target)) })
	} else if target == "" {
		target, err = filepath.EvalSymlinks(tb.TempDir())
		must(tb, err)
	}
	// Keep the head's repository identity even when the commit lives in a peer.
	must(tb, copyTree(filepath.Join(root, gitDirectory), filepath.Join(target, gitDirectory), nil))
	if resolved.path != "" {
		must(
			tb,
			copyTree(
				filepath.Join(resolved.path, gitDirectory, "objects"),
				filepath.Join(target, gitDirectory, "objects"),
				nil,
			),
		)
	}
	snapshot, err := git.PlainOpen(target)
	must(tb, err)
	wt, err := snapshot.Worktree()
	must(tb, err)
	if checkoutErr := wt.Checkout(&git.CheckoutOptions{Hash: resolved.hash, Force: true}); checkoutErr != nil {
		return "", fmt.Errorf("checkout fixture revision %q: %w", revision, checkoutErr)
	}
	return filepath.Join(target, head[len(root):]), nil
}

func (f *Fixture) directorySnapshot(tb testing.TB, original, head, target string) (string, error) {
	tb.Helper()
	base, err := filepath.Abs(original)
	if err != nil {
		return "", fmt.Errorf("base entry: %w", err)
	}
	root, repo := f.repositoryAt(base)
	_, current := f.repositoryAt(head)
	if repo != nil || root == "" || current == nil {
		return base, nil
	}
	remotes, err := current.Remotes()
	must(tb, err)
	if len(remotes) == 0 {
		return base, nil
	}
	if target == "" {
		target, err = filepath.EvalSymlinks(tb.TempDir())
		must(tb, err)
	}
	must(tb, copyTree(root, target, nil))
	snapshot, err := git.PlainInit(target, false)
	must(tb, err)
	for _, remote := range remotes {
		_, err := snapshot.CreateRemote(remote.Config())
		must(tb, err)
	}
	return filepath.Join(target, base[len(root):]), nil
}

func (f *Fixture) repositoryAt(path string) (string, *git.Repository) {
	relative, err := filepath.Rel(f.root, path)
	if err != nil {
		return "", nil
	}
	name, _, _ := strings.Cut(relative, string(filepath.Separator))
	if repo := f.repositories[name]; repo != nil {
		root := filepath.Join(f.root, name)
		if _, err := os.Stat(filepath.Join(root, gitDirectory)); err == nil {
			return root, repo
		}
		return root, nil
	}
	return "", nil
}

type peerRevision struct {
	path string
	hash plumbing.Hash
}

func (f *Fixture) resolveSnapshot(repo *git.Repository, revision string) (peerRevision, error) {
	hash, err := repo.ResolveRevision(plumbing.Revision(revision))
	if err == nil {
		return peerRevision{hash: *hash}, nil
	}
	remotes, remoteErr := repo.Remotes()
	if remoteErr != nil {
		return peerRevision{}, fmt.Errorf("fixture remotes: %w", remoteErr)
	}
	for _, remote := range remotes {
		for _, url := range remote.Config().URLs {
			name := f.remoteRepositories[url]
			if peer := f.repositories[name]; peer != nil && peer != repo {
				if peerHash, peerErr := peer.ResolveRevision(plumbing.Revision(revision)); peerErr == nil {
					return peerRevision{filepath.Join(f.root, name), *peerHash}, nil
				}
			}
		}
	}
	return peerRevision{}, fmt.Errorf("resolve fixture revision %q: %w", revision, err)
}
