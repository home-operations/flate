package testfixture

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
)

// CopyCache gives one probe a writable copy of its starting cache state.
func CopyCache(tb testing.TB, cache string) string {
	tb.Helper()
	if cache == "" {
		return ""
	}
	target := filepath.Join(tb.TempDir(), "cache")
	if _, err := os.Stat(cache); errors.Is(err, fs.ErrNotExist) {
		return target
	}
	must(tb, copyTree(cache, target, nil))
	return target
}

// DiffInput records the independently resolved command inputs for a fixture.
type DiffInput struct {
	Entry, Original, Revision, Implicit string
}

// DiffSnapshots resolves the full-build inputs without running baseline selection.
func (f *Fixture) DiffSnapshots(tb testing.TB, input DiffInput) ([2]string, error) {
	tb.Helper()
	head, err := filepath.Abs(input.Entry)
	if err != nil {
		return [2]string{}, fmt.Errorf("head entry: %w", err)
	}
	if resolved, resolveErr := filepath.EvalSymlinks(head); resolveErr == nil {
		head = resolved
	}
	if input.Original != "" && input.Revision != "" {
		return [2]string{}, errors.New("conflicting baseline arguments")
	}
	if input.Original != "" {
		base, directoryErr := f.directorySnapshot(tb, input.Original, head)
		return [2]string{base, head}, directoryErr
	}
	base, err := f.historySnapshot(tb, head, input.Revision, input.Implicit)
	return [2]string{base, head}, err
}

func (f *Fixture) historySnapshot(tb testing.TB, head, revision, implicit string) (string, error) {
	tb.Helper()
	root, repo := f.repositoryAt(head)
	if repo == nil {
		return "", fmt.Errorf("head entry %q is outside fixture Git history", head)
	}
	if revision == "" {
		if implicit == "" {
			return "", errors.New("implicit baseline requires a declared fixture commit")
		}
		revision = f.commits[implicit].String()
	}
	resolved, err := f.resolveSnapshot(repo, revision)
	if err != nil {
		return "", err
	}
	target := tb.TempDir()
	// Keep the head's repository identity even when the commit lives in a peer.
	must(tb, copyTree(filepath.Join(root, ".git"), filepath.Join(target, ".git"), nil))
	if resolved.path != "" {
		must(
			tb,
			copyTree(filepath.Join(resolved.path, ".git", "objects"), filepath.Join(target, ".git", "objects"), nil),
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

func (f *Fixture) directorySnapshot(tb testing.TB, original, head string) (string, error) {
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
	target := tb.TempDir()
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
		if _, err := os.Stat(filepath.Join(root, ".git")); err == nil {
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
