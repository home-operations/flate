package git

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/Masterminds/semver/v3"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"
	"github.com/go-git/go-git/v6/plumbing/storer"
	"github.com/go-git/go-git/v6/storage/memory"

	"github.com/home-operations/flate/pkg/manifest"
)

var errRefUnavailable = errors.New("local git reference unavailable")

func resolveRefHash(repo *git.Repository, ref *sourcev1.GitRepositoryRef, originFirst bool) (plumbing.Hash, error) {
	selected := (*manifest.GitRepositoryRef)(ref)
	reference := selected.Effective()
	kind, value := reference.Kind, reference.Value
	switch kind {
	case commitReference:
		hash := plumbing.NewHash(value)
		commit, err := readCommit(repo, hash)
		if err != nil {
			return plumbing.ZeroHash, err
		}
		if err := validateCommitBranch(repo, commit, ref.Branch); err != nil {
			return plumbing.ZeroHash, err
		}
		return hash, nil
	case namedReference:
		if exactReferenceName(value) {
			return lookupNamedRef(repo, value)
		}
		resolved, err := repo.ResolveRevision(plumbing.Revision(value))
		if err != nil {
			return plumbing.ZeroHash, fmt.Errorf("resolve revision %q: %w", value, err)
		}
		return *resolved, nil
	case semverReference:
		return resolveSemver(repo, value)
	case tagReference:
		return lookupReference(repo, plumbing.NewTagReferenceName(value))
	case branchReference:
		return lookupBranch(repo, value, originFirst)
	}
	head, err := repo.Head()
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("resolve HEAD: %w", err)
	}
	return head.Hash(), nil
}

func validateCommitBranch(repo *git.Repository, commit *object.Commit, branch string) error {
	if branch == "" {
		return nil
	}
	branchHash, err := lookupBranch(repo, branch, false)
	if err != nil {
		return fmt.Errorf("branch %q for commit %s: %w", branch, commit.Hash, err)
	}
	branchObj, err := readCommit(repo, branchHash)
	if err != nil {
		return fmt.Errorf("branch %q target %s is not a commit: %w", branch, branchHash, err)
	}
	reachable, err := commit.IsAncestor(branchObj)
	if err != nil {
		if errors.Is(err, plumbing.ErrObjectNotFound) {
			return fmt.Errorf(
				"%w: incomplete history for commit %s from branch %q",
				errRefUnavailable,
				commit.Hash,
				branch,
			)
		}
		return fmt.Errorf("check commit %s reachability from branch %q: %w", commit.Hash, branch, err)
	}
	if !reachable {
		return fmt.Errorf("commit %s is not reachable from branch %q", commit.Hash, branch)
	}
	return nil
}

func lookupBranch(repo *git.Repository, name string, originFirst bool) (plumbing.Hash, error) {
	if originFirst {
		return lookupReference(
			repo,
			plumbing.NewRemoteReferenceName("origin", name),
			plumbing.NewBranchReferenceName(name),
		)
	}
	return lookupReference(repo, plumbing.NewBranchReferenceName(name), plumbing.NewRemoteReferenceName("origin", name))
}

func lookupNamedRef(repo *git.Repository, name string) (plumbing.Hash, error) {
	if branch, ok := strings.CutPrefix(name, "refs/heads/"); ok {
		return lookupBranch(repo, branch, false)
	}
	return lookupReference(repo, plumbing.ReferenceName(name))
}

func lookupReference(repo *git.Repository, names ...plumbing.ReferenceName) (plumbing.Hash, error) {
	for _, name := range names {
		ref, err := repo.Reference(name, false)
		if errors.Is(err, plumbing.ErrReferenceNotFound) {
			continue
		}
		if err != nil {
			return plumbing.ZeroHash, fmt.Errorf("read reference %q: %w", name, err)
		}
		if ref.Type() == plumbing.SymbolicReference {
			ref, err = repo.Reference(name, true)
			if err != nil {
				return plumbing.ZeroHash, fmt.Errorf("resolve reference %q: %w", name, err)
			}
		}
		return peelCommit(repo, ref.Hash())
	}
	return plumbing.ZeroHash, fmt.Errorf("%w: %s", errRefUnavailable, names[0])
}

func peelCommit(repo *git.Repository, hash plumbing.Hash) (plumbing.Hash, error) {
	for {
		obj, err := repo.Object(plumbing.AnyObject, hash)
		if err != nil {
			return plumbing.ZeroHash, fmt.Errorf("read reference target %s: %w", hash, err)
		}
		switch obj := obj.(type) {
		case *object.Commit:
			return hash, nil
		case *object.Tag:
			hash = obj.Target
		default:
			return plumbing.ZeroHash, fmt.Errorf("reference target %s is not a commit or tag", hash)
		}
	}
}

func readCommit(repo *git.Repository, hash plumbing.Hash) (*object.Commit, error) {
	commit, err := repo.CommitObject(hash)
	if err != nil {
		if errors.Is(err, plumbing.ErrObjectNotFound) {
			if _, objectErr := repo.Object(plumbing.AnyObject, hash); errors.Is(objectErr, plumbing.ErrObjectNotFound) {
				return nil, fmt.Errorf("%w: commit %s", errRefUnavailable, hash)
			}
		}
		return nil, fmt.Errorf("read commit %s: %w", hash, err)
	}
	if _, err := commit.Tree(); err != nil {
		return nil, fmt.Errorf("read tree for commit %s: %w", hash, err)
	}
	return commit, nil
}

func resolveSemver(repo *git.Repository, expr string) (plumbing.Hash, error) {
	ref, err := selectSemver(expr, repo.Tags)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	return peelCommit(repo, ref.Hash())
}

func selectSemver(expr string, tags func() (storer.ReferenceIter, error)) (*plumbing.Reference, error) {
	constraint, err := semver.NewConstraint(expr)
	if err != nil {
		return nil, fmt.Errorf("parse semver %q: %w", expr, err)
	}
	iter, err := tags()
	if err != nil {
		return nil, fmt.Errorf("list tags: %w", err)
	}
	var best *semver.Version
	var selected *plumbing.Reference
	if err := iter.ForEach(func(ref *plumbing.Reference) error {
		if !ref.Name().IsTag() || ref.Name().IsPeeled() {
			return nil
		}
		name := ref.Name().Short()
		v, verr := semver.NewVersion(name)
		eligible := verr == nil && constraint.Check(v)
		if !eligible {
			return nil
		}
		if best == nil || v.GreaterThan(best) || v.Equal(best) && ref.Name() < selected.Name() {
			best, selected = v, ref
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("enumerate git references: %w", err)
	}
	if best == nil {
		return nil, fmt.Errorf("%w: no tag satisfies semver %q", errRefUnavailable, expr)
	}
	return selected, nil
}

func exactReferenceName(value string) bool {
	return strings.HasPrefix(value, "refs/") || value == plumbing.HEAD.String()
}

type gitRoute struct {
	ref   manifest.GitReference
	spec  config.RefSpec
	pin   bool
	clone bool
}

func gitAcquisitionRoute(ref *manifest.GitRepositoryRef, checkout bool) gitRoute {
	selected := ref.Effective()
	spec := ref.RefSpec()
	pin := selected.Kind == commitReference && ref.Branch == ""
	return gitRoute{ref: selected, spec: spec, pin: pin, clone: !pin && (spec == "" || checkout)}
}

func (f *Fetcher) listRevision(ctx context.Context, request *gitAcquisition) plumbing.Hash {
	route := request.route
	if route.ref.Kind == commitReference || route.ref.Kind == namedReference && !exactReferenceName(route.ref.Value) {
		return plumbing.ZeroHash
	}
	client, err := f.client(request)
	if err != nil {
		return plumbing.ZeroHash
	}
	advertised, err := client.List(ctx, request.options.URL, git.AppendPeeled)
	if err != nil {
		return plumbing.ZeroHash
	}
	refs := make(memory.ReferenceStorage, len(advertised))
	for _, remote := range advertised {
		name := remote.Name()
		if prior := refs[name]; prior != nil && *prior != *remote {
			return plumbing.ZeroHash
		}
		refs[name] = remote
	}
	return route.advertisedRevision(refs)
}

func (r gitRoute) advertisedRevision(refs memory.ReferenceStorage) plumbing.Hash {
	head := plumbing.ZeroHash
	if r.clone {
		head = advertisedCommit(refs, plumbing.HEAD)
		if head.IsZero() {
			return head
		}
	}
	switch r.ref.Kind {
	case "":
		return head
	case semverReference:
		tag, err := selectSemver(r.ref.Value, refs.IterReferences)
		if err != nil {
			return plumbing.ZeroHash
		}
		return advertisedCommit(refs, tag.Name())
	default:
		name := plumbing.ReferenceName(r.spec.Src())
		if name == plumbing.HEAD {
			// An explicit HEAD fetch writes refs/heads/HEAD. Only a prior clone supplies HEAD itself.
			return head
		}
		if name.Validate() != nil || r.spec.Validate() != nil {
			return plumbing.ZeroHash
		}
		return advertisedCommit(refs, name)
	}
}

func advertisedCommit(refs memory.ReferenceStorage, name plumbing.ReferenceName) plumbing.Hash {
	ref := refs[name]
	if ref == nil || name != plumbing.HEAD && ref.Type() == plumbing.SymbolicReference {
		return plumbing.ZeroHash
	}
	resolved, err := storer.ResolveReference(refs, name)
	if err != nil {
		return plumbing.ZeroHash
	}
	if peeled := refs[plumbing.ReferenceName(resolved.Name().String()+"^{}")]; peeled != nil {
		return peeled.Hash()
	}
	return resolved.Hash()
}
