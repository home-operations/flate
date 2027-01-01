package gittree

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strings"

	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/engine/source/sourceignore"
	"github.com/home-operations/flate/internal/engine/tree"
	"github.com/home-operations/flate/pkg/manifest"
)

// DefaultSourcePolicyKey lets discovery reuse a view without reapplying the default exclusions.
const DefaultSourcePolicyKey = "default"

// ErrPrepareBlobs identifies an incomplete object store or a failed private blob fetch.
var ErrPrepareBlobs = errors.New("prepare git blobs")

func sortedPaths[T any](entries map[string]T) []string {
	names := slices.AppendSeq(make([]string, 0, len(entries)), maps.Keys(entries))
	slices.Sort(names)
	return names
}

func (g *FS) finishGitView(
	ctx context.Context,
	commit plumbing.Hash,
	opts *ViewOptions,
	identity string,
) (*FS, string, error) {
	v := g.view.(*gitView) //nolint:errcheck // New constructs *gitView before finishGitView selects its nodes; corruption MUST panic.
	if opts.Directory != "" {
		if err := v.selectDirectory(opts.Directory); err != nil {
			return warningOnly(g), "", err
		}
	}
	names := sortedPaths(v.nodes)
	v.list(names)
	if opts.Worktree == nil && (opts.CheckObjects || opts.PrepareBlobs != nil) {
		prepare := opts.PrepareBlobs
		opts.CheckObjects, opts.PrepareBlobs = false, nil
		if err := g.prepareBlobs(ctx, opts, names, prepare); err != nil {
			return warningOnly(g), "", err
		}
	}
	if commit != plumbing.ZeroHash {
		identity = ""
	}
	if committed := commit != plumbing.ZeroHash &&
		(opts.Worktree == nil || opts.Content != nil); committed ||
		identity != "" {
		v.identity = manifest.Fingerprint(struct {
			Content         any
			Commit, Current string
			Mode            ViewMode
			Sparse          []string `json:",omitempty"`
			Ignore          string
			Directory       string   `json:",omitempty"`
			Excluded        string   `json:",omitempty"`
			ExcludedPaths   []string `json:",omitempty"`
		}{
			opts.Content, commit.String(), identity, opts.Mode, opts.Sparse, opts.Ignore, opts.Directory,
			opts.membership.excluded.primary(), opts.membership.excluded.tail(),
		})
		if v.identity == "" {
			return warningOnly(
					g,
				), "", manifest.NewError(
					manifest.ErrInput,
					nil,
					"git view content cannot be fingerprinted",
				)
		}
	}
	if err := v.shape(ctx, opts, g, names); err != nil {
		return warningOnly(g), "", err
	}
	return g, v.identity, nil
}

func (g *FS) prepareBlobs(
	ctx context.Context, opts *ViewOptions, names []string, prepare func(context.Context, []plumbing.Hash) error,
) error {
	v := g.view.(*gitView) //nolint:errcheck // New prepares blobs only for the Git inventory it just constructed.
	checkout := ViewOptions{Mode: Checkout, Sparse: NormalizeSparsePaths(opts.Sparse)}
	kept, err := g.selectNodes(names, &checkout, nil, nil)
	if err != nil {
		return err
	}
	blobs := make(map[plumbing.Hash]struct{})
	for name := range kept {
		if node := v.nodes[name]; !node.mode.IsDir() {
			blobs[node.hash] = struct{}{}
		}
	}
	err = sourceignore.WalkPolicy(g, func(name string) error {
		node, readErr := v.readFileNode(name)
		if readErr != nil && !errors.Is(readErr, fs.ErrNotExist) {
			return readErr
		}
		if node != nil {
			blobs[node.hash] = struct{}{}
		}
		return ctx.Err()
	})
	// The source reader reports a directory at a policy path. A checkout can still use the tree.
	if err != nil && !errors.Is(err, fs.ErrInvalid) {
		return err
	}
	wants := slices.AppendSeq(make([]plumbing.Hash, 0, len(blobs)), maps.Keys(blobs))
	plumbing.HashesSort(wants)
	missing, err := v.missingBlobs(ctx, wants)
	if err != nil {
		return err
	}
	if len(missing) > 0 && prepare != nil {
		if prepareErr := prepare(ctx, missing); prepareErr != nil {
			return fmt.Errorf("%w: %w", ErrPrepareBlobs, prepareErr)
		}
		// The reader's pack index predates the blob fetch.
		v.storer.Store(nil)
		missing, err = v.missingBlobs(ctx, missing)
		if err != nil {
			return err
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("%w: read requested blob %s: %w", ErrPrepareBlobs, missing[0], plumbing.ErrObjectNotFound)
	}
	return ctx.Err()
}

func (g *gitView) missingBlobs(ctx context.Context, wants []plumbing.Hash) ([]plumbing.Hash, error) {
	borrowed := g.borrowStorer()
	defer g.releaseStorer(borrowed)
	var missing []plumbing.Hash
	for _, hash := range wants {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		err := borrowed.storage.HasEncodedObject(hash)
		switch {
		case errors.Is(err, plumbing.ErrObjectNotFound):
			missing = append(missing, hash)
		case err != nil:
			return nil, fmt.Errorf("%w: read requested blob %s: %w", ErrPrepareBlobs, hash, err)
		}
	}
	return missing, nil
}

func (g *gitView) readFileNode(name string) (*gitNode, error) {
	node, err := g.openNode(name)
	if node != nil && node.mode.IsDir() {
		if _, statErr := g.Lstat(name); statErr != nil {
			return nil, statErr
		}
		return nil, fs.ErrInvalid
	}
	return node, err
}

func (g *gitView) shape(ctx context.Context, optsValue *ViewOptions, input *FS, names []string) error {
	opts := *optsValue
	mutable := g.identity == "" && (opts.Current != nil || opts.Worktree != nil)
	routed := g.commit != plumbing.ZeroHash && opts.Current != nil
	if mutable || routed {
		refresh := opts
		refresh.CurrentObserved = false
		refresh.Trees = nil
		refresh.policy = input.snapshot
		refresh.Sparse, refresh.Changes = slices.Clone(opts.Sparse), slices.Clone(opts.Changes)
		g.refresh = &refresh
	}
	matcher := input.policy
	var links *tree.Builder
	var err error
	switch opts.Mode {
	case Direct:
	case Checkout:
		opts.Sparse = NormalizeSparsePaths(opts.Sparse)
	case Source:
		opts.Sparse = NormalizeSparsePaths(opts.Sparse)
		matcher, err = input.sourcePolicy(ctx, opts.Ignore, true)
		input.policy = matcher
		if err == nil && len(opts.Sparse) == 0 && matcher.UsesDefaults() {
			input.policyKey = DefaultSourcePolicyKey
		} else if err == nil {
			input.policyKey = manifest.Fingerprint(struct {
				Ignore string
				Sparse []string
				Files  any
			}{opts.Ignore, opts.Sparse, input.PolicyEvidence()})
		}
	case RemoteBase:
		links, err = g.resolveLinks(names)
	}
	if err != nil {
		return err
	}
	kept, err := input.selectNodes(names, &opts, matcher, links)
	if err != nil {
		return err
	}
	g.bindMembership(input, kept, names)
	return nil
}

func (g *gitView) bindMembership(input *FS, kept map[string]bool, names []string) {
	filtered := len(kept) != len(g.nodes)
	if g.pruned || filtered {
		input.sameFiles = nil
	}
	if filtered {
		maps.DeleteFunc(g.nodes, func(name string, _ *gitNode) bool { return !kept[name] })
		g.list(names)
	}
}

func checkoutVisible(sparse []string, name string) bool {
	return len(sparse) == 0 ||
		slices.ContainsFunc(sparse, func(dir string) bool { return strings.HasPrefix(name, dir) })
}

func (g *gitView) resolveLinks(names []string) (*tree.Builder, error) {
	raw := &gitView{nodes: g.nodes, backing: g.backing, current: g.current, worktree: g.worktree, changes: g.changes}
	raw.newStorer = g.newStorer
	links := tree.NewBuilder(raw)
	for _, name := range names {
		if g.nodes[name].mode&fs.ModeSymlink == 0 {
			continue
		}
		target, err := g.ReadLink(name)
		if err != nil {
			return nil, err
		}
		if err := links.RemoveAll(name); err != nil {
			return nil, err
		}
		if err := links.AddSymlink(name, target); err != nil {
			return nil, err
		}
	}
	return links, nil
}

func (g *FS) selectNodes(
	names []string,
	opts *ViewOptions,
	matcher *sourceignore.Matcher,
	links *tree.Builder,
) (map[string]bool, error) {
	v := g.view.(*gitView) //nolint:errcheck // finishGitView selects nodes only after New constructs *gitView; corruption MUST panic.
	kept := map[string]bool{".": true}
	for _, name := range names {
		node := v.nodes[name]
		if node.mode.IsDir() && opts.Mode != Checkout && opts.Mode != Source {
			continue
		}
		selected := !g.excludes(name) && checkoutVisible(opts.Sparse, name)
		var err error
		if opts.Mode != Checkout {
			selected, err = v.resolveSelectedNode(name, node, links, selected)
		}
		if err != nil {
			return nil, err
		}
		if !selected {
			continue
		}
		matcher.Admit(kept, name, node.mode.IsDir())
	}
	return kept, nil
}

func (g *gitView) missingInfo(name string) (fs.FileInfo, error) {
	var err error
	for parent := name; len(g.denied) > 0 && parent != "."; parent = path.Dir(parent) {
		if g.denied[parent] {
			err = errRejectedLink
			break
		}
	}
	indexed := err != nil
	if !indexed && g.backing == nil && g.current != nil {
		_, err = fs.Lstat(g.current, name)
	}
	switch {
	case err == nil, errors.Is(err, fs.ErrNotExist), g.mode == Source && errors.Is(err, errRejectedLink):
		err = fs.ErrNotExist
	case !indexed:
		return nil, err
	}
	return nil, &fs.PathError{Op: statOperation, Path: name, Err: err}
}

func (g *gitView) resolveSelectedNode(name string, node *gitNode, links *tree.Builder, selected bool) (bool, error) {
	if node.mode&fs.ModeSymlink == 0 {
		return selected, nil
	}
	if links == nil {
		if g.denied == nil {
			g.denied = make(map[string]bool)
		}
		g.denied[name] = true
		return false, nil
	}
	if !selected {
		return false, nil
	}
	resolved, err := links.Resolve(name)
	if errors.Is(err, tree.ErrEscape) || errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	target := g.nodes[resolved]
	if !target.mode.IsRegular() {
		return false, nil
	}
	g.nodes[name] = &gitNode{name: path.Base(name), hash: target.hash, mode: target.mode}
	return true, nil
}

func (g *FS) sourcePolicy(ctx context.Context, ignore string, prepared bool) (*sourceignore.Matcher, error) {
	matcher := g.policy
	if matcher == nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var err error
		matcher, err = g.snapshot.load(g)
		if err != nil {
			return nil, err
		}
	} else if prepared {
		return matcher, nil
	}
	if ignore != "" {
		matcher = matcher.WithExtra(ignore)
	}
	return matcher, nil
}
