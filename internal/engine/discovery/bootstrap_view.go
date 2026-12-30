package discovery

import (
	"context"
	"errors"
	"io/fs"
	"path/filepath"

	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

func (a *Admission) fullCheckoutView(
	id manifest.NamedResource, candidate *entryResolution, request *sourceRequest,
) (*store.SourceArtifact, bool) {
	if id != manifest.BootstrapSourceID || candidate.provider != store.ProviderAlias ||
		candidate.checkoutSubdirectory() != "" || !candidate.usesFullGitCheckout() {
		return nil, false
	}
	view := candidate.input
	bound := a.resolvedSources.snapshot()[id]
	captured := request.reads != nil
	reachedSync := !request.scoped && candidate.sync != nil && !candidate.sync.predicted &&
		(captured || candidate.sync.installerUsesSyncSource)
	// Scoped projections retain their alias coordinates until discovery reaches the application.
	if (captured || reachedSync) && needsSourcePolicy(view) && bound.input == view {
		view = a.Input()
	}
	if !view.Available() || candidate.object.Composition().Composed() {
		return nil, false
	}
	// Source policy applies to authored files before the render-only entry is added.
	if overlay, ok := view.FS.(*inputprojection.Overlay); ok && bound.artifact != nil &&
		bound.artifact.FS == overlay && manifest.Equal(bound.object, candidate.object) {
		return view, true
	}
	policy := gittree.PolicyKey(inputprojection.Authored(view).FS)
	unchanged := policy == gittree.DefaultSourcePolicyKey ||
		view != candidate.input && gittree.PreservesFiles(candidate.input, view)
	// An installer republishing its inventory can still use the admitted checkout.
	keepView := reachedSync || captured && candidate.provisional
	if unchanged || keepView && policy != "" {
		return view, unchanged && candidate.object.Composition().Ignore == ""
	}
	return nil, false
}

type sourceViewKey struct {
	mount string
	input *store.SourceArtifact
	mode  gittree.ViewMode
}

type sourceView struct {
	artifact *store.SourceArtifact
	input    *store.SourceArtifact
	mode     gittree.ViewMode
}

type sourceViews map[string]sourceView

func (v sourceViews) remember(key sourceViewKey, artifact *store.SourceArtifact) {
	v[key.mount] = sourceView{artifact: artifact, input: key.input, mode: key.mode}
}

func (v sourceView) reusable(input *store.SourceArtifact, mode gittree.ViewMode) *store.SourceArtifact {
	if v.input == input && v.mode == mode {
		return v.artifact
	}
	return nil
}

func (a *Admission) entrySourceView(
	ctx context.Context,
	candidate *entryResolution,
) (*store.SourceArtifact, sourceViewKey, error) {
	bootstrap := candidate.input
	repoRoot := bootstrap.LocalPath
	id := candidate.object.Named()
	directory := candidate.checkoutSubdirectory()
	composition := candidate.object.Composition()
	ignore := composition.Ignore
	var sparse []string
	recurse := false
	if repo := candidate.git; repo != nil {
		sparse, recurse = repo.SparseCheckout, repo.RecurseSubmodules
	}
	mode := gittree.Source
	if composition.Composed() {
		mode, ignore = gittree.Checkout, ""
	}
	provider, otherProvider := store.ProviderAlias, store.ProviderInput
	if candidate.provider == store.ProviderInput {
		provider, otherProvider = otherProvider, provider
	}
	content := struct {
		Root, Origin, Key, Content, Digest string
		Ignore                             string
		Sparse                             []string `json:",omitempty"`
		Recurse                            bool
		Provider                           store.SourceProvider
		Directory                          string `json:",omitempty"`
	}{repoRoot, bootstrap.LocalRoot, bootstrap.Key, bootstrap.Content, bootstrap.Digest, ignore, sparse, recurse, provider, directory}
	label, mount := gittree.Label(gittree.LabelOptions{Root: repoRoot, Mode: mode, Source: id, Content: content})
	key := sourceViewKey{mount: mount, input: bootstrap, mode: mode}
	if artifact := a.aliasViews[mount].reusable(bootstrap, mode); artifact != nil {
		label = a.checkoutMount(candidate, artifact.FS, label)
		if artifact.LocalPath != label {
			artifact = artifact.WithReads(artifact.Reads)
			artifact.LocalPath, artifact.Kind = label, id.Kind
		}
		return artifact, key, ctx.Err()
	}
	var input fs.FS
	var identity string
	content.Provider = otherProvider
	if other := a.aliasViews[manifest.Fingerprint(content)].reusable(bootstrap, mode); other != nil {
		input, identity = other.FS, other.Content
	} else {
		current, observed := a.loader.ProvisionalFS(bootstrap)
		view, fingerprint, err := gittree.New(
			ctx, nil, plumbing.ZeroHash,
			gittree.ViewOptions{
				Mode: mode, Current: current, CurrentObserved: observed,
				CurrentContent: bootstrap.Content, Ignore: ignore, Sparse: sparse, Directory: directory,
			},
		)
		if err != nil {
			return nil, sourceViewKey{}, err
		}
		input, identity = view, fingerprint
	}
	label = a.checkoutMount(candidate, input, label)
	var artifact *store.SourceArtifact
	if label == repoRoot {
		artifact = bootstrap.WithSourceView(input)
	} else {
		artifact = bootstrap.WithReads(bootstrap.Reads)
		artifact.Key = ""
	}
	artifact.Kind, artifact.URL, artifact.FS = id.Kind, "file://"+repoRoot, input
	artifact.ContentFingerprint = gittree.ContentFingerprint
	artifact.Provider, artifact.Content = provider, identity
	artifact.Warnings = nil
	artifact.LocalPath, artifact.LocalRoot = label, bootstrap.OriginPath(repoRoot)
	if directory != "" {
		artifact.LocalRoot = filepath.Join(artifact.LocalRoot, filepath.FromSlash(directory))
	} else if label == repoRoot && provider == store.ProviderInput {
		artifact.LocalRoot = bootstrap.LocalRoot
	}
	_, sourceIgnoreErr := fs.Stat(bootstrap.FS, ".sourceignore")
	declaredMembership := ignore != "" || len(sparse) != 0 || recurse
	if directory != "" || mode != gittree.Source || declaredMembership ||
		!errors.Is(sourceIgnoreErr, fs.ErrNotExist) {
		artifact.Extent = store.ExtentFiltered
	}
	return artifact, key, ctx.Err()
}

func (a *Admission) checkoutMount(candidate *entryResolution, input fs.FS, alias string) string {
	id := candidate.object.Named()
	if id != manifest.BootstrapSourceID || candidate.projected || candidate.checkoutSubdirectory() != "" {
		return alias
	}
	root := candidate.input.LocalPath
	// A view must retain the entry and its authored source declaration to replace the checkout mount.
	if path := a.entryPath(); filepath.IsLocal(path) {
		entry, err := fs.Stat(input, path)
		if err != nil || !entry.IsDir() {
			return alias
		}
	}
	if a.loader == nil {
		return root
	}
	record, _ := a.loader.Index.Lookup(id)
	if record.File == "" {
		return root
	}
	if a.loader.HidesOtherDeclaration(id, record.Path, input) {
		return alias
	}
	file, _ := candidate.input.SourcePath(root, record.File)
	if _, err := fs.Stat(input, file); err != nil {
		return alias
	}
	return root
}
