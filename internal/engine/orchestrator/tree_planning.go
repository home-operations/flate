package orchestrator

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/controllers/base"
	sourcectrl "github.com/home-operations/flate/internal/engine/controllers/source"
	"github.com/home-operations/flate/internal/engine/discovery"
	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *Invocation) prepareTrees(
	ctx context.Context,
	trees []Tree,
	inputs *source.HTTPInputs,
) ([]Tree, error) {
	trees = slices.Clone(trees)
	slices.SortFunc(trees, func(a, b Tree) int { return a.ID.Compare(b.ID) })
	if err := prepareTreeInputs(ctx, trees, r.Config); err != nil {
		return trees, err
	}
	// Each cluster has at most one adjacent base/head pair. Both sides must
	// compare the same filtered inputs, even when one checkout contains the other.
	for i := 1; i < len(trees); i++ {
		baseTree, headTree := &trees[i-1], &trees[i]
		if baseTree.ID.Cluster != headTree.ID.Cluster {
			continue
		}
		baseRoot := cmp.Or(baseTree.Input.LocalRoot, baseTree.Input.LocalPath)
		headRoot := cmp.Or(headTree.Input.LocalRoot, headTree.Input.LocalPath)
		if baseRoot != headRoot {
			baseTree.Input = gittree.ExcludeDirectory(baseTree.Input, headRoot)
			headTree.Input = gittree.ExcludeDirectory(headTree.Input, baseRoot)
		}
		baseTree.BaseInput, headTree.BaseInput = headTree.Input, baseTree.Input
	}
	changes := make(map[[2]*store.SourceArtifact]*change.Set)
	for i := range trees {
		if err := prepareTreeChanges(ctx, &trees[i], changes); err != nil {
			return trees, err
		}
	}
	expanded, err := r.prepareTreeEntries(ctx, trees, inputs)
	if err != nil {
		return trees, err
	}
	if err := ValidateTrees(expanded); err != nil {
		return trees, manifest.NewError(
			manifest.ErrInput,
			err,
			err.Error()+"; select distinct input paths for the entry directories",
		)
	}
	return pairTreeSides(expanded), nil
}

func prepareTreeSourceRoots(trees []Tree, input []string) (map[manifest.TreeID]*discovery.PreparedSourceRoots, error) {
	if len(input) == 0 {
		return nil, nil
	}
	statements, err := discovery.ParseSourceRoots(input)
	if err != nil {
		return nil, err
	}
	headRoots := make(map[manifest.ClusterID]string)
	for _, tree := range trees {
		if tree.ID.Side == manifest.TreeHead {
			headRoots[tree.ID.Cluster] = tree.Input.LocalPath
		}
	}
	byRoot := make(map[string]*discovery.PreparedSourceRoots)
	byTree := make(map[manifest.TreeID]*discovery.PreparedSourceRoots, len(trees))
	for i := range trees {
		tree := &trees[i]
		root := cmp.Or(headRoots[tree.ID.Cluster], tree.Input.LocalPath)
		prepared, ok := byRoot[root]
		if !ok {
			prepared, err = statements.Prepare(root)
			if err != nil {
				return nil, &treeError{id: tree.ID, err: err}
			}
			byRoot[root] = prepared
		}
		byTree[tree.ID] = prepared
	}
	return byTree, nil
}

func (r *Invocation) validateSourceRoots() {
	if r.sourceEvidence == nil {
		return
	}
	failure := discovery.ValidateSourceRoots(r.sourceEvidence)
	r.sourceEvidence = nil
	if failure == nil {
		return
	}
	result := &r.results[0]
	for i := range r.results {
		if candidate := &r.results[i]; candidate.ID.Side == manifest.TreeHead && !candidate.Absent {
			result = candidate
			break
		}
	}
	result.Err = errors.Join(result.Err, &treeError{
		id: result.ID, err: failure, attributed: len(r.results) > 1,
	})
}

func (r *Invocation) prepareTreeEntries(
	ctx context.Context,
	trees []Tree,
	inputs *source.HTTPInputs,
) ([]Tree, error) {
	sourceRoots, err := prepareTreeSourceRoots(trees, r.Config.SourceRoots)
	if err != nil {
		return nil, err
	}
	entries := make([][]discovery.Entry, len(trees))
	failures := make([]error, len(trees))
	var wg sync.WaitGroup
	for i, tree := range trees {
		wg.Go(func() {
			var err error
			entries[i], err = r.planTree(ctx, &tree, inputs, sourceRoots[tree.ID])
			if err != nil {
				failures[i] = &treeError{id: tree.ID, err: err}
			}
		})
	}
	wg.Wait()
	if err := errors.Join(failures...); err != nil {
		return nil, err
	}
	return r.expandTreeEntries(trees, entries, sourceRoots), nil
}

func (r *Invocation) expandTreeEntries(
	trees []Tree, entries [][]discovery.Entry, sourceRoots map[manifest.TreeID]*discovery.PreparedSourceRoots,
) []Tree {
	labels := map[manifest.ClusterID]map[manifest.ClusterID]manifest.ClusterID{}
	for i, tree := range trees {
		if labels[tree.ID.Cluster] == nil {
			labels[tree.ID.Cluster] = map[manifest.ClusterID]manifest.ClusterID{}
		}
		for _, entry := range entries[i] {
			labels[tree.ID.Cluster][entry.ID] = entry.ID
		}
	}
	for i, tree := range trees {
		automatic := tree.ID.Cluster == "." && tree.Path == tree.RepoRoot && len(labels[tree.ID.Cluster]) > 1
		if len(entries[i]) == 1 && !automatic {
			labels[tree.ID.Cluster][entries[i][0].ID] = tree.ID.Cluster
		}
	}
	var expanded []Tree
	if sourceRoots != nil {
		r.sourceRoots = make(map[manifest.TreeID]*discovery.PreparedSourceRoots)
	}
	for i, tree := range trees {
		for j := range entries[i] {
			entry := &entries[i][j]
			current := tree
			current.ID.Cluster = labels[tree.ID.Cluster][entry.ID]
			current.bindEntry(entry)
			if roots := sourceRoots[tree.ID]; roots != nil {
				r.sourceRoots[current.ID] = roots
			}
			expanded = append(expanded, current)
		}
	}
	slices.SortFunc(expanded, func(a, b Tree) int { return a.ID.Compare(b.ID) })
	return expanded
}

func (tr *Tree) bindEntry(entry *discovery.Entry) {
	if tr.Input == tr.BaseInput {
		tr.BaseInput = entry.Input
	}
	tr.Path, tr.Input, tr.entry = entry.Path, entry.Input, entry
}

func (r *Invocation) planTree(
	ctx context.Context,
	tree *Tree,
	inputs *source.HTTPInputs,
	sourceRoots *discovery.PreparedSourceRoots,
) ([]discovery.Entry, error) {
	cfg := r.Config
	request := cfg.Selection
	request.Changed = request.Changed || tree.ExternalChanges != nil
	st := store.New()
	st.SetWorkTree(tree.work.Scope().Identity().Tree, tree.work.Scope())
	declarations := loader.New(st)
	defer declarations.Close()
	declarations.Options.Missing = cfg.missing
	trees := kustomize.NewTreeCache(cfg.Cache, inputs, r.budget)
	session, err := discovery.Begin(ctx, discovery.Config{
		Store: st, Cache: cfg.Cache, Loader: declarations, Trees: trees,
		PrepareDocuments: base.PrepareDocuments,
		Work:             tree.work.Scope(), Projections: cfg.projections,
		Declarations: cfg.Supply, Selection: request, Changes: tree.ExternalChanges,
		Path: tree.Path, RepoRoot: tree.RepoRoot, SelfURLs: tree.SelfURLs, Input: tree.Input,
		PreparedSourceRoots: sourceRoots,
		RemoteInputs:        inputs, RemoteRetry: cfg.SourceRetry,
		StrictSubstitutions: cfg.StrictSubstitutions, SkipKinds: cfg.HelmOptions.SkipKinds,
	})
	if err != nil {
		return nil, err
	}
	defer session.Close()
	controller := sourcectrl.New(st, r.budget, cfg.Cache)
	for _, kind := range []string{manifest.KindGitRepository, manifest.KindBucket, manifest.KindOCIRepository, manifest.KindHelmChart} {
		controller.Fetchers[kind] = nil
	}
	configureSourceFetchers(controller, cfg, trees)
	planning := Orchestrator{
		store:     st,
		loader:    declarations,
		src:       controller,
		admission: session.Admission(),
		cfg:       treeConfig{Config: *cfg},
	}
	planning.configureSources(true, true)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := reconcileConstruction(ctx, session.PendingSources(), controller, r.budget); err != nil {
			return nil, err
		}
		entries, err := session.Plan(ctx)
		if entries != nil || err != nil {
			return entries, err
		}
	}
}
