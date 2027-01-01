package kustomize

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"sigs.k8s.io/kustomize/api/resmap"

	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	kustomizestate "github.com/home-operations/flate/internal/engine/kustomize/krusty"
	"github.com/home-operations/flate/internal/engine/kustomize/kustomizeinput"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/pkg/manifest"
)

// RenderRequest carries the authoritative source and its mount label. Label is
// metadata and need not name an existing host path.
type RenderRequest struct {
	Preparation      *Preparation                `json:"-"`
	EntryOccurrences []EntryOccurrence           `json:"-"`
	LocalInputs      *kustomizeinput.LocalInputs `json:"-"`
	// Work borrows stage counters from this render execution.
	Work *manifest.RenderWork `json:"-"`
	// HeldSlot is TreeCache's borrowed service when this render holds its slot.
	// Standalone callers leave it nil.
	HeldSlot *task.Service `json:"HeldSlot"`
	// Source.FS supplies content; nil Source or FS is unavailable.
	// Empty Source.Content denotes mutable content validated on every cache hit.
	Source *store.SourceArtifact `json:"Source"`
	// Label mounts source content in kyaml; empty uses Source.LocalPath.
	Label string `json:"Label"`
	// SubPath selects the source directory to build.
	SubPath string `json:"SubPath"`
	// Spec is the prepared Flux Kustomization; nil builds without a Flux owner.
	Spec                        *manifest.Kustomization       `json:"Spec"`
	UncertainSubstitutionInputs bool                          `json:"UncertainSubstitutionInputs"`
	UnreadableSubstitutions     map[string]manifest.Reference `json:"-"`

	// StrictSubstitutions binds undefined-variable handling to accepted history.
	StrictSubstitutions bool `json:"StrictSubstitutions"`
	// SkipKinds binds the effective emitted-kind policy to accepted history.
	SkipKinds []string `json:"SkipKinds"`
}

// Render returns unstamped renderer documents from an admitted source and a private overlay.
// Generated files never mutate the source. Cancellation is checked around the
// upstream build, which does not accept a context.
//
//nolint:gocritic // Preserve the existing value API and its snapshot semantics.
func Render(
	ctx context.Context,
	cache *TreeCache,
	req RenderRequest,
	retry sourcecache.RetryConfig,
) ([]manifest.DocOccurrence, *manifest.RenderReceipt, error) {
	prepared, err := cache.prepareRender(ctx, &req)
	if err != nil {
		return nil, nil, err
	}
	prepared.retry = retry
	if req.Spec != nil {
		prepared.maxAge = req.Spec.Interval.Duration
	}
	var result renderResult

	blobKey := sourcecache.BlobKey{
		Content: prepared.key,
		Render:  sourcecache.RenderPending,
		Lookups: prepared.addresses,
		Validate: func(ctx context.Context, generation fs.FS) (bool, error) {
			return prepared.validate(ctx, cache, &result, generation)
		},
	}
	acquire := func() {
		_, _, _, err = cache.owner.Blob(
			ctx,
			blobKey,
			&sourcecache.Policy{MaxAge: sourcecache.Forever, Work: req.Work.Pending(), HistoryWork: req.Work.History()},
			func(ctx context.Context, w sourcecache.ProducerInput) (sourcecache.ProducerResult, error) {
				if valid, replayErr := prepared.replayLocal(ctx, cache, &result); valid || replayErr != nil {
					return sourcecache.ProducerResult{}, replayErr
				}
				return prepared.produce(ctx, cache, &result, w)
			},
		)
	}
	if req.HeldSlot != nil {
		req.HeldSlot.YieldSlot(acquire)
	} else {
		acquire()
	}
	if err != nil {
		return nil, nil, err
	}
	return result.docs, result.receipt, nil
}

// Preparation MUST remain owned by one logical render consumer until transfer or retirement.
type Preparation struct {
	failure        *localPreparationFailure
	decoded        *decodedRender
	shaping        *preparedShaping
	cache          *sourcecache.Cache
	spec           *manifest.Kustomization
	source         *store.SourceArtifact
	label, subPath string
	policyKey      string
	complete       bool
	lower          fs.FS
	root, key      string
	binding        sourcecache.RenderBinding[renderPolicy]
	lookups        sourcecache.RenderLookups
}

func (p *Preparation) immutable() bool {
	_, references := p.lower.(*gittree.ReferenceTree)
	return p.source.Content != "" && !references
}

type localPreparationFailure struct {
	source *store.SourceArtifact
	files  map[string]string
	decode *generatedInputError
}

// Matches MUST NOT grant publication authority or validate current source bytes.
func (p *Preparation) Matches(cache *TreeCache, request *RenderRequest) bool {
	if p == nil || !p.complete {
		return false
	}
	owner := kustomizeinput.SamePreparationDeclaration(p.spec, request.Spec)
	policy := p.binding.Policy.Strict == request.StrictSubstitutions &&
		slices.Equal(p.binding.Policy.Skip, request.SkipKinds)
	location := p.label == request.Label && p.subPath == request.SubPath
	if request.Source != nil {
		location = location && p.policyKey == gittree.PolicyKey(inputprojection.Authored(request.Source).FS)
	}
	return cache != nil && p.cache == cache.owner && owner && policy && location
}

type renderRequest struct {
	Preparation

	request   RenderRequest
	retry     sourcecache.RetryConfig
	maxAge    time.Duration
	addresses *sourcecache.RenderLookups
}

func (c *TreeCache) prepareRender(ctx context.Context, req *RenderRequest) (*renderRequest, error) {
	work := req.Work.Preparation()
	var err error
	switch {
	case c == nil:
		err = manifest.NewError(manifest.ErrInput, nil, "incomplete render request")
	case ctx.Err() != nil:
		err = ctx.Err()
	case req.Source == nil || req.Source.FS == nil:
		err = manifest.NewError(manifest.ErrInput, nil, "source artifact content unavailable")
	}
	if err != nil {
		work.Add(&manifest.WorkCounts{Attempts: 1, OwnerPrepares: 1})
		work.Finish(err)
		return nil, err
	}
	lower := req.Source.FS
	authored := inputprojection.Authored(req.Source)
	root, err := renderRoot(req)
	var references []string
	if err == nil && len(c.ReferenceRoots) != 0 {
		var mounted *gittree.ReferenceTree
		mounted, err = gittree.MountReferences(authored, lower, c.ReferenceRoots)
		if mounted != nil {
			lower, root, references = mounted, filepath.Join(mounted.Root, mounted.Checkout), c.ReferenceRoots
		}
	}
	policyKey := gittree.PolicyKey(authored.FS)
	if err != nil {
		work.Add(&manifest.WorkCounts{Attempts: 1, OwnerPrepares: 1})
		work.Finish(err)
		return nil, manifest.NewError(manifest.ErrInput, err, "")
	}
	previous, key := req.Preparation, ""
	if previous.Matches(c, req) && previous.root == root && previous.policyKey == policyKey {
		if policyKey != "" && previous.source.Content == "" && req.Source.Content == "" ||
			previous.source.SameMaterial(
				req.Source,
				store.ArtifactContent|store.ArtifactRevision|store.ArtifactOrigin,
			) {
			key = previous.key
		}
	}
	var prepared Preparation
	if key != "" {
		prepared = *previous
		prepared.lower = lower
	} else {
		work.Add(&manifest.WorkCounts{Attempts: 1, OwnerPrepares: 1})
		key = renderKey(req, root, policyKey, references...)
		work.Finish(nil)
		prepared = Preparation{
			cache: c.owner, label: req.Label, subPath: req.SubPath,
			policyKey: policyKey,
			lower:     lower, root: root, key: key,
		}
	}
	req.Work.Fingerprint(key)
	prepared.bindSource(req)
	request := &renderRequest{Preparation: prepared, request: *req}
	request.addresses = &request.Preparation.lookups
	if previous != nil {
		*previous = prepared
		request.addresses = &previous.lookups
	}
	return request, nil
}

const defaultRenderLabel = string(filepath.Separator) + "flate-source"

func renderRoot(req *RenderRequest) (string, error) {
	root, err := filepath.Abs(cmp.Or(req.Label, req.Source.LocalPath, defaultRenderLabel))
	if err != nil {
		return "", fmt.Errorf("source label: %w", err)
	}
	return root, nil
}

type renderPaths struct {
	source   *store.SourceArtifact
	mount    string
	explicit bool
}

func (r *RenderRequest) diagnosticPaths(mount string) renderPaths {
	return renderPaths{source: r.Source, mount: mount, explicit: r.Label != ""}
}

func (p renderPaths) root() string {
	if p.explicit {
		return p.mount
	}
	checkout := p.source.OriginPath(p.mount)
	return p.source.DiagnosticRoot(checkout, defaultRenderLabel)
}

func (p renderPaths) file(path string) string {
	return projectBuildPath(path, p.mount, p.root())
}

func (p *Preparation) bindSource(req *RenderRequest) {
	source := manifest.BootstrapSourceID
	if req.Spec != nil {
		source = req.Spec.EffectiveSourceID()
	}
	skip := p.binding.Policy.Skip
	if !p.complete {
		skip = slices.Clone(req.SkipKinds)
	}
	p.binding.Policy = renderPolicy{Strict: req.StrictSubstitutions, Skip: skip}
	p.binding.Refresh(p.key, source, req.Source)
	p.spec, p.source = req.Spec, req.Source
	p.complete = true
}

// Mutable files are validated by the read set; immutable generations are part
// of the render content. Filesystem handles and retry/storage policy are never encoded.
func renderKey(incoming *RenderRequest, root, policyKey string, references ...string) string {
	req := *incoming
	if len(references) == 0 && req.Label == "" && req.Source.CompleteCheckout() {
		root = req.Source.OriginPath(root)
	}
	var immutable any
	if req.Source.Content != "" {
		immutable = req.Source.Input(store.ArtifactContent)
	}
	var spec any
	if req.Spec != nil {
		spec = req.Spec.Content(nil, nil, false)
	}
	return manifest.Fingerprint(struct {
		Spec       any      `json:"Spec"`
		SourceRoot string   `json:"SourceRoot"`
		SubPath    string   `json:"SubPath"`
		Policy     string   `json:"Policy"`
		Immutable  any      `json:"Immutable"`
		References []string `json:",omitempty"`
	}{spec, root, req.SubPath, policyKey, immutable, references})
}

// RenderInputs returns source-relative observed paths and whether each read excludes descendants.
func RenderInputs(receipt *manifest.RenderReceipt) map[string]bool {
	if receipt == nil {
		return nil
	}
	//nolint:errcheck // This cache stores only the exact concrete type asserted at this boundary.
	frame := receipt.Value().(renderFrame)
	inputs := make(
		map[string]bool,
		len(frame.Header.Reads.Files)+len(frame.Header.Reads.Dirs)+len(frame.Header.Reads.Nodes),
	)
	for _, item := range frame.Header.Reads.Files {
		inputs[item.Path] = true
	}
	for _, item := range frame.Header.Reads.Nodes {
		inputs[item.Path] = item.Kind == kindFile
	}
	for _, item := range frame.Header.Reads.Dirs {
		inputs[item.Path] = false
	}
	return inputs
}

type renderResult struct {
	docs    []manifest.DocOccurrence
	receipt *manifest.RenderReceipt
}

func (r *renderRequest) validate(
	ctx context.Context,
	cache *TreeCache,
	result *renderResult,
	generation fs.FS,
) (bool, error) {
	result.receipt = nil
	frame, decoded, readFileErr := r.request.Preparation.readFrame(ctx, generation)
	if readFileErr != nil || !decoded {
		return false, readFileErr
	}
	valid, err := r.validateFrame(ctx, cache, result, &frame)
	// A rejected generation can also be the one retained by this preparation.
	if !valid && r.decoded != nil && r.decoded.identity == sourcecache.AcquisitionIdentity(generation) {
		r.decoded = nil
	}
	return valid, err
}

func (r *renderRequest) validateFrame(
	ctx context.Context, cache *TreeCache, result *renderResult, frame *renderFrame,
) (bool, error) {
	read := func(header renderHeader) (bool, error) {
		return header.Reads.stillValid(
			ctx,
			cache,
			&treeFS{lower: r.lower, retry: r.retry, maxAge: r.maxAge, work: r.request.Work.Attribution()},
			r.immutable(),
		)
	}
	validated, err := renderDomain.Validate(ctx, frame, &r.binding, sourcecache.RenderCheck[renderHeader]{
		Header: read,
	})
	if err != nil || !validated.Valid {
		return false, err
	}
	result.docs = validated.Documents
	frame.Lookup = r.addresses.Accepted(r.key)
	result.receipt = renderDomain.Receipt(*frame)
	return true, nil
}

// Paired trees can displace a local frame under the same mutable key.
func (r *renderRequest) replayLocal(ctx context.Context, cache *TreeCache, result *renderResult) (bool, error) {
	if r.decoded == nil || len(r.decoded.frame.Header.Reads.Remotes) != 0 {
		return false, nil
	}
	frame := r.decoded.frame
	work := r.request.Work.Pending().Validate()
	work.Add(&manifest.WorkCounts{Attempts: 1})
	valid, err := r.validateFrame(ctx, cache, result, &frame)
	work.Finish(err)
	if valid {
		r.request.Preparation.decoded = r.decoded
	}
	return valid, err
}

func (r *renderRequest) produce(
	ctx context.Context,
	cache *TreeCache,
	result *renderResult,
	w sourcecache.ProducerInput,
) (sourcecache.ProducerResult, error) {
	source := r.request.Source
	immutable := r.immutable()
	prior := r.failure
	if prior != nil && (ctx.Err() != nil || !prior.source.Reads.Valid() || !source.Reads.Valid()) {
		prior = nil
	}
	if immutable && prior != nil && prior.source.SameMaterial(source, store.ArtifactContent) {
		return sourcecache.ProducerResult{}, r.request.diagnosticPaths(r.root).generationError(prior.decode)
	}
	rec := newReadSet(r.root)
	rec.immutable = immutable
	memFS := newTreeFS(r.lower, r.root, rec)
	if !immutable && prior != nil && prior.files != nil {
		memFS.generationFailure = prior
	}
	memFS.work = r.request.Work.Attribution()
	memFS.retry = r.retry
	memFS.maxAge = r.maxAge
	files, err := prepareFilesAndPreflight(ctx, &r.request, memFS, cache)
	if retained := r.request.Preparation; retained != nil {
		retained.failure = nil
		decode, invalidInput := errors.AsType[*generatedInputError](err)
		cacheable := invalidInput && (immutable || decode.scanPath != "")
		if cacheable && ctx.Err() == nil && source.Reads.Valid() {
			retained.failure = &localPreparationFailure{source: source, decode: decode}
			if !immutable {
				retained.failure.files = rec.files
			}
		}
	}
	if err != nil {
		return sourcecache.ProducerResult{}, err
	}
	var cleanedAbsErr error
	result.docs, cleanedAbsErr = r.buildDocuments(ctx, memFS, files, false)
	if cleanedAbsErr != nil {
		return sourcecache.ProducerResult{}, cleanedAbsErr
	}
	if manifest.DocumentFailure(result.docs) != nil {
		// Incomplete renders MUST fail frame validation to preserve each caller's local output.
		//nolint:nilerr // Incomplete render output must reject cache publication without failing the local result.
		return sourcecache.ProducerResult{}, nil
	}
	payload, cleanedAbsErr := manifest.EncodeRender(result.docs)
	if cleanedAbsErr != nil {
		return sourcecache.ProducerResult{}, cleanedAbsErr
	}
	frame := renderFrame{
		Key: r.key, Binding: r.binding.Fingerprint(), Output: payload,
		Header: renderHeader{Reads: rec.snapshot()},
	}
	return sourcecache.ProducerResult{}, renderDomain.WritePending(ctx, w, &frame)
}

type buildFiles struct {
	control, dir string
}

func prepareFilesAndPreflight(
	ctx context.Context, req *RenderRequest, memFS *treeFS, cache *TreeCache,
) (buildFiles, error) {
	if inputs := req.LocalInputs; inputs.Matches(req.Spec, req.Source) && inputs.Usable &&
		inputs.MatchesRenderCoordinates(memFS.root, req.SubPath) && req.Source.Content != "" {
		if err := writeGeneratedManifest(
			memFS,
			&generatedManifest{path: inputs.GeneratedPath, data: inputs.Generated},
		); err != nil {
			return buildFiles{}, err
		}
		w := inputWalk{cache: cache, fs: memFS, parsed: inputs.Controls}
		return buildFiles{control: inputs.GeneratedPath, dir: inputs.Dir}, w.preflight(ctx, inputs.Dir)
	}
	w := inputWalk{cache: cache, fs: memFS}
	files, _, err := w.prepare(ctx, req)
	return files, err
}

func buildDirectory(memFS *treeFS, subPath string) (string, error) {
	root := memFS.mount(sourceReadPath(memFS.lower, "."))
	dir := root + string(filepath.Separator) + strings.TrimLeft(subPath, "/")
	canonical, file, err := memFS.CleanedAbs(dir)
	if err != nil {
		return "", manifest.NewError(
			manifest.ErrInput,
			fmt.Errorf("kustomization path is not a directory: %s: %w", subPath, err),
			"",
		)
	}
	if file != "" {
		return "", manifest.NewError(
			manifest.ErrInput, nil, fmt.Sprintf("kustomization path is not a directory: %s", subPath),
		)
	}
	return canonical.String(), nil
}

func (r *renderRequest) buildDocuments(
	ctx context.Context,
	memFS *treeFS,
	files buildFiles,
	inputOrder bool,
) ([]manifest.DocOccurrence, error) {
	subPath := r.request.SubPath
	if errErr := ctx.Err(); errErr != nil {
		return nil, errErr
	}
	if !inputOrder && slog.Default().Enabled(ctx, slog.LevelDebug) {
		slog.Debug("kustomize: build", "path", subPath)
	}
	work := r.request.Work.Engine(manifest.WorkKustomize, r.key)
	work.Add(&manifest.WorkCounts{Attempts: 1})
	rm, cleanedAbsErr := func() (resmap.ResMap, error) {
		kustomizestate.BuildMutex.Lock()
		defer kustomizestate.BuildMutex.Unlock()
		return kustomizestate.Build(memFS, files.dir, inputOrder)
	}()
	work.Finish(cleanedAbsErr)
	if cleanedAbsErr != nil {
		return nil, r.buildFailure(memFS, files, cleanedAbsErr)
	}
	// Label scalar spelling MUST survive Kustomize's conversion.
	if r.request.Spec != nil && r.request.Spec.EmissionPolicy().StringLabels {
		if err := normalizeRenderedLabels(rm); err != nil {
			return nil, err
		}
	}
	if errErr2 := ctx.Err(); errErr2 != nil {
		return nil, errErr2
	}

	out, err := rm.AsYaml()
	if err != nil {
		return nil, fmt.Errorf("kustomize render %s: %w", subPath, err)
	}
	return manifest.DecodeDocs(bytes.NewReader(out), manifest.RequiredDocuments)
}

func (r *renderRequest) buildFailure(memFS *treeFS, files buildFiles, buildErr error) error {
	prefix := "kustomize build " + r.request.SubPath + ": "
	cause := fmt.Errorf("%s%w", prefix, buildErr)
	paths := r.request.diagnosticPaths(memFS.root)
	built := manifest.NewError(manifest.ErrFlux, cause, paths.buildMessage(prefix, buildErr))
	if !isDuplicateIDError(buildErr) {
		return built
	}

	readFileData, readErr := memFS.ReadFile(files.control)
	if readErr != nil {
		return readErr
	}
	if attr := duplicateProducers(memFS, files.dir, r.request.SubPath, readFileData); attr != "" {
		return fmt.Errorf(
			"%w\n%s\nselect an individual overlay with -p",
			built,
			attr,
		)
	}
	return built
}

func (p renderPaths) buildMessage(prefix string, err error) string {
	return prefix + projectBuildPath(err.Error(), p.mount, p.root())
}

func projectBuildPath(message, mount, root string) string {
	return strings.ReplaceAll(message, mount, root)
}

func isDuplicateIDError(err error) bool {
	// Kustomize's resWrangler.Append returns an untyped duplicate-ID error.
	return strings.Contains(err.Error(), "already registered id")
}

func normalizeRenderedLabels(rm resmap.ResMap) error {
	for i := range rm.Size() {
		r := rm.GetByIndex(i)
		if setLabelsErr := r.SetLabels(r.GetLabels()); setLabelsErr != nil {
			return manifest.NewError(
				manifest.ErrInput,
				fmt.Errorf("normalize labels: %w", setLabelsErr),
				"",
			)
		}
	}
	return nil
}
