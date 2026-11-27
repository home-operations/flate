package loader

import (
	"cmp"
	"context"
	"hash/maphash"
	"path"
	"slices"
	"sync/atomic"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/kustomize/kustomizeinput"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type referenceFootprintKey struct {
	input  store.ArtifactInput
	reader manifest.NamedResource
	chart  string
}

type referenceFootprint struct {
	next  *referenceFootprint
	key   referenceFootprintKey
	input *store.SourceArtifact
	spec  *manifest.Kustomization
	local *kustomizeinput.LocalInputs
	paths selection.SourceReadPaths
}

type captureReferenceInputs func(context.Context, *store.SourceArtifact, *manifest.Kustomization, string) *kustomizeinput.LocalInputs

type referenceFootprints struct {
	store   *store.Store
	buckets [64]atomic.Pointer[referenceFootprint]
}

type referenceDeclaration struct {
	object    manifest.BaseManifest
	charts    []manifest.Reference
	published bool
}

type referenceView struct {
	footprints   *referenceFootprints
	declarations map[manifest.NamedResource]referenceDeclaration
}

type referencePair struct {
	local, peer referenceView
	capture     captureReferenceInputs
}

// A peer MUST retain its published footprints after the source loader closes.
func (l *Loader) footprints() *referenceFootprints {
	if current := l.readFootprints.Load(); current != nil {
		return current
	}
	current := &referenceFootprints{store: l.Store}
	if l.readFootprints.CompareAndSwap(nil, current) {
		return current
	}
	return l.readFootprints.Load()
}

// BindReferenceReads borrows both censuses at the construction boundary.
func BindReferenceReads(ctx context.Context, pair [2]*Loader, changes *change.Set, capture captureReferenceInputs) {
	if !changes.Paired() {
		return
	}
	var views [2]referenceView
	for side := manifest.TreeBase; side <= manifest.TreeHead; side++ {
		l := pair[side]
		sources := map[manifest.NamedResource]*store.SourceArtifact{}
		for source := range changes.Sources() {
			if !changes.GeneratedSource(source, side) {
				continue
			}
			delta, inputs, _ := changes.ForSource(source)
			if delta.Len() != 0 && inputs[side] != nil && inputs[side].FS != nil {
				sources[source] = inputs[side]
			}
		}
		views[side] = referenceView{
			footprints: l.footprints(), declarations: l.captureIndexedReferences(ctx, sources, capture),
		}
	}
	for side, l := range pair {
		l.referencePair.Store(&referencePair{local: views[side], peer: views[1-side], capture: capture})
	}
}

func (l *Loader) captureIndexedReferences(
	ctx context.Context, sources map[manifest.NamedResource]*store.SourceArtifact, capture captureReferenceInputs,
) map[manifest.NamedResource]referenceDeclaration {
	if len(sources) == 0 {
		return nil
	}
	reads := l.footprints()
	declarations := make(map[manifest.NamedResource]referenceDeclaration)
	for id := range l.Index.Records {
		structural := id.KindInfo().Structural
		record := l.Index.Records[id]
		readsChartSource := slices.ContainsFunc(record.Refs, func(ref manifest.NamedResource) bool {
			return sources[ref] != nil
		})
		if !structural && !readsChartSource {
			continue
		}
		object := reads.reader(id, structural)
		published := object != nil
		if object == nil {
			object = cmp.Or(l.AdmissionCandidate(id).Obj, record.Declaration)
		}
		if object == nil {
			object = l.CatalogObject(id)
		}
		declaration := referenceDeclaration{object: object, published: published}
		if structural {
			spec, source := localReferenceRecipe(object)
			if input := sources[source]; input != nil && input.Content != "" {
				reads.readFootprint(ctx, &referenceFootprint{
					key: referenceFootprintKey{reader: id}, spec: spec, input: input,
				}, capture)
			}
		}
		if readsChartSource {
			declaration.charts = l.captureIndexedCharts(ctx, id, declaration, sources)
		}
		declarations[id] = declaration
	}
	return declarations
}

func (l *Loader) captureIndexedCharts(
	ctx context.Context, id manifest.NamedResource,
	declaration referenceDeclaration, sources map[manifest.NamedResource]*store.SourceArtifact,
) []manifest.Reference {
	evidence := selection.ReferenceEvidence{ReadAuthored: true}
	if declaration.published {
		evidence.Incoming = declaration.object
	}
	reads := l.footprints()
	var charts []manifest.Reference
	l.WalkReferences(id, evidence, func(ref manifest.Reference) bool {
		if !ref.BindsSource() || ref.ChartPath == "" {
			return true
		}
		charts = append(charts, ref)
		input := sources[ref.NamedResource]
		if input != nil && input.Content != "" {
			reads.chartReference(ctx, input, ref.ChartPath)
		}
		return true
	})
	return charts
}

// ReadReference borrows the files and subtrees for one accepted reference input.
func (l *Loader) ReadReference(ctx context.Context, req *selection.SourceReadRequest) selection.SourceReadPaths {
	ref, input := req.Reference, req.Input
	pair := l.referencePair.Load()
	if !ref.BindsSource() || (!ref.ReadsSourceTree() && ref.ChartPath == "") {
		return selection.SourceReadPaths{}
	}
	if ctx.Err() != nil || !input.Available() {
		return selection.SourceReadPaths{Handled: true}
	}
	current := referenceView{footprints: l.footprints()}
	peer := req.Peer && pair != nil
	if pair != nil {
		current = pair.local
		if peer {
			current = pair.peer
		}
	}
	if ref.ChartPath != "" {
		if peer {
			return current.peerChartReference(ctx, req)
		}
		return current.footprints.chartReference(ctx, input, ref.ChartPath)
	}
	if pair == nil {
		return selection.SourceReadPaths{Handled: true}
	}
	return current.kustomizeReference(ctx, req, pair.capture, peer)
}

func (v *referenceView) kustomizeReference(
	ctx context.Context, req *selection.SourceReadRequest, capture captureReferenceInputs, peer bool,
) selection.SourceReadPaths {
	object, indexed := v.readerDeclaration(req, peer)
	if object == nil {
		return selection.SourceReadPaths{Handled: true, Complete: !indexed}
	}
	spec, source := localReferenceRecipe(object)
	if spec == nil {
		return selection.SourceReadPaths{}
	}
	if source == (manifest.NamedResource{}) || source != req.Reference.NamedResource {
		return selection.SourceReadPaths{Handled: true, Complete: true}
	}
	return v.footprints.readFootprint(ctx, &referenceFootprint{
		key: referenceFootprintKey{reader: req.Reader}, spec: spec, input: req.Input,
	}, capture)
}

func (v *referenceView) readerDeclaration(req *selection.SourceReadRequest, peer bool) (manifest.BaseManifest, bool) {
	object := req.Declaration
	if peer || object == nil {
		object = v.footprints.reader(req.Reader, true)
	}
	if object != nil {
		return object, true
	}
	indexed, found := v.declarations[req.Reader]
	if indexed.published {
		return nil, true
	}
	return indexed.object, found
}

func (c *referenceFootprints) reader(id manifest.NamedResource, structural bool) manifest.BaseManifest {
	if structural {
		return c.store.GetObject(id)
	}
	return c.store.GetDeclaration(id)
}

func localReferenceRecipe(object manifest.BaseManifest) (*manifest.Kustomization, manifest.NamedResource) {
	spec, _ := object.(*manifest.Kustomization)
	if spec == nil || spec.IsFragment() {
		return spec, manifest.NamedResource{}
	}
	source := spec.EffectiveSourceID()
	return spec, source
}

func (v *referenceView) peerChartReference(
	ctx context.Context,
	req *selection.SourceReadRequest,
) selection.SourceReadPaths {
	ref := req.Reference
	peer := v.footprints.reader(req.Reader, false)
	indexed, found := v.declarations[req.Reader]
	if peer == nil {
		if !found {
			return v.footprints.chartReference(ctx, req.Input, ref.ChartPath)
		}
		if indexed.published || indexed.object == nil && len(indexed.charts) == 0 {
			return selection.SourceReadPaths{Handled: true}
		}
	}
	references := slices.Values(indexed.charts)
	if peer != nil && (!indexed.published || peer != indexed.object) {
		references = manifest.References(peer, manifest.ReferenceRelations)
	}
	for candidate := range references {
		sameUse := candidate.Use == ref.Use && candidate.Position == ref.Position
		if sameUse && candidate.BindsSource() && candidate.NamedResource == ref.NamedResource &&
			candidate.ChartPath != "" {
			paths := v.footprints.chartReference(ctx, req.Input, candidate.ChartPath)
			paths.AddExplicit(&candidate)
			return paths
		}
	}
	return selection.SourceReadPaths{Handled: true, Complete: true}
}

func (c *referenceFootprints) chartReference(
	ctx context.Context, input *store.SourceArtifact, chart string,
) selection.SourceReadPaths {
	return c.readFootprint(ctx, &referenceFootprint{
		key: referenceFootprintKey{chart: path.Clean(chart)}, input: input,
	}, nil)
}

func (c *referenceFootprints) readFootprint(
	ctx context.Context, entry *referenceFootprint, capture captureReferenceInputs,
) selection.SourceReadPaths {
	input, spec := entry.input, entry.spec
	if ctx.Err() != nil || !input.Available() {
		return selection.SourceReadPaths{Handled: true}
	}
	var bucket *atomic.Pointer[referenceFootprint]
	if input.Content != "" {
		entry.key.input = input.Input(store.ArtifactContent)
		bucket = c.footprintBucket(&entry.key)
		if found := findFootprint(bucket.Load(), &entry.key, input, spec); found != nil {
			return found.paths
		}
	}

	if chart := entry.key.chart; chart != "" {
		names, _, _ := chartFiles(ctx, fileInput{fs: input.FS, name: chart}, chart, false)
		entry.paths = selection.SourceReadPaths{
			Files: names.names, Roots: names.missing, Handled: true, Complete: !names.incomplete,
		}
	} else {
		entry.local = capture(ctx, input, spec, spec.Path)
		entry.paths = selection.SourceReadPaths{
			Files: entry.local.Files, Roots: entry.local.Roots, Handled: true, Complete: entry.local.Complete,
		}
	}
	if ctx.Err() != nil || !input.Available() {
		return selection.SourceReadPaths{Handled: true}
	}
	if bucket == nil {
		return entry.paths
	}
	published := new(*entry)
	for {
		head := bucket.Load()
		if found := findFootprint(head, &entry.key, input, spec); found != nil {
			return found.paths
		}
		published.next = head
		if bucket.CompareAndSwap(head, published) {
			return published.paths
		}
	}
}

func (c *referenceFootprints) footprintBucket(key *referenceFootprintKey) *atomic.Pointer[referenceFootprint] {
	return &c.buckets[maphash.Comparable(producerFactSeed, *key)%uint64(len(c.buckets))]
}

func findFootprint(
	head *referenceFootprint, key *referenceFootprintKey, input *store.SourceArtifact, spec *manifest.Kustomization,
) *referenceFootprint {
	for entry := head; entry != nil; entry = entry.next {
		if entry.key != *key {
			continue
		}
		matchingChart := key.chart != "" && entry.input.Reads.Valid()
		if matchingChart || entry.local.Matches(spec, input) {
			return entry
		}
	}
	return nil
}

// PreparedLocalReads borrows construction controls for the same accepted render input.
func (l *Loader) PreparedLocalReads(
	spec *manifest.Kustomization,
	input *store.SourceArtifact,
) *kustomizeinput.LocalInputs {
	if l == nil || input == nil || input.Content == "" {
		return nil
	}
	c := l.readFootprints.Load()
	if c == nil {
		return nil
	}
	key := referenceFootprintKey{input: input.Input(store.ArtifactContent), reader: spec.Named()}
	if found := findFootprint(
		c.footprintBucket(&key).Load(),
		&key,
		input,
		spec,
	); found != nil && found.local.Usable {
		return found.local
	}
	return nil
}
