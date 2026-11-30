package change

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"iter"
	"maps"
	"path/filepath"
	"reflect"
	"slices"

	"github.com/go-git/go-git/v6/plumbing"

	"golang.org/x/sync/errgroup"

	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

const changeCapacityDivisor = 8

// Set carries immutable bootstrap-path changes and qualified source evidence.
// Completed sets MUST remain immutable while readers share them.
type Set struct {
	origins      [2]*store.SourceArtifact
	inputs       map[manifest.NamedResource]InputChange
	paths        map[string][2]filePresence
	sources      map[manifest.NamedResource]sourceDelta
	groups       []sourceGroup
	declarations map[comparisonKey]declarationComparison
	paired       bool
	// Paired absence evidence MUST survive discovery narrowing within the same admitted source pair.
	removals map[manifest.NamedResource]declarationRemovals
}

type filePresence uint8

const (
	fileUnknown filePresence = iota
	fileAbsent
	filePresent
)

// InputChange records a changed input and its static discovery authority.
type InputChange struct {
	File         string
	Declarations []string
	Productions  []manifest.Production
	Unbound      bool // Neither side supplies an admitted read of File.
}

type sourceDelta struct {
	changes       *Set
	artifacts     [2]*store.SourceArtifact
	declarations  [2]manifest.BaseManifest
	pendingOwner  [2]manifest.NamedResource
	materializers [2][]manifest.NamedResource
	absent        [2]bool
	generated     bool
}

type sourceGroup struct {
	changes *Set
	refs    []manifest.NamedResource
}

func (s *Set) recordPresence(scanned *scannedInputs) {
	for side, scan := range [2]fileScan{scanned.before, scanned.after} {
		for file, presence := range s.paths {
			presence[side] = fileAbsent
			if _, present := scan.entries[file]; present {
				presence[side] = filePresent
			}
			s.paths[file] = presence
		}
	}
}

type readerPair struct {
	before, after any
	exclusions    [2]string
}

// SourcePair carries the current discovery indexes before the stores freeze them.
type SourcePair struct {
	Stores  [2]*store.Store
	Indexes [2]*manifest.DiscoveryIndex
}

// Qualify compares available admitted source pairs before reconciliation.
// Supplied changes retain their bootstrap coordinates and are never mutated.
func Qualify(ctx context.Context, changes *Set, pair SourcePair, work manifest.WorkScope) (*Set, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("context: %w", err)
	}
	if pair.Stores[0] == nil {
		return changes.qualifyLocalCommits(ctx, pair.Stores[1], 1, work)
	}
	if pair.Stores[1] == nil {
		return changes.qualifyLocalCommits(ctx, pair.Stores[0], 0, work)
	}
	ids := sourceIDs(pair)
	out := &Set{sources: make(map[manifest.NamedResource]sourceDelta, len(ids)), paired: true}
	unchanged := changes != nil && changes.paired && len(changes.sources) != 0
	compared := map[readerPair]*Set{}
	for _, id := range slices.SortedFunc(maps.Keys(ids), manifest.NamedResource.Compare) {
		evidence := sourceEvidence(pair, id)
		switch {
		case evidence.readable():
		case id == manifest.BootstrapSourceID && changes == nil:
			return nil, manifest.NewError(manifest.ErrInput, nil, "both admitted inputs required")
		case evidence.generated:
			out.sources[id] = evidence
			if unchanged {
				previous := changes.sources[id]
				unchanged = evidence.equal(&previous)
			}
			continue
		default:
			continue
		}
		delta, err := changes.qualifySource(ctx, &evidence, id, work)
		if delta == nil && err == nil {
			delta, err = evidence.compare(ctx, id, compared, work)
		}
		if err != nil {
			return nil, err
		}
		out.recordQualifiedSource(id, &evidence, delta, changes)
		out.retainDeclarationRemovals(id, &evidence, changes)
		if unchanged {
			previous := changes.sources[id]
			unchanged = evidence.equal(&previous)
		}
	}
	if unchanged && len(out.sources) == len(changes.sources) {
		return changes, ctx.Err()
	}
	out.preserveMissingPaths(changes)
	out.groupSources()
	return out, nil
}

func (s *Set) preserveMissingPaths(supplied *Set) {
	if s.paths != nil || supplied == nil {
		return
	}
	s.paths = make(map[string][2]filePresence, len(supplied.paths))
	for file := range supplied.paths {
		s.paths[file] = [2]filePresence{}
	}
}

func (s *Set) recordQualifiedSource(id manifest.NamedResource, evidence *sourceDelta, delta, supplied *Set) {
	evidence.changes = delta.sourceLocalChanges()
	s.sources[id] = *evidence
	if id != manifest.BootstrapSourceID {
		return
	}
	s.paths = delta.paths
	for side, input := range evidence.artifacts {
		if supplied != nil && supplied.origins[side] != nil {
			input = supplied.origins[side]
		}
		s.origins[side] = input
	}
}

func (s *Set) qualifyLocalCommits(
	ctx context.Context,
	st *store.Store,
	side int,
	work manifest.WorkScope,
) (*Set, error) {
	if s.Len() == 0 || st == nil {
		return s, nil
	}
	current, opposite := s.origins[side], s.origins[1-side]
	if current == nil || opposite == nil {
		return s, nil
	}
	revision := current.Revision
	var qualified *Set
	var candidates map[string]bool
	ids := st.SourceArtifactIDs()
	slices.SortFunc(ids, manifest.NamedResource.Compare)
	for _, id := range ids {
		artifact, _ := st.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
		// A standalone view can compare the admitted checkout's paths against its selected commit.
		pinned := artifact != nil && artifact.Provider == store.ProviderCommit
		if !pinned || !artifact.Available() || artifact.LocalRoot != current.LocalPath ||
			s.sources[id].changes != nil {
			continue
		}
		if revision == "" {
			revision = checkoutRevision(current)
		}
		switch {
		case revision == "":
			return s, nil
		case artifact.Revision != revision:
			continue
		}
		if candidates == nil {
			candidates = s.changedCandidates()
		}
		inputs := s.origins
		inputs[side] = artifact
		delta, err := detect(ctx, inputs, DetectConfig{Candidates: candidates, Work: work.Source(id)}, false)
		if err != nil {
			return nil, err
		}
		if qualified == nil {
			qualified = new(*s)
			qualified.sources = make(map[manifest.NamedResource]sourceDelta, len(s.sources)+1)
			maps.Copy(qualified.sources, s.sources)
		}
		evidence := sourceDelta{changes: delta, artifacts: inputs}
		evidence.declarations[side] = st.GetObject(id)
		qualified.sources[id] = evidence
	}
	if qualified == nil {
		return s, nil
	}
	qualified.groupSources()
	return qualified, nil
}

func checkoutRevision(current *store.SourceArtifact) string {
	input, _ := inputprojection.Authored(current).FS.(*gittree.FS)
	if input == nil || input.Location() == nil || input.Location().Repository == nil {
		return ""
	}
	head, err := input.Location().Repository.Head()
	if err != nil {
		return ""
	}
	return head.Hash().String()
}

func (s *Set) changedCandidates() map[string]bool {
	candidates := make(map[string]bool, len(s.paths))
	for file := range s.paths {
		candidates[file] = false
	}
	return candidates
}

func (s *Set) qualifySource(
	ctx context.Context,
	evidence *sourceDelta,
	id manifest.NamedResource,
	work manifest.WorkScope,
) (*Set, error) {
	if delta := s.qualifyDelta(id, evidence); delta != nil {
		return delta, nil
	}
	if s == nil || id != manifest.BootstrapSourceID || s.sources[id].changes != nil {
		return nil, nil //nolint:nilnil // Existing qualified sources use their admitted comparison.
	}
	inputs := [2]*store.SourceArtifact{
		inputprojection.Authored(evidence.artifacts[0]), inputprojection.Authored(evidence.artifacts[1]),
	}
	digests := completedDigests(inputs)
	beforePolicy := gittree.PolicyKey(inputs[0].FS)
	afterPolicy := gittree.PolicyKey(inputs[1].FS)
	unqualified := beforePolicy == "" && afterPolicy == ""
	// A composed source can replace files outside the checkout diff.
	compareAll := (beforePolicy == "" || afterPolicy == "") && inputs[0].Content != inputs[1].Content
	full := beforePolicy != afterPolicy || compareAll
	var candidates map[string]bool
	if !compareAll {
		candidates = s.changedCandidates()
	}
	scanned, err := scanInputs(ctx, inputs,
		[2]scanEvidence{
			{digests: digests[0], candidates: candidates, full: full},
			{digests: digests[1], candidates: candidates, full: full},
		},
		[2]*manifest.WorkRecord{
			work.Source(manifest.BootstrapSourceID).Record(manifest.WorkValidation, evidence.artifacts[0].Key),
			work.Source(manifest.BootstrapSourceID).Record(manifest.WorkValidation, evidence.artifacts[1].Key),
		})
	if err != nil {
		return nil, err
	}
	paths, err := compareScannedFiles(ctx, inputs, &scanned,
		comparisonEvidence{digests: digests, candidates: candidates, contentEqual: !compareAll})
	if err != nil {
		return nil, err
	}
	for file, presence := range s.paths {
		_, before := scanned.before.entries[file]
		_, after := scanned.after.entries[file]
		if before || after || unqualified || presence == ([2]filePresence{}) {
			paths[file] = [2]filePresence{}
		}
	}
	delta := &Set{paths: paths, origins: evidence.artifacts}
	delta.recordPresence(&scanned)
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("context: %w", err)
	}
	return delta, nil
}

func (s *Set) sourceLocalChanges() *Set {
	if len(s.sources) != 0 || len(s.groups) != 0 || len(s.declarations) != 0 || len(s.removals) != 0 {
		local := *s
		local.sources, local.groups, local.declarations, local.removals = nil, nil, nil, nil
		return &local
	}
	return s
}

func sourceIDs(pair SourcePair) map[manifest.NamedResource]struct{} {
	ids := map[manifest.NamedResource]struct{}{manifest.BootstrapSourceID: {}}
	for side, st := range pair.Stores {
		for _, id := range st.SourceArtifactIDs() {
			ids[id] = struct{}{}
		}
		if index := pair.Indexes[side]; index != nil {
			for id := range index.Records {
				if len(index.Records[id].Productions) != 0 && id.KindInfo().SourceArtifact {
					ids[id] = struct{}{}
				}
			}
		}
	}
	return ids
}

func sourceEvidence(pair SourcePair, id manifest.NamedResource) sourceDelta {
	var evidence sourceDelta
	for i, st := range pair.Stores {
		evidence.artifacts[i], _ = st.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
		if a := evidence.artifacts[i]; a != nil && !a.Reads.Valid() {
			evidence.artifacts[i] = nil
		}
		evidence.declarations[i] = st.GetObject(id)
	}
	if id == manifest.BootstrapSourceID {
		return evidence
	}
	for i, st := range pair.Stores {
		owner := pair.Stores[1-i].EmissionOwner(id)
		productions := st.Productions(id, pair.Indexes[i])
		for j := range productions {
			candidate := productions[j].Materializer(id)
			if GeneratedMaterializer(candidate, id) &&
				!slices.Contains(evidence.materializers[i], candidate) {
				evidence.materializers[i] = append(evidence.materializers[i], candidate)
			}
		}
		slices.SortFunc(evidence.materializers[i], manifest.NamedResource.Compare)
		evidence.generated = evidence.generated || owner.Name != "" || len(evidence.materializers[i]) != 0
		if owner.Name != "" && evidence.artifacts[i] == nil && evidence.artifacts[1-i] != nil {
			absent, pending := outputAbsence(st, pair.Indexes[i], owner, id)
			evidence.absent[i] = absent
			evidence.pendingOwner[i] = pending
		}
	}
	return evidence
}

// GeneratedMaterializer reports whether owner can supply a generated source.
func GeneratedMaterializer(owner, target manifest.NamedResource) bool {
	return owner.Name != "" && owner != target && !owner.KindInfo().Structural
}

func (e *sourceDelta) equal(other *sourceDelta) bool {
	sameSource := e.changes == other.changes && e.artifacts == other.artifacts &&
		e.declarations == other.declarations && e.absent == other.absent
	if !sameSource {
		return false
	}
	return e.pendingOwner == other.pendingOwner && e.generated == other.generated &&
		slices.Equal(e.materializers[0], other.materializers[0]) &&
		slices.Equal(e.materializers[1], other.materializers[1])
}

func outputAbsence(
	st *store.Store, index *manifest.DiscoveryIndex, owner, output manifest.NamedResource,
) (bool, manifest.NamedResource) {
	if st.GetObject(output) != nil {
		return false, manifest.NamedResource{}
	}
	owners := []manifest.NamedResource{owner}
	productions := st.Productions(output, index)
	for i := range productions {
		if producer := productions[i].Materializer(output); producer.Name != "" && !slices.Contains(owners, producer) {
			owners = append(owners, producer)
		}
	}
	for _, producer := range owners {
		if st.GetObject(producer) == nil && !index.IsFileIndexed(producer) &&
			len(st.Productions(producer, index)) == 0 {
			continue
		}
		emission, _ := st.GetArtifact(producer, store.ArtifactContent).(*store.Emission)
		if !emission.Omits(output) {
			return false, producer
		}
	}
	return true, manifest.NamedResource{}
}

func (e *sourceDelta) readable() bool {
	a, b := e.artifacts[0], e.artifacts[1]
	return a != nil && b != nil && a.FS != nil && b.FS != nil
}

func (s *Set) qualifyDelta(id manifest.NamedResource, evidence *sourceDelta) *Set {
	var previous sourceDelta
	if s != nil {
		previous = s.sources[id]
	}
	if previous.changes != nil && previous.artifacts == evidence.artifacts &&
		previous.declarations == evidence.declarations {
		return previous.changes
	}
	reuseBootstrap := id == manifest.BootstrapSourceID && s != nil && previous.changes == nil
	if reuseBootstrap &&
		gittree.PreservesFiles(
			inputprojection.Authored(s.origins[0]),
			inputprojection.Authored(evidence.artifacts[0]),
		) &&
		gittree.PreservesFiles(
			inputprojection.Authored(s.origins[1]),
			inputprojection.Authored(evidence.artifacts[1]),
		) {
		return s
	}
	return nil
}

func (e *sourceDelta) compare(
	ctx context.Context,
	id manifest.NamedResource,
	compared map[readerPair]*Set,
	work manifest.WorkScope,
) (*Set, error) {
	pair := e.readerPair()
	if delta := compared[pair]; delta != nil {
		return delta, nil
	}
	equal, err := e.contentEqual(ctx, id)
	if err != nil {
		return nil, err
	}
	var delta *Set
	if equal && e.immutableArtifact() {
		delta = &Set{}
	} else {
		delta, err = detect(ctx, e.artifacts, DetectConfig{Work: work.Source(id)}, equal)
		if err != nil {
			return nil, fmt.Errorf("compare source %s: %w", id, err)
		}
	}
	compared[pair] = delta
	return delta, nil
}

func (e *sourceDelta) readerPair() readerPair {
	a, b := e.artifacts[0], e.artifacts[1]
	pair := readerPair{before: a, after: b}
	for i, input := range e.artifacts {
		exclusion, err := filepath.Rel(input.LocalPath, e.artifacts[1-i].LocalPath)
		exclusion = filepath.ToSlash(exclusion)
		if err == nil && fs.ValidPath(exclusion) && exclusion != "." {
			pair.exclusions[i] = exclusion
		}
	}
	if reflect.ValueOf(a.FS).Comparable() && reflect.ValueOf(b.FS).Comparable() {
		pair.before, pair.after = a.FS, b.FS
	}
	return pair
}

func (e *sourceDelta) contentEqual(ctx context.Context, id manifest.NamedResource) (bool, error) {
	if id == manifest.BootstrapSourceID {
		return false, nil
	}
	if e.immutableArtifact() {
		return true, nil
	}
	if !e.hasFingerprints() {
		return false, nil
	}
	var fingerprints [2]string
	for i, input := range e.artifacts {
		fingerprint, err := input.ContentFingerprint(ctx, input.FS)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return false, err
			}
			return false, manifest.NewError(manifest.ErrInput, fmt.Errorf("fingerprint source %s: %w", id, err), "")
		}
		fingerprints[i] = fingerprint
	}
	return fingerprints[0] != "" && fingerprints[0] == fingerprints[1], nil
}

func (e *sourceDelta) immutableArtifact() bool {
	a, b := e.artifacts[0], e.artifacts[1]
	hasIdentity := a.Content != "" && a.Key != ""
	sameMaterial := a.Content == b.Content && a.Key == b.Key && a.Digest == b.Digest
	return hasIdentity && sameMaterial && (e.generated || a.Revision == b.Revision)
}

func (e *sourceDelta) hasFingerprints() bool {
	return e.artifacts[0].ContentFingerprint != nil && e.artifacts[1].ContentFingerprint != nil
}

func (s *Set) groupSources() {
	s.groups = nil
	groups := make(map[*Set]int)
	add := func(ref manifest.NamedResource, changes *Set) {
		i, known := groups[changes]
		if !known {
			i = len(s.groups)
			groups[changes] = i
			s.groups = append(s.groups, sourceGroup{changes: changes})
		}
		s.groups[i].refs = append(s.groups[i].refs, ref)
	}
	if _, known := s.sources[manifest.BootstrapSourceID]; !known {
		add(manifest.BootstrapSourceID, s)
	}
	for _, ref := range slices.SortedFunc(maps.Keys(s.sources), manifest.NamedResource.Compare) {
		if delta := s.sources[ref].changes; delta != nil {
			add(ref, delta)
		}
	}
}

// InputSources yields sources whose qualified or checkout comparison can contain this input.
func (s *Set) InputSources(input manifest.NamedResource) iter.Seq[manifest.NamedResource] {
	return func(yield func(manifest.NamedResource) bool) {
		bootstrap, _, _ := s.ForSource(manifest.BootstrapSourceID)
		if bootstrap.hasInput(input) {
			// A source without a current pair can use the checkout comparison.
			s.Sources()(yield)
			return
		}
		if s == nil {
			return
		}
		for i := range s.groups {
			group := &s.groups[i]
			if !group.changes.hasInput(input) {
				continue
			}
			for _, source := range group.refs {
				if !yield(source) {
					return
				}
			}
		}
	}
}

func (s *Set) hasInput(input manifest.NamedResource) bool {
	for range s.Inputs(input) {
		return true
	}
	return false
}

// Len reports how many files differ.
func (s *Set) Len() int {
	if s == nil {
		return 0
	}
	return len(s.paths)
}

// Paths returns the changed files as a sorted slice.
func (s *Set) Paths() []string {
	if s == nil || len(s.paths) == 0 {
		return nil
	}
	paths := make([]string, 0, len(s.paths))
	for path := range s.paths {
		paths = append(paths, path)
	}
	slices.Sort(paths)
	return paths
}

// Contains reports whether rel is in the change set. rel is expected
// to be [filepath.ToSlash]-normalized.
func (s *Set) Contains(rel string) bool {
	if s == nil {
		return false
	}
	_, ok := s.paths[filepath.ToSlash(rel)]
	return ok
}

// Present reads scan membership without filesystem access.
func (s *Set) Present(
	side manifest.TreeSide,
	file string,
) (present, known bool) { //nolint:nonamedreturns // Both booleans describe distinct presence authority.
	if s == nil || side > manifest.TreeHead {
		return false, false
	}
	return s.present(int(side), file)
}

func (s *Set) present(
	side int,
	file string,
) (present, known bool) { //nolint:nonamedreturns // Both booleans describe distinct presence authority.
	state := s.paths[filepath.ToSlash(file)][side]
	return state == filePresent, state != fileUnknown
}

// DetectConfig borrows candidate evidence, which MUST remain immutable until Detect returns.
type DetectConfig struct {
	Work manifest.WorkScope
	// Nil discovers all paths; an empty map compares no candidate content.
	// True preserves read failures from uncertain checkout observations.
	Candidates map[string]bool
}

// Detect compares the contents exposed by each input filesystem.
func Detect(ctx context.Context, before, after *store.SourceArtifact, config DetectConfig) (*Set, error) {
	return detect(ctx, [2]*store.SourceArtifact{before, after}, config, false)
}

func detect(
	ctx context.Context,
	inputs [2]*store.SourceArtifact,
	config DetectConfig,
	contentEqual bool,
) (*Set, error) {
	origins := inputs
	before, after := inputprojection.Authored(inputs[0]), inputprojection.Authored(inputs[1])
	if before == nil || after == nil || before.FS == nil || after.FS == nil {
		return nil, manifest.NewError(manifest.ErrInput, nil, "both admitted inputs required")
	}
	inputs = [2]*store.SourceArtifact{before, after}
	digests := completedDigests(inputs)
	full := gittree.PolicyKey(before.FS) != gittree.PolicyKey(after.FS)
	scanned, err := scanInputs(
		ctx,
		inputs,
		[2]scanEvidence{
			{digests: digests[0], candidates: config.Candidates, full: full},
			{digests: digests[1], candidates: config.Candidates, full: full},
		},
		[2]*manifest.WorkRecord{
			config.Work.Record(manifest.WorkPreparation, before.Key),
			config.Work.Record(manifest.WorkPreparation, after.Key),
		},
	)
	if err != nil {
		return nil, err
	}
	paths, err := compareScannedFiles(ctx, inputs, &scanned,
		comparisonEvidence{digests: digests, candidates: config.Candidates, contentEqual: contentEqual})
	if err != nil {
		return nil, err
	}
	out := &Set{paths: paths, origins: origins}
	out.recordPresence(&scanned)
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("context: %w", err)
	}
	return out, nil
}

type hashJob struct {
	name         string
	present      [2]bool
	changed      bool
	readRequired bool
}

type scannedInputs struct{ before, after fileScan }

func scanInputs(
	ctx context.Context,
	inputs [2]*store.SourceArtifact,
	evidence [2]scanEvidence,
	work [2]*manifest.WorkRecord,
) (scannedInputs, error) {
	before, after := inputs[0], inputs[1]
	var bef, aft fileScan
	eg, scanCtx := errgroup.WithContext(ctx)
	eg.Go(func() error {
		var err error
		bef, err = scanTree(
			scanCtx,
			inputs,
			evidence[0],
			work[0],
		)
		return err
	})
	eg.Go(func() error {
		var err error
		aft, err = scanTree(
			scanCtx,
			[2]*store.SourceArtifact{after, before},
			evidence[1],
			work[1],
		)
		return err
	})
	if err := eg.Wait(); err != nil {
		return scannedInputs{}, fmt.Errorf("wait: %w", err)
	}
	return scannedInputs{before: bef, after: aft}, nil
}

func hashJobs(ctx context.Context, inputs [2]*store.SourceArtifact, jobs []hashJob) error {
	hg, hashCtx := errgroup.WithContext(ctx)
	const hashWorkers = 8
	for worker := range min(hashWorkers, len(jobs)) {
		hg.Go(func() error {
			for i := worker; i < len(jobs); i += hashWorkers {
				if err := hashCtx.Err(); err != nil {
					return fmt.Errorf("context: %w", err)
				}
				if err := jobs[i].compare(hashCtx, inputs); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := hg.Wait(); err != nil {
		return fmt.Errorf("wait: %w", err)
	}
	return nil
}

func (j *hashJob) compare(ctx context.Context, inputs [2]*store.SourceArtifact) error {
	var identities [2]string
	for side, input := range inputs {
		if !j.present[side] {
			continue
		}
		if j.readRequired {
			sum, err := hashFile(ctx, input.FS, j.name)
			if err != nil {
				return manifest.NewError(manifest.ErrInput, err, "")
			}
			identities[side] = string(sum[:])
			continue
		}
		source, native := input.FS.(*gittree.FS)
		if !native {
			var err error
			source, _, err = gittree.New(
				ctx,
				nil,
				plumbing.ZeroHash,
				gittree.ViewOptions{Mode: gittree.Direct, Current: input.FS},
			)
			if err != nil {
				return err
			}
		}
		observed, err := source.FreshInputs(ctx, []string{j.name}, map[string]fs.FileMode{j.name: 0})
		if err != nil {
			return err
		}
		identity, present := observed.Files[j.name]
		if !present {
			return fmt.Errorf("read %s: %w", j.name, fs.ErrNotExist)
		}
		identities[side] = identity
	}
	j.changed = j.changed || identities[0] != identities[1]
	return nil
}

type fileComparison struct {
	paths map[string][2]filePresence
	jobs  []hashJob
}

type comparisonEvidence struct {
	digests      [2]map[string]string
	candidates   map[string]bool
	contentEqual bool
}

func compareScannedFiles(
	ctx context.Context,
	inputs [2]*store.SourceArtifact,
	scanned *scannedInputs,
	evidence comparisonEvidence,
) (map[string][2]filePresence, error) {
	before, after := scanned.before.entries, scanned.after.entries
	out := fileComparison{paths: make(map[string][2]filePresence, len(after)/changeCapacityDivisor)}
	for name, right := range after {
		left, present := before[name]
		if !present {
			out.addOneSided(name, [2]bool{false, true}, evidence)
			continue
		}
		uncertain, candidate := evidence.candidates[name]
		if evidence.candidates != nil && !candidate {
			continue
		}
		changed := !sameMode(left.mode, right.mode) || left.size != right.size
		switch {
		case uncertain:
			out.jobs = append(
				out.jobs,
				hashJob{name: name, present: [2]bool{true, true}, changed: changed, readRequired: true},
			)
		case changed || evidence.digests[0] != nil && evidence.digests[0][name] != evidence.digests[1][name]:
			out.paths[name] = [2]filePresence{}
		case evidence.digests[0] == nil && !evidence.contentEqual:
			out.jobs = append(out.jobs, hashJob{name: name, present: [2]bool{true, true}})
		}
	}
	for name := range before {
		if _, present := after[name]; present {
			continue
		}
		out.addOneSided(name, [2]bool{true, false}, evidence)
	}
	if len(out.jobs) == 0 {
		return out.paths, nil
	}
	if err := hashJobs(ctx, inputs, out.jobs); err != nil {
		return nil, err
	}
	for _, job := range out.jobs {
		if job.changed {
			out.paths[job.name] = [2]filePresence{}
		}
	}
	return out.paths, nil
}

func (c *fileComparison) addOneSided(name string, present [2]bool, evidence comparisonEvidence) {
	c.paths[name] = [2]filePresence{}
	if evidence.candidates == nil && evidence.digests[0] == nil || evidence.candidates[name] {
		c.jobs = append(c.jobs, hashJob{name: name, present: present, changed: true, readRequired: true})
	}
}

// Flux artifacts normalize all executable regular-file permissions to one class.
func sameMode(a, b fs.FileMode) bool {
	if a.Type() != b.Type() {
		return false
	}
	return !a.IsRegular() || (a.Perm()&0o111 != 0) == (b.Perm()&0o111 != 0)
}
