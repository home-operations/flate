package store

import (
	"context"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"

	"github.com/home-operations/flate/internal/core/kustpath"
	"github.com/home-operations/flate/pkg/manifest"
)

// Artifact is a marker interface implemented by every artifact type.
// Controllers type-assert to the concrete type they expect.
type Artifact interface {
	artifact()
}

// SourceArtifact retains content and metadata acquired by a source owner.
type SourceArtifact struct {
	material *SourceArtifact

	// Reads retains the declaration and material that produced this acquisition.
	Reads     *ReadSet
	Kind      string
	URL       string
	LocalPath string
	Revision  string
	// Content identifies the exact acquired filesystem generation and shaping.
	Content  string
	Digest   string
	Size     int64
	Metadata map[string]string

	// LocalRoot is the selected input's ownership origin, which may be synthetic.
	// Only an admitted bootstrap uses its original checkout root for Git metadata.
	LocalRoot string
	// SourceDirectory is nonempty only for a committed subtree. A full commit can also have a LocalRoot.
	SourceDirectory string `json:"-"`

	// Key identifies the source family across acquired content generations.
	// Empty Content with FS denotes mutable content requiring cache validation.
	// Nonempty Key without FS requires acquisition before reading.
	Key          string
	Provider     SourceProvider
	Extent       SourceExtent
	ComposedFrom *SourceArtifact `json:"-"`
	// FS supplies acquired content; LocalPath and LocalRoot are coordinates only.
	// Nil FS is unavailable or existence-only, regardless of Key or LocalPath.
	FS fs.FS
	// Warnings is immutable acquisition evidence, excluded from content identity.
	Warnings []manifest.Warning
	// ContentFingerprint lazily identifies selected bytes at their source owner.
	// Nil or an empty result supplies no equality evidence; acquisition identity stays separate.
	ContentFingerprint func(context.Context, fs.FS) (string, error) `json:"-"`
}

// SourceProvider identifies the accepted origin of source content.
type SourceProvider uint8

// Acquired artifacts default to ProviderFetch until discovery records another provider.
const (
	ProviderFetch SourceProvider = iota
	ProviderInput
	ProviderAlias
	ProviderCommit
	ProviderGenerator
	ProviderAbsent
)

// SourceExtent distinguishes an admitted input, a filtered view, and composed material.
type SourceExtent uint8

// ExtentInput permits reuse with other complete views of the same checkout.
const (
	ExtentInput SourceExtent = iota
	ExtentFiltered
	ExtentComposed
)

// WorkingTree reports whether discovery selected checkout bytes for this artifact.
func (a *SourceArtifact) WorkingTree() bool {
	return a != nil && a.Provider.WorkingTree()
}

// WorkingTree reports whether the provider selects checkout bytes.
func (p SourceProvider) WorkingTree() bool {
	return p == ProviderInput || p == ProviderAlias
}

// Generated includes ArtifactGenerator content whose production is still pending.
func (p SourceProvider) Generated() bool {
	return p == ProviderGenerator
}

// CheckoutView requires checkout origin without a remount for composition.
func (a *SourceArtifact) CheckoutView() bool {
	return a.WorkingTree() && a.Extent != ExtentComposed
}

func (a *SourceArtifact) sameCheckout(other *SourceArtifact) bool {
	return a.CheckoutView() && other.CheckoutView() && a.Content == "" && other.Content == "" &&
		a.OriginPath(a.LocalPath) == other.OriginPath(other.LocalPath)
}

// CheckoutClaimSource supplies the claim domain for a direct checkout observation.
func CheckoutClaimSource() manifest.NamedResource {
	return manifest.NamedResource{Kind: manifest.KindGitRepository}
}

// ClaimSource projects an accepted material origin onto the claim query's domain.
func (a *SourceArtifact) ClaimSource(source manifest.NamedResource) manifest.NamedResource {
	if a.CheckoutView() && a.Available() {
		return CheckoutClaimSource()
	}
	return source
}

// Available requires material from the current acquisition.
func (a *SourceArtifact) Available() bool {
	return a.hasContent() && a.Reads.Valid()
}

func (a *SourceArtifact) hasContent() bool {
	return a != nil && a.FS != nil
}

func (*SourceArtifact) artifact() {}

// WithReads retains the acquired material while replacing its execution registrations.
func (a *SourceArtifact) WithReads(reads *ReadSet) *SourceArtifact {
	captured := *a
	captured.Reads = reads
	captured.material = a.mutableMaterial()
	return &captured
}

// WithSourceView retains acquisition metadata with a new filesystem generation.
func (a *SourceArtifact) WithSourceView(input fs.FS) *SourceArtifact {
	captured := *a
	captured.FS, captured.material = input, nil
	return &captured
}

// SameMaterial MUST ignore execution registrations.
// The identical-pointer path MUST inline during capture validation.
func (a *SourceArtifact) SameMaterial(other *SourceArtifact, read ArtifactRead) bool {
	return a == other || a.sameMaterial(other, read)
}

func (a *SourceArtifact) sameMaterial(other *SourceArtifact, read ArtifactRead) bool {
	if a == nil || other == nil {
		return false
	}
	if a.Input(read) != other.Input(read) {
		return false
	}
	return read&ArtifactContent == 0 || a.mutableMaterial() == other.mutableMaterial()
}

// MaterialKey retains the identity of unversioned mutable filesystems across read registrations.
type MaterialKey struct {
	input      ArtifactInput
	generation *SourceArtifact
}

// MaterialKey distinguishes mutable views even when their declared source facts agree.
func (a *SourceArtifact) MaterialKey(read ArtifactRead) MaterialKey {
	key := MaterialKey{input: a.Input(read)}
	if read&ArtifactContent != 0 {
		key.generation = a.mutableMaterial()
	}
	return key
}

func (a *SourceArtifact) mutableMaterial() *SourceArtifact {
	if a == nil || a.Content != "" || a.FS == nil {
		return nil
	}
	if a.material != nil {
		return a.material
	}
	return a
}

// ArtifactRead selects the source facts consumed by an execution.
type ArtifactRead uint8

const (
	// ArtifactContent selects content availability, generation and source binding.
	ArtifactContent ArtifactRead = 1 << iota
	// ArtifactRevision selects the human-readable source revision.
	ArtifactRevision
	// ArtifactOrigin selects origin revision and its presence.
	ArtifactOrigin
)

// ArtifactInput is the comparable projection of selected source facts.
type ArtifactInput struct {
	Present       bool           `json:"Present"`
	Readable      bool           `json:"Readable"`
	Kind          string         `json:"Kind"`
	Key           string         `json:"Key"`
	Content       string         `json:"Content"`
	Digest        string         `json:"Digest"`
	LocalRoot     string         `json:"LocalRoot"`
	LocalPath     string         `json:"LocalPath"`
	Provider      SourceProvider `json:"Provider"`
	Extent        SourceExtent   `json:"Extent"`
	Revision      string         `json:"Revision"`
	Origin        string         `json:"Origin"`
	OriginPresent bool           `json:"OriginPresent"`
}

// ArtifactHistory MUST exclude execution registrations and mutable acquisition state.
type ArtifactHistory struct {
	ArtifactInput

	URL string `json:"URL"`
}

// HistoryInput MUST keep URL outside material identity and raw render keys.
func (a *SourceArtifact) HistoryInput() ArtifactHistory {
	history := ArtifactHistory{ArtifactInput: a.Input(ArtifactContent | ArtifactRevision | ArtifactOrigin)}
	if a != nil {
		history.URL = a.URL
	}
	return history
}

// Input returns the selected facts without retaining filesystem handles or metadata maps.
func (a *SourceArtifact) Input(read ArtifactRead) ArtifactInput {
	if a == nil {
		return ArtifactInput{}
	}
	var input ArtifactInput
	if read&ArtifactContent != 0 {
		input = ArtifactInput{
			Present:   true,
			Readable:  a.FS != nil,
			Kind:      a.Kind,
			Key:       a.Key,
			Content:   a.Content,
			Digest:    a.Digest,
			LocalRoot: a.LocalRoot,
			LocalPath: a.LocalPath,
			Provider:  a.Provider,
			Extent:    a.Extent,
		}
	}
	if read&ArtifactRevision != 0 {
		input.Revision = a.Revision
	}
	if read&ArtifactOrigin != 0 {
		input.Origin, input.OriginPresent = a.Metadata["org.opencontainers.image.revision"]
	}
	return input
}

type artifactRecord struct {
	authority

	value                                     *SourceArtifact
	publication                               uint64
	effective                                 Artifact
	inventoryVisible                          bool
	revisionHead, originHead, acquisitionHead authority
}

// SetArtifact stores acquired content and notifies readers of selected source facts.
func (s *Store) SetArtifact(id manifest.NamedResource, artifact *SourceArtifact) {
	sh := s.shardFor(id)
	sh.mu.Lock()
	prev := sh.artifacts[id]
	if prev.value == artifact {
		sh.mu.Unlock()
		return
	}
	var retired *ReadSet
	if before := prev.value; before != nil {
		retired = before.Reads
		if artifact != nil && before.Reads == artifact.Reads {
			retired = nil
		}
	}
	prev.value = artifact
	var view capture
	sh.captureLocked(id, new(sh.cells[id]), &view)
	visible := sh.projectArtifactLocked(id, &view, new(prev))
	changed := sh.publishArtifactLocked(id, &prev, visible)
	sh.artifacts[id] = prev
	var dispatch eventDispatch
	if changed && !sh.cells[id].hidden {
		dispatch = fireUnderLock(s, EventArtifactUpdated, id)
		dispatch.payload = visible
	}
	sh.mu.Unlock()
	s.Retire(retired)
	dispatch.run()
}

func (sh *shard) publishArtifactLocked(id manifest.NamedResource, record *artifactRecord, value Artifact) bool {
	previousSource, _ := record.effective.(*SourceArtifact)
	nextSource, _ := value.(*SourceArtifact)
	before := previousSource.Input(ArtifactContent | ArtifactRevision | ArtifactOrigin)
	input := nextSource.Input(ArtifactContent | ArtifactRevision | ArtifactOrigin)
	changed := ArtifactRead(0)
	if !previousSource.SameMaterial(nextSource, ArtifactContent) {
		changed |= ArtifactContent
	}
	if _, source := value.(*SourceArtifact); !source && record.effective != value {
		changed |= ArtifactContent
	}
	if before.Revision != input.Revision {
		changed |= ArtifactRevision
	}
	if before.Origin != input.Origin || before.OriginPresent != input.OriginPresent {
		changed |= ArtifactOrigin
	}
	acquisitionChanged := previousSource != nextSource
	if acquisitionChanged {
		changed |= 1 << (acquisitionFacet - contentFacet)
	}
	sh.advanceArtifactLocked(id, record, changed)
	record.effective = value
	return changed&(ArtifactContent|ArtifactRevision|ArtifactOrigin) != 0 ||
		acquisitionChanged && record.acquisitionHead.links != nil && record.acquisitionHead.links.pending.Load()
}

// SourceArtifactIDs includes material published before its declaration becomes visible.
func (s *Store) SourceArtifactIDs() []manifest.NamedResource {
	s.rLockAll()
	defer s.rUnlockAll()
	var ids []manifest.NamedResource
	for _, shard := range s.shards {
		for id := range shard.artifacts {
			if _, ok := shard.artifacts[id].effective.(*SourceArtifact); ok && !shard.cells[id].hidden {
				ids = append(ids, id)
			}
		}
	}
	return ids
}

// BootstrapInput takes a lazy read so the caller keeps its artifact view.
func BootstrapInput(
	configured *SourceArtifact, read func(manifest.NamedResource, ArtifactRead) Artifact,
) *SourceArtifact {
	if configured != nil {
		return configured
	}
	input, _ := read(manifest.BootstrapSourceID, ArtifactContent).(*SourceArtifact)
	return input
}

// HidesGeneratedSource reports whether construction supplied material for a withdrawn generated declaration.
func (s *Store) HidesGeneratedSource(id manifest.NamedResource, material *SourceArtifact) bool {
	sh := s.shardFor(id)
	sh.mu.RLock()
	cell := sh.cells[id]
	hidden := cell.hidden && cell.static == nil && material != nil &&
		sh.artifacts[id].value.SameMaterial(material, ArtifactContent|ArtifactRevision|ArtifactOrigin)
	sh.mu.RUnlock()
	return hidden
}

// GetArtifact returns the artifact for id, or nil if none was set.
func (s *Store) GetArtifact(id manifest.NamedResource, _ ArtifactRead) Artifact {
	sh := s.shardFor(id)
	sh.mu.RLock()
	if sh.derived && sh.cells[id].hidden {
		sh.mu.RUnlock()
		return nil
	}
	artifact := sh.artifacts[id].effective
	e, emitted := artifact.(*Emission)
	var view capture
	if emitted || sh.cells[id].composed || len(sh.members[id]) != 0 {
		sh.captureLocked(id, new(sh.cells[id]), &view)
	}
	sh.mu.RUnlock()
	if view.composed {
		if source, ok := artifact.(*SourceArtifact); ok && !source.Reads.Valid() {
			return nil
		}
	}
	if emitted && !emissionCurrent(e, new(view)) {
		return nil
	}
	return artifact
}

func (sh *shard) projectArtifactLocked(id manifest.NamedResource, view *capture, recordValue *artifactRecord) Artifact {
	record := *recordValue
	if sh.cells[id].hidden {
		return nil
	}
	if view.payload != nil && !view.composed {
		return view.payload
	}
	if record.value != nil {
		return record.value
	}
	if slot := sh.slots[id]; slot != nil && slot.visible.Load() && record.inventoryVisible {
		if inventory := slot.current.Load(); inventory != nil {
			return inventory
		}
	}
	return nil
}

// Retire releases registrations only when neither retained output borrows them.
func (s *Store) Retire(reads *ReadSet) {
	if reads == nil {
		return
	}
	sh := s.shardFor(reads.id)
	sh.mu.RLock()
	source := sh.artifacts[reads.id].value
	retained := source != nil && source.Reads == reads
	if head := sh.cells[reads.id].links; head != nil {
		for i := range head.assessments {
			if accepted := head.assessments[i].Load(); accepted != nil && accepted.reads == reads {
				retained = true
			}
		}
	}
	if slot := sh.slots[reads.id]; slot != nil {
		if inventory := slot.current.Load(); inventory != nil {
			retained = retained || inventory.Retains(reads)
		}
	}
	sh.mu.RUnlock()
	if !retained {
		reads.Retire()
	}
}

// Family and generation metadata pin payload identity; never walk a filesystem under the shard lock.
func artifactValueEqual(prev, next Artifact) bool {
	if prev == next {
		return true
	}
	if a, ok := prev.(*Emission); ok {
		b, ok := next.(*Emission)
		return ok && a != nil && b != nil && a.Complete == b.Complete &&
			(a.Children == nil) == (b.Children == nil) &&
			slices.EqualFunc(a.Children, b.Children, Child.equal) && a.sameContent(b)
	}
	a, aok := prev.(*SourceArtifact)
	b, bok := next.(*SourceArtifact)
	return aok && bok && sourceArtifactEqual(a, b)
}

func sourceArtifactEqual(a, b *SourceArtifact) bool {
	if a == nil || b == nil {
		return a == b
	}
	if (a.FS == nil) != (b.FS == nil) || a.FS != nil && (a.Content == "" || b.Content == "") {
		return false
	}
	identityEqual := a.Kind == b.Kind && a.URL == b.URL && a.Revision == b.Revision && a.Key == b.Key
	contentEqual := a.Content == b.Content && a.Digest == b.Digest && a.Size == b.Size
	originEqual := a.LocalPath == b.LocalPath && a.LocalRoot == b.LocalRoot && a.Provider == b.Provider &&
		a.Extent == b.Extent
	metadataEqual := (a.Metadata == nil) == (b.Metadata == nil) && maps.Equal(a.Metadata, b.Metadata)
	return identityEqual && contentEqual && originEqual && metadataEqual
}

func emissionCurrent(e *Emission, viewValue *capture) bool {
	view := *viewValue
	input := view.child.input()
	binding := view.source
	equal := reconcileInputEqual(e.input, e.inputDoc, input.Doc).equal
	if !equal || !e.inputHead.binding.equal(&binding) {
		return false
	}
	if e.input == nil || e.input == input.Obj {
		return true
	}
	if e.validated != nil {
		if validated := e.validated.Load(); validated != nil && *validated == input.Obj {
			return true
		}
	}
	if !semanticEqual(Child{Obj: e.input, Doc: e.inputDoc}, input) {
		return false
	}
	if e.validated != nil {
		validated := new(manifest.BaseManifest)
		*validated = input.Obj
		e.validated.Store(validated)
	}
	return true
}

func (sh *shard) clearFacetsLocked(id manifest.NamedResource) {
	sh.requireCapacityLocked(
		sh.conditions[id].stamp(),
		sh.artifacts[id].authority,
		sh.artifacts[id].revisionHead,
		sh.artifacts[id].originHead,
	)
	if record := sh.conditions[id]; len(record.conditions) > 0 || record.failure != nil {
		record.advanceLocked(sh)
		record.conditions, record.failure = record.conditions[:0], nil
		record.state.projectedReady = false
		sh.conditions[id] = record
	}
	if record := sh.artifacts[id]; record.value != nil || record.inventoryVisible {
		record.value = nil
		record.inventoryVisible = false
		sh.publishArtifactLocked(id, &record, nil)
		sh.artifacts[id] = record
	}
}

// MatchesOrigin requires an artifact-local path and a projected origin.
func (a *SourceArtifact) MatchesOrigin(path, origin string) bool {
	return sameOrigin(a.OriginPath(path), origin)
}

func sameOrigin(path, origin string) bool {
	return path == origin || kustpath.RelateHost(path, origin) == kustpath.HostEqual
}

// OriginPath projects checkout material onto its physical input origin.
// file MUST be within the admitted artifact's LocalPath.
func (a *SourceArtifact) OriginPath(file string) string {
	if file == "" {
		return ""
	}
	if a != nil && a.LocalRoot != "" && a.Extent != ExtentComposed && a.projectsCheckout() {
		if a.LocalRoot == a.LocalPath {
			return filepath.Clean(file)
		}
		if file == a.LocalPath {
			return filepath.Clean(a.LocalRoot)
		}
		rel, _ := filepath.Rel(a.LocalPath, file)
		return filepath.Join(a.LocalRoot, rel)
	}
	return file
}

// DiagnosticRoot uses a logical root when published content has no single checkout location.
func (a *SourceArtifact) DiagnosticRoot(root, logical string) string {
	if a.Provider.Generated() || a.ComposedFrom != nil && a.LocalPath != a.ComposedFrom.LocalPath {
		return logical
	}
	return root
}

func (a *SourceArtifact) projectsCheckout() bool {
	committedSubtree := a.Provider == ProviderCommit && a.SourceDirectory != ""
	return a.Provider == ProviderAlias || a.Provider == ProviderInput && a.Revision == "" || committedSubtree
}

// ApplicationFacts describes the accepted source and its candidate claim.
type ApplicationFacts struct {
	source           *SourceArtifact
	root, path       string
	origin           string
	LocalApplication bool
	InputApplication bool
	SameEntryOrigin  bool
}

// ClaimCoordinate projects the indexed claim only when selection needs it.
func (f *ApplicationFacts) ClaimCoordinate() string {
	coordinate, _ := f.source.IndexPath(f.root, f.path)
	return coordinate
}

// Origin reuses the projection from entry equality when the caller needs containment.
func (f *ApplicationFacts) Origin() string {
	if f.origin != "" {
		return f.origin
	}
	return f.source.ApplicationOrigin(f.path)
}

// ApplicationFacts keeps indexed coordinates available independently of checkout access.
func (a *SourceArtifact) ApplicationFacts(root, entryOrigin, path string) ApplicationFacts {
	facts := ApplicationFacts{source: a, root: root, path: path}
	if !a.Available() {
		return facts
	}
	relative := a.checkoutApplicationPath(path)
	if relative == "" {
		return facts
	}
	if entryOrigin != "" {
		facts.origin = a.applicationSource().applicationOrigin(relative)
		facts.SameEntryOrigin = sameOrigin(facts.origin, entryOrigin)
	}
	coordinate, known := a.IndexPath(root, ".")
	if !known {
		return facts
	}
	facts.InputApplication = a.Provider == ProviderInput
	facts.LocalApplication = facts.InputApplication || filepath.IsLocal(coordinate)
	return facts
}

// ApplicationOrigin resolves a checkout application through its accepted source origin.
func (a *SourceArtifact) ApplicationOrigin(path string) string {
	relative := a.checkoutApplicationPath(path)
	if relative == "" {
		return ""
	}
	return a.applicationSource().applicationOrigin(relative)
}

func (a *SourceArtifact) checkoutApplicationPath(path string) string {
	if !a.WorkingTree() || a.FS == nil {
		return ""
	}
	path = filepath.Clean(manifest.NormalizeClaimBase(path))
	if !filepath.IsLocal(path) {
		return ""
	}
	return path
}

func (a *SourceArtifact) applicationSource() *SourceArtifact {
	if a.ComposedFrom != nil {
		return a.ComposedFrom
	}
	return a
}

func (a *SourceArtifact) applicationOrigin(relative string) string {
	return a.OriginPath(filepath.Join(a.LocalPath, relative))
}

// IndexPath maps source coordinates without granting filesystem access.
func (a *SourceArtifact) IndexPath(root, sourcePath string) (string, bool) {
	return a.coordinatePath(root, sourcePath, true)
}

// SourcePath maps discovery coordinates without granting source membership.
func (a *SourceArtifact) SourcePath(root, indexPath string) (string, bool) {
	return a.coordinatePath(root, indexPath, false)
}

func (a *SourceArtifact) coordinatePath(root, path string, toIndex bool) (string, bool) {
	if a == nil || a.LocalPath == "" || root == "" {
		return filepath.ToSlash(filepath.Clean(path)), true
	}
	from, to := a.OriginPath(a.LocalPath), root
	if from == to {
		return filepath.ToSlash(filepath.Clean(path)), true
	}
	if !toIndex {
		from, to = to, from
	}
	if path != "." && path != "" {
		from = filepath.Join(from, filepath.FromSlash(path))
	}
	relative, err := filepath.Rel(to, from)
	if err != nil {
		return "", false
	}
	return filepath.ToSlash(relative), true
}

// HistoryIdentity identifies a qualified source family across changed filesystem generations.
func (a *SourceArtifact) HistoryIdentity() manifest.SourceIdentity {
	if a == nil || a.FS == nil || !a.Reads.Valid() {
		return manifest.SourceIdentity{}
	}
	if a.WorkingTree() {
		return manifest.SourceIdentity{Root: a.OriginPath(a.LocalPath)}
	}
	identity := manifest.SourceIdentity{Kind: a.Kind, URL: a.URL, Key: a.Key}
	if a.LocalRoot != "" && a.LocalRoot == a.LocalPath {
		identity.Key = ""
	}
	if a.LocalRoot != "" || a.Content == "" {
		identity.Root = a.OriginPath(a.LocalPath)
	}
	return identity
}

func (sh *shard) advanceArtifactLocked(id manifest.NamedResource, record *artifactRecord, changed ArtifactRead) {
	heads := [4]*authority{&record.authority, &record.revisionHead, &record.originHead, &record.acquisitionHead}
	var admissions uint64
	for i, head := range heads {
		if changed&(1<<i) != 0 {
			sh.requireCapacityLocked(*head)
			if head.generation == 0 {
				admissions++
			}
		}
	}
	if record.publication == ^uint64(0) || !sh.canAdmit(admissions) {
		sh.mu.Unlock()
		panic("store: authority generation exhausted")
	}
	record.publication++
	for i, head := range heads {
		if changed&(1<<i) != 0 {
			if head.generation == 0 {
				sh.admitAbsenceLocked(id, contentFacet+facet(i), nil)
			}
			*head = sh.advanceLocked(*head)
		}
	}
}
