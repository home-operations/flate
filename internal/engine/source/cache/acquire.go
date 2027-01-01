// Package cache acquires verified source bytes into immutable memory or OCI-backed filesystems.
package cache

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content/oci"
	"oras.land/oras-go/v2/errdef"

	"github.com/home-operations/flate/internal/core/keylock"
	"github.com/home-operations/flate/pkg/manifest"
)

const prefix = "flate."

const maxTrailingBytes = 1 << 20

const accessInterval = time.Second

// ArchiveKey identifies an archive and its source-ignore policy.
// Content MUST include the effective credentials used by the producer.
type ArchiveKey struct {
	// Content describes the producer inputs.
	Content any
	Ignore  string
	Policy  string
	// Required lists unprefixed descriptor annotation names; it does not affect identity.
	Required []string
}

func (k *ArchiveKey) shapeVersion() int {
	if k.Policy == fixedPolicy {
		return fixedShapeVersion
	}
	return archiveShapeVersion
}

// RenderMode identifies the acquisition phase of rendered content.
type RenderMode uint8

const (
	// RenderPending validates accepted history, then coalesces immutable work until Close.
	RenderPending RenderMode = iota + 1
	// RenderAccepted persists only complete accepted render history with identified backing.
	RenderAccepted
)

// BlobKey identifies single-file content.
// Content MUST include the effective credentials used by the producer.
type BlobKey struct {
	// Content describes the producer inputs, or a nonempty identity for rendered content.
	Content any
	// Render selects pending work or accepted history; zero denotes source content.
	Render RenderMode
	// Lookups belongs to one renderer preparation and must not be shared across concurrent calls.
	Lookups *RenderLookups
	// Validate checks a candidate against this caller's inputs under the acquisition lock.
	// Streams belong to the callback; the callback never affects identity.
	Validate func(context.Context, fs.FS) (bool, error)
	// Observe receives the validated candidate or nil before production, once per call.
	// Returning true completes this call without producing or publishing a generation.
	Observe func(context.Context, fs.FS) (bool, error)
	// Required lists unprefixed descriptor annotation names; it does not affect identity.
	Required []string
}

type blobRoot struct {
	*os.Root

	once sync.Once
	path string
	info fs.FileInfo
	err  error
}

func (r *blobRoot) matches(owner *os.Root) (bool, error) {
	info, err := owner.Stat(r.path)
	if err != nil {
		return false, err //nolint:wrapcheck // Preserve the rooted path error.
	}
	return os.SameFile(info, r.info), nil
}

func (r *blobRoot) current(owner *os.Root) (*os.Root, bool, error) {
	same, err := r.matches(owner)
	if err != nil {
		return nil, false, err
	}
	if same {
		return r.Root, false, nil
	}
	current, err := owner.OpenRoot(r.path)
	return current, true, err //nolint:wrapcheck // blobRoot.current forwards the OpenRoot PathError with its cache path and operation.
}

// Cache owns acquired generations until Close. Readers MUST finish before Close.
type Cache struct {
	root          *os.Root
	blobRoots     [len(blobAlgorithms)]blobRoot
	store         *oci.Store
	locks         *keylock.KeyMap[string]
	entries       sync.Map
	persistBlob   bool
	snapshot      atomic.Pointer[storeSnapshot]
	snapshotState storeSnapshot
	snapshotDirty atomic.Bool
}

func (c *Cache) blobRoot(algorithm digest.Algorithm) (*blobRoot, error) {
	root := &c.blobRoots[slices.Index(blobAlgorithms[:], algorithm)]
	root.once.Do(func() {
		root.path = filepath.Join(blobDir(), algorithm.String())
		root.Root, root.err = c.root.OpenRoot(root.path)
		if root.err == nil {
			root.info, root.err = root.Stat(".")
		}
	})

	return root, root.err
}

type entry struct {
	inventoryKey string
	history      *historyRecord
	// Descriptor fields MUST remain immutable after ready publishes them.
	ready      atomic.Bool
	fs         fs.FS
	descriptor ocispec.Descriptor
	stored     ocispec.Descriptor
	resolved   time.Time
	touched    atomic.Int64
	git        *GitGeneration
	outcome    *outcome
	unloaded   bool
	unverified bool
	waveResult *entry
	waveErr    error
}

func (e *entry) hasPayload() bool { return e != nil && (e.fs != nil || e.git != nil) }

// Error MUST retain manifest.ErrFlux and the underlying cause.
type Error struct{ Err error }

func (e *Error) Error() string   { return "cache: " + e.Err.Error() }
func (e *Error) Unwrap() []error { return []error{manifest.ErrFlux, e.Err} }

type acquireKey struct {
	lookup       *manifest.WorkRecord
	producer     acquisitionProducer
	id           string
	required     []string
	lookupOnly   bool
	metadataOnly bool
	accepted     string
	lookups      *RenderLookups
	render       bool
	policy       Policy
}

func (k *acquireKey) prepare(work *manifest.AcquisitionWork) {
	if k.id == "" {
		k.id = k.producer.identity()
		work.Prepare(k.id, k.render)
	}
}

type producerError struct {
	error

	causes [2]error
}

func newProducerError(err error) *producerError {
	return &producerError{error: err, causes: [2]error{manifest.ErrFlux, err}}
}

func topLevelProducerError(err error) (*producerError, bool) {
	// A joined cleanup failure must retain cache failure attribution.
	producer, ok := errors.AsType[*producerError](err)
	return producer, ok && errors.Is(producer, err)
}

func classifyProducerFailure(ctx context.Context, err error) error {
	producer, ok := topLevelProducerError(err)
	if !ok {
		return err
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		if _, cacheFailure := errors.AsType[*Error](producer.error); !cacheFailure {
			cause := context.Cause(ctx)
			if !errors.Is(cause, context.Canceled) {
				cause = errors.Join(context.Canceled, cause)
			}
			return newProducerError(cause)
		}
	}
	if CredentialsUnavailable(producer.error) {
		return newProducerError(MachineCredentialErr(producer.error))
	}
	return err
}

// readerError marks a failure of the archive consumer that the producer only observes as a failed write.
type readerError struct{ error }

func (e *readerError) Unwrap() error     { return e.error }
func (e *producerError) Unwrap() []error { return e.causes[:] }

// Acquire publishes a complete archive or revalidates its previous generation after produce succeeds.
// Its acquisition identity is empty on failure.
func (c *Cache) Acquire(
	ctx context.Context,
	key ArchiveKey,
	policyValue *Policy,
	produce func(context.Context, ProducerInput) (ProducerResult, error),
) (fs.FS, ocispec.Descriptor, string, error) {
	policy := *policyValue

	switch key.Policy {
	case "", "source", "bucket", fixedPolicy, extractPolicy:
	default:
		return nil, ocispec.Descriptor{}, "", &Error{
			manifest.NewError(manifest.ErrInput, nil, fmt.Sprintf("unknown archive policy %q", key.Policy)),
		}
	}
	producer := archiveProducer{key: key}
	e, id, err := c.acquire(
		ctx, new(acquireKey{producer: producer, required: key.Required}), &policy,
		acquisitionCallbacks{produce: func(ctx context.Context, c *Cache, staged *payload) (*entry, error) {
			return producer.produce(ctx, c, staged, produce)
		}},
	)
	if err != nil {
		return nil, ocispec.Descriptor{}, "", err
	}
	descriptor := e.descriptor
	descriptor.Annotations = maps.Clone(descriptor.Annotations)
	if key.Policy == fixedPolicy {
		fingerprint, err := e.fs.(*tarFS).treeIdentity( //nolint:errcheck // archiveProducer publishes *tarFS for archive acquisition; corruption must panic.
			ctx,
		)
		if err != nil {
			return nil, ocispec.Descriptor{}, "", &Error{err}
		}
		if descriptor.Annotations == nil {
			descriptor.Annotations = make(map[string]string)
		}
		descriptor.Annotations["flate.tree-digest"] = "sha256:" + fingerprint
	}
	return e.fs, descriptor, id, nil
}

// CanPersistRenders reports whether the cache owner can persist accepted renders.
func (c *Cache) CanPersistRenders() bool { return c.persistBlob }

// Blob returns an immutable filesystem over a complete generation. A nil producer only looks up
// a fresh generation; zero Policy.MaxAge with a producer replaces the generation.
// Unchanged production retains the previous payload and replaces its upstream metadata.
// A successful generation rejected by Validate is returned once without being retained for reuse.
// Its acquisition identity is empty on failure.
func (c *Cache) Blob(
	ctx context.Context,
	key BlobKey,
	policyValue *Policy,
	produce func(context.Context, ProducerInput) (ProducerResult, error),
) (fs.FS, ocispec.Descriptor, string, error) {
	policy := *policyValue

	switch key.Render {
	case 0, RenderPending, RenderAccepted:
	default:
		return nil, ocispec.Descriptor{}, "", &Error{
			manifest.NewError(manifest.ErrInput, nil, fmt.Sprintf("unknown render mode %d", key.Render)),
		}
	}
	if key.Render != 0 {
		stub, identity, err := c.prepareRenderBlob(ctx, &key, produce == nil)
		if err != nil || stub != nil {
			return stub, ocispec.Descriptor{}, identity, err
		}
		key.Required = nil
	}
	policy.memoryOnly = key.Render == RenderPending
	producer := blobProducer{content: key.Content, render: key.Render}
	request := acquireKey{
		producer:   producer,
		required:   key.Required,
		lookupOnly: produce == nil,
		render:     key.Render != 0,
	}
	if key.Render != 0 {
		content := key.Content.(string) //nolint:errcheck // Rendered blobs require a string content identity.
		if key.Lookups != nil {
			key.Lookups.prepare(content, key.Render, &request, policy.Work)
		}
		if key.Render == RenderPending && c.CanPersistRenders() && policy.MaxAge != 0 {
			request.accepted, request.lookups = content, key.Lookups
		}
	}
	var validate func(context.Context, *entry) (bool, error)
	if key.Validate != nil {
		validate = func(ctx context.Context, e *entry) (bool, error) { return key.Validate(ctx, e.fs) }
	}
	e, id, err := c.acquire(
		ctx, new(request), &policy,
		acquisitionCallbacks{
			validate: validate,
			observe:  key.observer(),
			produce: func(ctx context.Context, c *Cache, staged *payload) (*entry, error) {
				return producer.produce(ctx, c, staged, produce)
			},
		},
	)
	if err != nil {
		return nil, ocispec.Descriptor{}, "", err
	}
	if e == nil {
		return nil, ocispec.Descriptor{}, "", nil
	}
	if c.store != nil && !policy.memoryOnly {
		if _, err := c.root.Stat(
			e.fs.(fileFS).backingPath, //nolint:errcheck // blobProducer publishes fileFS for persisted blobs; corruption must panic.
		); err != nil {
			return nil, ocispec.Descriptor{}, "", &Error{err}
		}
	}
	return e.fs, e.descriptor, id, nil
}

func (k *BlobKey) observer() func(context.Context, *entry) (bool, error) {
	if k.Observe == nil {
		return nil
	}
	observed := false
	return func(ctx context.Context, e *entry) (bool, error) {
		if observed {
			return false, nil
		}
		observed = true
		var generation fs.FS
		if e != nil {
			generation = e.fs
		}
		return k.Observe(ctx, generation)
	}
}

// Inventory lookup MUST validate the backing file without opening the payload.
func (c *Cache) renderMetadata(
	ctx context.Context,
	key *acquireKey,
	work *manifest.AcquisitionWork,
) (ocispec.Descriptor, error) {
	if value, ok := c.entries.Load(key.id); ok {
		current := value.(*entry) //nolint:errcheck // Cache.entries writers publish only *entry; corruption must panic.
		if current.ready.Load() && time.Now().UnixNano()-current.touched.Load() < int64(accessInterval) {
			memory := work.Lookup(key.id)
			memory.Add(&manifest.WorkCounts{Attempts: 1, CacheService: 1})
			descriptor, err := c.renderDescriptor(current)
			memory.Finish(err)
			return descriptor, err
		}
	}

	request := *key
	request.lookupOnly = true
	request.metadataOnly = true
	request.policy = Policy{MaxAge: Forever, Work: work}
	e, err := c.acquireOnce(ctx, &request, acquisitionCallbacks{})
	if err != nil {
		return ocispec.Descriptor{}, err
	}
	if !e.ready.Load() {
		e.ready.Store(true)
	}
	return c.renderDescriptor(e)
}

func (c *Cache) renderDescriptor(e *entry) (ocispec.Descriptor, error) {
	root := &c.blobRoots[slices.Index(blobAlgorithms[:], e.stored.Digest.Algorithm())]
	current, temporary, err := root.current(c.root)
	if err != nil {
		return ocispec.Descriptor{}, &Error{err}
	}
	if temporary {
		defer func() { _ = current.Close() }()
	}
	info, err := current.Stat(e.stored.Digest.Encoded())
	if err != nil {
		return ocispec.Descriptor{}, &Error{err}
	}
	if !info.Mode().IsRegular() {
		return ocispec.Descriptor{}, &Error{
			fmt.Errorf("%w: render blob is not a regular file", fs.ErrInvalid),
		}
	}
	return e.descriptor, nil
}

func (c *Cache) renderEnabled(ctx context.Context, content string) (bool, error) {
	if content == "" {
		return false, &Error{
			manifest.NewError(manifest.ErrInput, nil, "render blob content must be a nonempty identity"),
		}
	}
	if !c.CanPersistRenders() {
		if err := ctx.Err(); err != nil {
			return false, &Error{err}
		}
	}
	return c.CanPersistRenders(), nil
}

func (c *Cache) acquireOnce(ctx context.Context, key *acquireKey, callbacks acquisitionCallbacks) (*entry, error) {
	work := key.policy.Work.Lookup(key.id)
	key.lookup = work
	work.Add(&manifest.WorkCounts{Attempts: 1})
	result, err := c.acquireCandidate(ctx, key, callbacks)
	if err == nil && callbacks.observe != nil {
		var handled bool
		handled, err = callbacks.observe(ctx, result)
		if err == nil && ctx.Err() != nil {
			err = &Error{ctx.Err()}
		}
		if handled || err != nil {
			result = nil
		} else if result == nil {
			callbacks.observe = nil
			pending := *key
			// Accepted backing is the immutable observation for this operation; recheck only pending work.
			pending.accepted = ""
			result, err = c.acquireCandidate(ctx, &pending, callbacks)
		}
	}
	work.Finish(err)
	return result, err
}

func (c *Cache) acquireCandidate(
	ctx context.Context,
	keyValue *acquireKey,
	callbacks acquisitionCallbacks,
) (*entry, error) {
	key := *keyValue
	if !key.policy.memoryOnly {
		c.prepareSnapshot()
	}
	value, ok := c.entries.Load(key.id)
	if !ok {
		value, _ = c.entries.LoadOrStore(key.id, &entry{unloaded: c.store != nil && !key.policy.memoryOnly})
	}
	observed := value.(*entry) //nolint:errcheck // Cache.entries writers publish only *entry; corruption must panic.
	release, err := c.locks.Acquire(ctx, key.id)
	if err != nil {
		return nil, &Error{err}
	}
	defer release()
	candidate, err := c.acceptedCandidate(ctx, &key, callbacks.validate)
	if candidate != nil || err != nil {
		return candidate, err
	}
	candidates, err := c.waveCandidate(ctx, &key, observed, callbacks.validate)
	candidate, rejected := candidates.candidate, candidates.rejected
	if candidate != nil || err != nil {
		return candidate, err
	}

	var e *entry
	if v, ok := c.entries.Load(key.id); ok {
		e = v.(*entry) //nolint:errcheck // Cache.entries may publish another *entry before this lock is acquired; corruption must panic.
	} else {
		e = observed
		c.entries.Store(key.id, e)
	}
	if err := c.restoreCandidate(ctx, &key, e); err != nil {
		return nil, err
	}

	if err := c.replayOutcome(&key, e); err != nil {
		return nil, err
	}
	if e != nil && e != rejected && fresh(e.resolved, key.policy.MaxAge) {
		candidate, candidateErr := c.freshCandidate(ctx, &key, e, callbacks.validate)
		if candidate != nil || candidateErr != nil {
			return candidate, candidateErr
		}
	}

	if callbacks.observe != nil {
		return nil, nil //nolint:nilnil // Absence reaches admission before the same operation attempts production.
	}
	if key.lookupOnly {
		return nil, c.missingGeneration(&key, e)
	}
	return c.attempt(ctx, &key, e, callbacks)
}

func (c *Cache) validCandidate(
	ctx context.Context,
	work *manifest.AcquisitionWork,
	validate func(context.Context, *entry) (bool, error),
	e *entry,
) (bool, error) {
	if validate == nil {
		return true, nil
	}
	record := work.Validate()
	record.Add(&manifest.WorkCounts{Attempts: 1})
	valid, err := validate(ctx, e)
	record.Finish(err)
	if err != nil {
		return false, &Error{err}
	}
	return valid, nil
}

func (c *Cache) loadEntry(ctx context.Context, keyValue *acquireKey, maxAge time.Duration, e *entry) error {
	key := *keyValue
	desc, err := c.store.Resolve(ctx, key.id)
	if errors.Is(err, errdef.ErrNotFound) {
		e.unloaded = false
		return nil
	}
	if err != nil {
		return &Error{err}
	}
	if desc.MediaType == ocispec.MediaTypeImageManifest {
		o, err := c.readOutcome(ctx, &desc)
		if err != nil {
			return err
		}
		e.stored, e.outcome, e.unloaded = desc, o, false
		if o == nil {
			e.stored = ocispec.Descriptor{}
		}
		return nil
	}
	upstream, at, valid := decode(&desc, key.required)
	if valid {
		e.stored = desc
	}
	if valid && fresh(at, maxAge) {
		e.descriptor, e.resolved = upstream, at
		if err := key.producer.restore(ctx, c, desc, e); err != nil {
			return &Error{err}
		}
	}
	e.unloaded = valid && e.resolved.IsZero()
	return nil
}

func (c *Cache) touch(e *entry) error {
	if e.stored.Digest == "" {
		return nil
	}
	touched := e.touched.Load()
	if touched == 0 {
		info, err := c.root.Stat(blobPath(e.stored.Digest))
		if err != nil {
			return &Error{err}
		}
		touched = info.ModTime().UnixNano()
		e.touched.Store(touched)
	}
	now := time.Now()
	// Sweep allows the same interval so coalescing never retires a recent access early.
	if now.UnixNano()-touched < int64(accessInterval) {
		return nil
	}
	if err := c.root.Chtimes(blobPath(e.stored.Digest), now, now); err != nil {
		return &Error{err}
	}
	e.touched.Store(now.UnixNano())
	return nil
}

// Forever retains a successfully resolved pin regardless of elapsed time.
const Forever time.Duration = -1

func fresh(at time.Time, maxAge time.Duration) bool {
	return !at.IsZero() && (maxAge < 0 || maxAge > 0 && time.Since(at) < maxAge)
}

//nolint:nonamedreturns // Deferred cleanup must clear successful results and join cleanup errors, including during panic unwinding.
func (c *Cache) fill(
	ctx context.Context, keyValue *acquireKey,
	previous *entry,
	callbacks acquisitionCallbacks,
) (result *entry, resultErr error) {
	key := *keyValue
	if key.policy.Admit != nil {
		release, err := key.policy.Admit(ctx)
		if err != nil {
			return nil, err
		}
		defer release()
	}
	staged := payload{key: key, previous: previous}
	work := key.policy.Work.Physical()
	defer func() {
		if staged.attempted {
			work.Finish(resultErr)
		}
		if staged.unchanged && resultErr == nil {
			key.lookup.Add(&manifest.WorkCounts{CacheService: 1})
		}
	}()
	staged.writer = &staged.memory
	var repairName string
	defer func() {
		cleanup := staged.cleanup(c.root, repairName)
		if cleanup != nil {
			result = nil
			resultErr = errors.Join(resultErr, cleanup)
		}
	}()
	if c.store != nil && !key.policy.memoryOnly {
		staged.disk, staged.writer = c, nil
	}
	e, repair, err := c.producePayload(ctx, &staged, callbacks)
	repairName = repair
	return e, err
}

func (c *Cache) producePayload(
	ctx context.Context, staged *payload, callbacks acquisitionCallbacks,
) (*entry, string, error) {
	key := &staged.key
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	staged.attempted = true
	key.policy.Work.Physical().Add(&manifest.WorkCounts{Attempts: 1})
	var e *entry
	var err error
	if callbacks.revalidate != nil {
		e, err = callbacks.revalidate(ctx, c, staged)
		if err != nil {
			return nil, "", err
		}
	}
	if key.policy.Timeout != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *key.policy.Timeout)
		defer cancel()
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, "", ctxErr
	}
	if e == nil && staged.disk != nil && !key.render {
		if stageErr := staged.stage(); stageErr != nil {
			return nil, "", stageErr
		}
	}
	if e == nil {
		e, err = callbacks.produce(ctx, c, staged)
	}
	if err != nil {
		return nil, "", classifyProducerFailure(ctx, err)
	}
	if key.policy.Timeout != nil && ctx.Err() != nil {
		return nil, "", ctx.Err()
	}
	// Missing optional frames MUST preserve local output and the previous generation.
	if key.render && staged.written == 0 && !staged.unchanged {
		return nil, "", ctx.Err()
	}
	return c.publishPayload(ctx, staged, e, callbacks.validate)
}

func (c *Cache) publishPayload(
	ctx context.Context, staged *payload, e *entry, validate func(context.Context, *entry) (bool, error),
) (*entry, string, error) {
	key := &staged.key
	e.resolved = time.Now().UTC()
	var stored ocispec.Descriptor
	var repairName string
	if c.store != nil && !key.policy.memoryOnly {
		var err error
		stored, repairName, err = c.persistPayload(ctx, key, staged, e)
		if err != nil {
			return nil, repairName, err
		}
	}

	valid, err := c.validCandidate(ctx, key.policy.Work, validate, e)
	if key.policy.Timeout != nil && ctx.Err() != nil {
		return nil, repairName, ctx.Err()
	}
	if !valid {
		e.resolved = time.Time{}
		return e, repairName, err
	}
	if err := c.tagPayload(ctx, key, e, &stored); err != nil {
		return nil, repairName, err
	}

	return e, repairName, nil
}

func (c *Cache) tagPayload(ctx context.Context, key *acquireKey, e *entry, stored *ocispec.Descriptor) error {
	if c.store != nil && !key.policy.memoryOnly {
		if err := c.tag(ctx, stored, key.id); err != nil {
			return fmt.Errorf("tag cache generation: %w", err)
		}
		e.stored = *stored
	}
	return nil
}

func decode(storedValue *ocispec.Descriptor, required []string) (ocispec.Descriptor, time.Time, bool) {
	stored := *storedValue
	a := maps.Clone(stored.Annotations)
	delete(a, ocispec.AnnotationRefName)
	at, err := time.Parse(time.RFC3339Nano, a[prefix+"resolved-at"])
	size, sizeErr := strconv.ParseInt(a[prefix+"upstream-size"], 10, 64)
	d := digest.Digest(a[prefix+"upstream-digest"])
	valid := stored.Digest.Validate() == nil && err == nil && sizeErr == nil && size >= 0 &&
		(d == "" || d.Validate() == nil)
	for _, field := range required {
		valid = valid && a[prefix+field] != ""
		if field == "object-count" {
			count, err := strconv.Atoi(a[prefix+field])
			valid = valid && err == nil && count >= 0
		}
	}
	mediaType := a[prefix+"upstream-media-type"]
	for _, k := range []string{"resolved-at", "upstream-digest", "upstream-size", "upstream-media-type"} {
		delete(a, prefix+k)
	}
	return ocispec.Descriptor{Digest: d, Size: size, MediaType: mediaType, Annotations: a}, at, valid
}

func (c *Cache) restoreCandidate(ctx context.Context, key *acquireKey, e *entry) error {
	if e != nil && e.unloaded && !key.policy.memoryOnly {
		if err := c.loadEntry(ctx, key, key.policy.MaxAge, e); err != nil {
			return err
		}
	}
	return nil
}

func (c *Cache) prepareRenderBlob(ctx context.Context, key *BlobKey, lookupOnly bool) (fs.FS, string, error) {
	id, ok := key.Content.(string)
	if !ok || id == "" {
		return nil, "", &Error{
			manifest.NewError(manifest.ErrInput, nil, "render blob content must be a nonempty identity"),
		}
	}
	if key.Render == RenderAccepted {
		enabled, err := c.renderEnabled(ctx, id)
		if err != nil {
			return nil, "", err
		}
		if !enabled {
			if lookupOnly {
				return nil, "", &Error{errdef.ErrNotFound}
			}
			return fileFS{
				name: payloadName,
				open: func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("")), nil },
			}, id, nil
		}
	}
	return nil, "", nil
}

func (c *Cache) replayOutcome(key *acquireKey, e *entry) error {
	if e != nil && e.outcome != nil {
		freshness := e.outcome.observe(time.Now().UTC())

		if freshness.fresh {
			key.lookup.Add(&manifest.WorkCounts{CacheService: 1})
			if err := c.touch(e); err != nil {
				return err
			}
			return e.outcome.replay()
		}
	}
	return nil
}

func (c *Cache) missingGeneration(key *acquireKey, e *entry) error {
	if e != nil && e.stored.Digest == "" && e.resolved.IsZero() {
		c.entries.CompareAndDelete(key.id, e)
	}
	return &Error{errdef.ErrNotFound}
}
