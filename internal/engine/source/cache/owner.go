package cache

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"weak"

	"github.com/gofrs/flock"
	"github.com/google/uuid"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content/oci"

	"github.com/home-operations/flate/internal/core/keylock"
)

type storeSnapshot struct {
	store     *oci.Store
	index     []byte
	layout    []byte
	histories map[string]*historyRecord
}

type owner struct {
	cache *Cache
	flush func() ([]byte, error)
	lock  *flock.Flock
	ready chan struct{}
	refs  int
	err   error
}

//nolint:gochecknoglobals // Cache owners for the same directory must share one process-wide registry.
var owners = struct {
	mu sync.Mutex

	stores  map[string]*owner
	indexes map[string]weak.Pointer[storeSnapshot]
}{stores: make(map[string]*owner), indexes: make(map[string]weak.Pointer[storeSnapshot])}

// New selects backing once. An empty root allocates no files or directories.
func New(ctx context.Context, root string) (*Cache, error) {
	if root == "" {
		return &Cache{locks: keylock.New[string]()}, nil
	}
	disk, err := openCacheRoot(root)
	if err != nil {
		return nil, err
	}
	root = disk.Name()
	owners.mu.Lock()
	if o := owners.stores[root]; o != nil {
		o.refs++
		owners.mu.Unlock()
		_ = disk.Close()
		select {
		case <-ctx.Done():
			owners.mu.Lock()
			if o.cache != nil {
				// This waiter can be the last borrower after the opener closes.
				owners.mu.Unlock()
				return nil, errors.Join(ctx.Err(), o.cache.Close())
			}
			o.refs--
			owners.mu.Unlock()
			return nil, ctx.Err()
		case <-o.ready:
			return o.cache, o.err
		}
	}
	o := &owner{
		ready: make(chan struct{}),
		refs:  1,
		lock:  flock.New(filepath.Join(disk.Name(), ociLock), flock.SetPermissions(privateFileMode)),
	}
	owners.stores[root] = o
	snapshot := owners.indexes[root].Value()
	owners.mu.Unlock()
	c, err := o.open(ctx, disk, snapshot)
	owners.mu.Lock()
	if err != nil {
		o.err = &Error{err}
		delete(owners.stores, root)
	} else {
		o.cache = c
	}
	close(o.ready)
	owners.mu.Unlock()
	return o.cache, o.err
}

func (o *owner) open(ctx context.Context, disk *os.Root, snapshot *storeSnapshot) (*Cache, error) {
	locked, err := o.lock.TryLock()
	if err == nil && !locked {
		slog.Info("cache: waiting for store lock", "root", disk.Name())
		locked, err = o.lock.TryLockContext(ctx, storeLockInterval)
	}
	if err == nil && !locked {
		err = ctx.Err()
		if err == nil {
			err = errors.New("store lock not acquired")
		}
	}
	var store *oci.Store
	if err == nil {
		store = snapshot.reopen(disk)
		if store == nil {
			store, err = openStore(ctx, disk)
			snapshot = nil
		}
	}
	c := &Cache{root: disk, store: store, locks: keylock.New[string](), persistBlob: processIdentity != ""}
	c.snapshotState.store = store
	c.snapshot.Store(snapshot)
	if err != nil {
		err = errors.Join(err, c.closeRoots(), o.lock.Close())
	} else {
		// All borrowers share one lock and may outlive the opening caller.
		store.AutoSaveIndex = false
		o.flush = func() ([]byte, error) { return publishIndex(context.WithoutCancel(ctx), disk, store) }
	}
	return c, err
}

func (s *storeSnapshot) reopen(disk *os.Root) *oci.Store {
	if s == nil || s.index == nil {
		return nil
	}
	data, readErr := disk.ReadFile(indexPath())
	layout, layoutErr := disk.ReadFile(filepath.Join(ociDir, ocispec.ImageLayoutFile))
	if readErr == nil && layoutErr == nil && bytes.Equal(data, s.index) && bytes.Equal(layout, s.layout) {
		return s.store
	}
	return nil
}

// Directory returns the resolved disk boundary, or empty for a memory owner.
func (c *Cache) Directory() string {
	if c == nil || c.root == nil {
		return ""
	}
	return c.root.Name()
}

func openCacheRoot(root string) (*os.Root, error) {
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, &Error{err}
	}
	resolved, err := filepath.EvalSymlinks(root)
	if errors.Is(err, os.ErrNotExist) {
		if mkdirAllErr := os.MkdirAll(root, cacheDirectoryMode); mkdirAllErr != nil {
			return nil, &Error{mkdirAllErr}
		}
		resolved, err = filepath.EvalSymlinks(root)
	}
	if err != nil {
		return nil, &Error{err}
	}
	root = resolved
	disk, err := os.OpenRoot(root)
	if err != nil {
		return nil, &Error{err}
	}
	return disk, nil
}

//nolint:gochecknoglobals // This immutable algorithm table fixes the ordering of the rooted blob stores.
var blobAlgorithms = [...]digest.Algorithm{digest.SHA256, digest.SHA384, digest.SHA512}

func (c *Cache) closeRoots() error {
	var err error
	for i := range c.blobRoots {
		if root := &c.blobRoots[i]; root.Root != nil {
			err = errors.Join(err, root.Close())
		}
	}
	return errors.Join(err, c.root.Close())
}

func openStore(ctx context.Context, root *os.Root) (*oci.Store, error) {
	store, err := oci.NewWithContext(ctx, filepath.Join(root.Name(), ociDir))
	if err == nil || ctx.Err() != nil {
		return store, err //nolint:wrapcheck // The cache owner classifies store-open errors once and preserves the original ORAS recovery failure.
	}
	data, readErr := root.ReadFile(indexPath())
	if errors.Is(readErr, os.ErrNotExist) || readErr == nil && json.Unmarshal(data, new(ocispec.Index)) == nil {
		return nil, err //nolint:wrapcheck // The cache owner classifies store-open errors once and preserves the original ORAS recovery failure.
	}
	if removeErr := root.Remove(indexPath()); removeErr != nil {
		return nil, errors.Join(err, removeErr)
	}
	slog.Debug("cache: rebuilding unreadable store index", "path", indexPath(), "root", root.Name(), "error", err)
	//nolint:wrapcheck // Preserve ORAS recovery error identity for cache classification.
	return oci.NewWithContext(
		ctx,
		filepath.Join(root.Name(), ociDir),
	)
}

func checkIndex(root *os.Root) error {
	info, err := root.Lstat(indexPath())
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect cache index: %w", err)
	}
	if !info.Mode().IsRegular() {
		return &fs.PathError{Op: "tag", Path: indexPath(), Err: fs.ErrInvalid}
	}
	return nil
}

// ORAS SaveIndex truncates in place and includes superseded digest-only
// records. Flate roots its graph exclusively at named tags.
func publishIndex(ctx context.Context, root *os.Root, store *oci.Store) ([]byte, error) {
	if err := checkIndex(root); err != nil {
		return nil, err
	}
	// Atomic rename must not bypass write permissions on an existing index.
	current, writeErr := root.OpenFile(indexPath(), os.O_WRONLY, 0)
	if writeErr == nil {
		writeErr = current.Close()
	}
	if writeErr != nil && !errors.Is(writeErr, fs.ErrNotExist) {
		return nil, fmt.Errorf("check cache index: %w", writeErr)
	}
	index := ocispec.Index{
		SchemaVersion: manifestSchemaVersion, MediaType: ocispec.MediaTypeImageIndex, Manifests: []ocispec.Descriptor{},
	}
	if err := store.Tags(ctx, "", func(tags []string) error {
		for _, tag := range tags {
			if err := ctx.Err(); err != nil {
				return err
			}
			desc, err := store.Resolve(ctx, tag)
			if err != nil {
				return fmt.Errorf("resolve tag %q: %w", tag, err)
			}
			if desc.Annotations[ocispec.AnnotationRefName] != tag {
				annotations := make(map[string]string, len(desc.Annotations)+1)
				maps.Copy(annotations, desc.Annotations)
				annotations[ocispec.AnnotationRefName] = tag
				desc.Annotations = annotations
			}
			index.Manifests = append(index.Manifests, desc)
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("list cache tags: %w", err)
	}
	data, err := json.Marshal(&index)
	if err != nil {
		return nil, fmt.Errorf("marshal cache index: %w", err)
	}
	path := acquirePath(uuid.NewString())
	file, err := root.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, privateFileMode)
	if err != nil {
		return nil, fmt.Errorf("stage cache index: %w", err)
	}
	_, err = file.Write(data)
	if err = errors.Join(err, file.Close(), ctx.Err()); err == nil {
		err = root.Rename(path, indexPath())
	}
	if err != nil {
		return nil, errors.Join(err, root.Remove(path))
	}
	return data, nil
}

// Close MUST follow all acquired readers. The final borrower publishes
// the index before releasing the directory lock.
func (c *Cache) Close() error {
	if c.store == nil {
		c.entries.Clear()
		return nil
	}
	owners.mu.Lock()
	o := owners.stores[c.root.Name()]
	if o == nil || o.cache != c {
		owners.mu.Unlock()
		return nil
	}
	o.refs--
	if o.refs != 0 {
		owners.mu.Unlock()
		return nil
	}
	delete(owners.stores, c.root.Name())
	if c.snapshotDirty.Load() {
		delete(owners.indexes, c.root.Name())
	}
	owners.mu.Unlock()
	var err error
	if c.snapshotDirty.Load() {
		var data []byte
		data, err = o.flush()
		if snapshot := c.snapshot.Load(); err == nil && snapshot != nil {
			snapshot.index = data
			c.saveSnapshot(snapshot)
		}
	}

	c.entries.Clear()
	if err = errors.Join(err, o.lock.Close(), c.closeRoots()); err != nil {
		return &Error{err}
	}
	return nil
}

func (c *Cache) saveSnapshot(snapshot *storeSnapshot) {
	snapshot.layout, _ = c.root.ReadFile(filepath.Join(ociDir, ocispec.ImageLayoutFile))
	c.entries.Range(func(_, value any) bool {
		entry := value.(*entry) //nolint:errcheck // Cache.entries writers publish only *entry; snapshot corruption must panic.
		if entry.inventoryKey != "" {
			if snapshot.histories == nil {
				snapshot.histories = map[string]*historyRecord{}
			}
			snapshot.histories[entry.inventoryKey] = entry.history
		}
		return true
	})
	owners.mu.Lock()
	defer owners.mu.Unlock()
	root := c.root.Name()
	pointer := weak.Make(snapshot)
	owners.indexes[root] = pointer
	if snapshot == &c.snapshotState {
		runtime.AddCleanup(snapshot, func(root string) {
			owners.mu.Lock()
			if owners.indexes[root] == pointer {
				delete(owners.indexes, root)
			}
			owners.mu.Unlock()
		}, root)
	}
}

func (c *Cache) prepareSnapshot() {
	if c.store == nil || c.snapshot.Load() != nil {
		return
	}
	c.snapshot.CompareAndSwap(nil, &c.snapshotState)
}
