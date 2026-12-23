package cache

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/errdef"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
)

func TestClose_PublishesOnlyCurrentTagsOnFinalRelease(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	c := cachetest.New(t, root, New)
	shared := cachetest.New(t, root, New)
	path := filepath.Join(root, indexPath())
	before, err := os.Stat(path)
	assert.NoError(t, err)
	initial, err := os.ReadFile(path)
	assert.NoError(t, err)
	for _, data := range []string{"old", "current"} {
		_, _, _, err = c.Blob(t.Context(), BlobKey{Content: "moving"}, &Policy{},
			producer([]byte(data), &ocispec.Descriptor{}))
		assert.NoError(t, err)
	}
	assert.NoError(t, c.Close())
	uncommitted, err := os.ReadFile(path)
	assert.NoError(t, err)
	assert.Diff(t, uncommitted, initial)
	view, _, _, err := shared.Blob(t.Context(), BlobKey{Content: "moving"}, &Policy{MaxAge: Forever}, nil)
	assert.NoError(t, err)
	payload, err := fs.ReadFile(view, payloadName)
	assert.NoError(t, err)
	assert.Equal(t, string(payload), "current")
	assert.NoError(t, shared.Close())
	after, err := os.Stat(path)
	assert.NoError(t, err)
	assert.Equal(t, os.SameFile(before, after), false)
	saved, err := os.ReadFile(path)
	assert.NoError(t, err)
	var index ocispec.Index
	assert.NoError(t, json.Unmarshal(saved, &index))
	assert.Equal(t, len(index.Manifests), 1)
	assert.Equal(t, index.Manifests[0].Digest, digest.FromString("current"))
	assert.Equal(t, index.Manifests[0].Annotations[ocispec.AnnotationRefName] != "", true)
}

func TestClose_FailedPublicationDiscardsSnapshot(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	key := BlobKey{Content: "moving"}
	c := cachetest.New(t, root, New)
	_, _, id, err := c.Blob(t.Context(), key, &Policy{}, producer([]byte("old"), &ocispec.Descriptor{}))
	assert.NoError(t, err)
	snapshot := c.snapshot.Load()
	assert.NoError(t, c.Close())
	c = cachetest.New(t, root, New)
	assert.Equal(t, c.snapshot.Load() == snapshot, true)
	_, _, _, err = c.Blob(t.Context(), key, &Policy{}, producer([]byte("new"), &ocispec.Descriptor{}))
	assert.NoError(t, err)
	path := filepath.Join(root, indexPath())
	assert.NoError(t, os.Rename(path, path+".saved"))
	assert.NoError(t, os.Mkdir(path, cacheDirectoryMode))
	assert.Equal(t, errors.Is(c.Close(), os.ErrInvalid), true)
	assert.NoError(t, os.Remove(path))
	assert.NoError(t, os.Rename(path+".saved", path))
	c = cachetest.New(t, root, New)
	got, err := c.store.Resolve(t.Context(), id)
	assert.NoError(t, err)
	assert.Equal(t, got.Digest, digest.FromString("old"))
}

func TestNew_SnapshotStartsAtOCIUse(t *testing.T) {
	t.Parallel()
	c, err := New(t.Context(), t.TempDir())
	assert.NoError(t, err)
	defer func() { assert.NoError(t, c.Close()) }()
	assert.FatalIf(t, c.snapshot.Load() != nil, "%s", "unused cache retained an OCI snapshot")

	_, err = c.acquireOnce(t.Context(), &acquireKey{id: "missing", lookupOnly: true}, acquisitionCallbacks{})
	assert.FatalIf(t, !errors.Is(err, errdef.ErrNotFound), "lookup error = %v, want not found", err)
	assert.FatalIf(t, c.snapshot.Load() == nil, "%s", "OCI lookup did not prepare a reusable snapshot")

	assert.NoError(t, c.Close())
	owners.mu.Lock()
	_, published := owners.indexes[c.root.Name()]
	owners.mu.Unlock()
	assert.FatalIf(t, published, "%s", "read-only lookup published a snapshot")

	root := t.TempDir()
	c, err = New(t.Context(), root)
	assert.NoError(t, err)
	key := ArchiveKey{Content: "snapshot publication", Policy: "fixed"}
	fill := producer(orderedArchive(t, "file", "content"), &ocispec.Descriptor{})
	_, _, _, err = c.Acquire(t.Context(), key, &Policy{MaxAge: Forever}, fill)
	assert.NoError(t, err)
	snapshot := c.snapshot.Load()
	assert.NoError(t, c.Close())
	index := snapshot.index
	c, err = New(t.Context(), root)
	assert.NoError(t, err)
	assert.FatalIf(t, c.snapshot.Load() != snapshot, "%s", "unchanged index did not reuse the published snapshot")

	_, _, _, err = c.Acquire(t.Context(), key, &Policy{MaxAge: Forever}, nil)
	assert.NoError(t, err)
	assert.NoError(t, c.Close())
	assert.FatalIf(t, &snapshot.index[0] != &index[0], "%s", "read-only run captured the snapshot files again")
}
