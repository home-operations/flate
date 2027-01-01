package gitrepo

import (
	"github.com/go-git/go-billy/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/storage"
	"github.com/go-git/go-git/v6/storage/filesystem"
)

// IndexReader keeps go-git's mutable checksum decoder private to one operation.
type IndexReader struct {
	Storer storage.Storer
	owner  *Location
}

// BorrowIndexReader reuses the index cache unless another reader owns the decoder.
func (l *Location) BorrowIndexReader() IndexReader {
	if l.readingIndex.CompareAndSwap(false, true) {
		return IndexReader{Storer: l.Repository.Storer, owner: l}
	}
	//nolint:errcheck // Locate opens local repositories with filesystem storage.
	backing := l.Repository.Storer.(*filesystem.Storage).Filesystem()
	return IndexReader{Storer: NewStorage(backing)}
}

// Release must follow the last index read, including submodule status lookups.
func (r IndexReader) Release() {
	if r.owner != nil {
		r.owner.readingIndex.Store(false)
		return
	}
	_ = r.Storer.(*filesystem.Storage).Close() //nolint:errcheck // Private readers always own filesystem storage.
}

// NewStorage keeps mutable indexes private to each caller without caching Git objects.
func NewStorage(backing billy.Filesystem) *filesystem.Storage {
	return filesystem.NewStorage(backing, noObjectCache{})
}

// A zero-capacity go-git LRU still allocates a 1,000-entry map on first use.
type noObjectCache struct{}

func (noObjectCache) Put(plumbing.EncodedObject) {}

//nolint:ireturn // go-git cache.Object requires plumbing.EncodedObject.
func (noObjectCache) Get(plumbing.Hash) (plumbing.EncodedObject, bool) { return nil, false }
func (noObjectCache) Clear()                                           {}
