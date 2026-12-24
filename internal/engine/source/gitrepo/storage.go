package gitrepo

import (
	"github.com/go-git/go-billy/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/storage/filesystem"
)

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
