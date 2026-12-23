package cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/errdef"

	"github.com/home-operations/flate/internal/engine/source/safepath"
)

func (c *Cache) publish(
	ctx context.Context,
	staged *payload,
	e *entry,
) (ocispec.Descriptor, string, error) {
	var input io.Reader
	size := int64(staged.memory.Len())
	if staged.file != nil {
		if _, err := staged.file.Seek(0, io.SeekStart); err != nil {
			return ocispec.Descriptor{}, "", fmt.Errorf("rewind cache payload: %w", err)
		}
		info, err := staged.file.Stat()
		if err != nil {
			return ocispec.Descriptor{}, "", err //nolint:wrapcheck // Cache.publish forwards the staging file Stat PathError for cache classification.
		}
		size, input = info.Size(), staged.file
	} else {
		input = bytes.NewReader(staged.memory.Bytes())
	}
	stored := e.storedDescriptor(staged.hash.Digest(), size)
	if err := c.store.Push(ctx, stored, input); err != nil {
		if !errors.Is(err, errdef.ErrAlreadyExists) {
			return stored, "", fmt.Errorf("publish cache payload: %w", err)
		}
		repair, repairErr := c.repairPayload(ctx, staged, &stored)
		return stored, repair, repairErr
	}
	return stored, "", nil
}

func (c *Cache) tag(ctx context.Context, desc *ocispec.Descriptor, id string) error {
	// A broken index destination must fail acquisition before readers can
	// observe a tag that cannot be committed at Close.
	if err := checkIndex(c.root); err != nil {
		return err
	}
	if err := c.store.Tag(ctx, *desc, id); err != nil {
		return fmt.Errorf("tag %q: %w", id, err)
	}
	c.snapshotDirty.Store(true)
	return nil
}

func (e *entry) storedDescriptor(payload digest.Digest, size int64) ocispec.Descriptor {
	stored := ocispec.Descriptor{
		MediaType:   "application/octet-stream",
		Digest:      payload,
		Size:        size,
		Annotations: maps.Clone(e.descriptor.Annotations),
	}
	if stored.Annotations == nil {
		stored.Annotations = make(map[string]string)
	}
	for k, v := range map[string]string{
		"resolved-at":         e.resolved.Format(time.RFC3339Nano),
		"upstream-digest":     e.descriptor.Digest.String(),
		"upstream-size":       strconv.FormatInt(e.descriptor.Size, 10),
		"upstream-media-type": e.descriptor.MediaType,
	} {
		if v == "" {
			delete(stored.Annotations, prefix+k)
			continue
		}
		stored.Annotations[prefix+k] = v
	}
	return stored
}

func (p *payload) cleanup(root *os.Root, repairName string) error {
	var cleanup error
	if p.discard != nil {
		cleanup = p.discard()
	}
	if p.file != nil {
		cleanup = errors.Join(cleanup, p.file.Close())
	}
	for _, name := range [2]string{p.name, repairName} {
		if name != "" {
			cleanup = errors.Join(cleanup, root.Remove(name))
		}
	}
	return cleanup
}

func (c *Cache) persistPayload(
	ctx context.Context,
	key *acquireKey,
	staged *payload,
	e *entry,
) (ocispec.Descriptor, string, error) {
	var stored ocispec.Descriptor
	var repairName string
	var err error
	if !staged.unchanged && staged.writer == nil {
		if stageErr := staged.stage(); stageErr != nil {
			return ocispec.Descriptor{}, repairName, stageErr
		}
	}
	if staged.unchanged {
		stored = e.storedDescriptor(e.stored.Digest, e.stored.Size)
	} else {
		stored, repairName, err = c.publish(ctx, staged, e)
		if err != nil {
			return ocispec.Descriptor{}, repairName, err
		}
		if restoreErr := key.producer.restore(ctx, c, stored, e); restoreErr != nil {
			return ocispec.Descriptor{}, repairName, restoreErr
		}
	}
	if staged.file != nil {
		closeErr := staged.file.Close()
		staged.file = nil
		removeErr := c.root.Remove(staged.name)
		if removeErr == nil {
			staged.name = ""
		}
		if joinErr := errors.Join(closeErr, removeErr); joinErr != nil {
			return ocispec.Descriptor{}, repairName, joinErr
		}
	}
	return stored, repairName, nil
}

func (c *Cache) repairPayload(ctx context.Context, staged *payload, stored *ocispec.Descriptor) (string, error) {
	info, err := c.root.Stat(blobPath(stored.Digest))
	if err != nil {
		return "", err //nolint:wrapcheck // repairPayload forwards the retained blob Stat PathError.
	}
	if info.Size() == stored.Size {
		if prior := staged.previous; prior.hasPayload() && !prior.unverified && prior.stored.Digest == stored.Digest {
			return "", nil
		}
		return "", c.verifyBlob(ctx, stored)
	}
	if staged.file == nil {
		if err := staged.stage(); err != nil {
			return "", err
		}
	}
	tmp := staged.file
	{
		name, err := filepath.Rel(c.root.Name(), tmp.Name())
		if err != nil {
			return "", fmt.Errorf("locate cache payload: %w", err)
		}
		name, err = safepath.ArchiveName(name)
		if err != nil {
			return "", err
		}
		if err := tmp.Chmod(immutableFileMode); err != nil {
			return "", err //nolint:wrapcheck // repairPayload forwards the staging file Chmod PathError.
		}
		repair := acquirePath(uuid.NewString())
		if err := c.root.Link(name, repair); err != nil {
			return "", err //nolint:wrapcheck // repairPayload forwards the rooted repair Link PathError.
		}
		if err := c.root.Rename(repair, blobPath(stored.Digest)); err != nil {
			return repair, err //nolint:wrapcheck // repairPayload retains the repair path and rooted Rename PathError.
		}
	}
	return "", nil
}
