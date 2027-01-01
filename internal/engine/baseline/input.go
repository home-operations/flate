package baseline

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/home-operations/flate/internal/engine/source/gitrepo"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/source/safepath"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// Directories shares one checkout admission across the scan paths of a single invocation.
type Directories map[string]*store.SourceArtifact

// Admit resolves disk coordinates before constructing a direct reader.
// Synthetic labels belong to already admitted inputs and MUST bypass this path.
func (d Directories) Admit(
	ctx context.Context,
	path, root string,
	scope manifest.WorkScope,
) (
	_ *store.SourceArtifact,
	_ string,
	resultErr error,
) {
	work := scope.Record(manifest.WorkPreparation, path)
	work.Add(&manifest.WorkCounts{Attempts: 1, OwnerPrepares: 1})
	defer func() { work.Finish(resultErr) }()
	location, err := gitrepo.Locate(ctx, path, root)
	if err != nil {
		return nil, "", err
	}
	input, err := d.input(ctx, location, scope)
	if err != nil {
		return nil, "", err
	}
	return input, location.ScanPath, nil
}

func (d Directories) input(
	ctx context.Context,
	location *gitrepo.Location,
	scope manifest.WorkScope,
) (*store.SourceArtifact, error) {
	if input := d[location.ContentRoot]; input != nil && location.LookupErr == nil {
		if err := checkScanRoot(location); err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := statScanPath(location.ScanPath); err != nil {
			return nil, err
		}
		return input, nil
	}
	directory, err := admitLocation(ctx, location, scope)
	if err != nil {
		return nil, err
	}
	defer func() { _ = directory.Close() }()
	input := directory.Artifact()
	d[location.ContentRoot] = input
	return input, nil
}

func admitLocation(
	ctx context.Context,
	location *gitrepo.Location,
	scope manifest.WorkScope,
) (*gittree.Directory, error) {
	if err := checkScanRoot(location); err != nil {
		return nil, err
	}
	work := scope.Record(manifest.WorkAcquisition, location.ContentRoot)
	work.Add(&manifest.WorkCounts{Attempts: 1, LocalAcquisitions: 1})
	directory, err := gittree.OpenDirectory(ctx, location)
	work.Finish(err)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return nil, manifest.NewError(manifest.ErrInput, fmt.Errorf("input path %q: %w", location.ScanPath, err), "")
	}
	if err := statScanPath(location.ScanPath); err != nil {
		_ = directory.Close()
		return nil, err
	}
	return directory, nil
}

func checkScanRoot(location *gitrepo.Location) error {
	if !safepath.Contains(location.ContentRoot, location.ScanPath) {
		return manifest.NewError(
			manifest.ErrInput,
			nil,
			fmt.Sprintf("input path %q is outside the source root at %q", location.ScanPath, location.ContentRoot),
		)
	}
	return nil
}

func statScanPath(path string) error {
	if _, err := os.Stat(path); err != nil {
		return manifest.NewError(manifest.ErrInput, fmt.Errorf("input path %q: %w", path, err), "")
	}
	return nil
}
