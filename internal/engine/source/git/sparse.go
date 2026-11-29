package git

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/client"
	"github.com/go-git/go-git/v6/plumbing/transport"
)

//nolint:wrapcheck // Exact-phase errors only select a clean restart.
func (r *gitAcquisition) fetchBlobs(ctx context.Context, repo *git.Repository, wants []plumbing.Hash) error {
	missing := wants[:0]
	for _, hash := range wants {
		if _, err := repo.Storer.EncodedObject(plumbing.BlobObject, hash); err != nil {
			if !errors.Is(err, plumbing.ErrObjectNotFound) {
				return err
			}
			missing = append(missing, hash)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	before, err := repo.Storer.Shallow()
	if err != nil {
		return err
	}
	endpoint, err := transport.ParseURL(r.options.URL)
	if err != nil {
		return err
	}
	version := config.DefaultProtocolVersion
	if cfg, configErr := repo.Config(); configErr == nil && cfg != nil {
		version = cfg.Protocol.Version
	}
	session, err := client.New(r.options.ClientOptions...).Handshake(ctx, &transport.Request{
		URL: endpoint, Command: transport.UploadPackService, Protocol: version,
	})
	if err != nil {
		return err
	}
	err = session.Fetch(ctx, repo.Storer, &transport.FetchRequest{Wants: missing})
	recordTransfer(r.work, r.protocol, err)
	if fetchErr := errors.Join(err, session.Close()); fetchErr != nil {
		return fetchErr
	}
	after, err := repo.Storer.Shallow()
	if err != nil {
		return err
	}
	if !slices.Equal(before, after) {
		return errors.New("exact blob fetch changed the shallow boundary")
	}
	for _, hash := range missing {
		if _, err := repo.Storer.EncodedObject(plumbing.BlobObject, hash); err != nil {
			return fmt.Errorf("read requested blob %s: %w", hash, err)
		}
	}
	return nil
}
