package git

import (
	"context"
	"errors"
	"slices"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/client"
	"github.com/go-git/go-git/v6/plumbing/transport"
)

//nolint:wrapcheck // Exact-phase errors only select a clean restart.
func (r *gitAcquisition) fetchBlobs(ctx context.Context, repo *git.Repository, wants []plumbing.Hash) error {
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
	err = session.Fetch(ctx, repo.Storer, &transport.FetchRequest{Wants: wants})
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
	return nil
}
