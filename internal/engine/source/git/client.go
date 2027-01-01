package git

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/client"
	"github.com/go-git/go-git/v6/plumbing/transport"
	"github.com/go-git/go-git/v6/storage"
	"github.com/go-git/go-git/v6/storage/memory"

	"github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/pkg/manifest"
)

// ClientConfig requires a Network that outlives every operation.
type ClientConfig struct {
	Transports Transports
	// Network MUST outlive every operation that uses this client.
	Network  *source.Network
	Material source.TransportMaterial
}

// Client retains invocation policy for deferred baseline operations.
type Client struct {
	options []client.Option
	network *source.Network
}

// NewClient requires a caller-owned network, including for local transport overrides.
//
//nolint:gocritic // The SDK configuration MUST remain a value snapshot.
func NewClient(
	cfg ClientConfig,
) (*Client, error) {
	return newClient(&cfg, nil)
}

// ValidatedSchemes keeps diagnostics and transport installation in the same deterministic order.
func (t Transports) ValidatedSchemes() ([]string, error) {
	keys := slices.Sorted(maps.Keys(t))
	for _, scheme := range keys {
		if scheme == "" || scheme != strings.ToLower(scheme) || t[scheme] == nil {
			return nil, manifest.NewError(
				manifest.ErrInput,
				nil,
				fmt.Sprintf("invalid Git transport for scheme %q", scheme),
			)
		}
	}
	return keys, nil
}

func newClient(cfg *ClientConfig, auth any) (*Client, error) {
	keys, err := cfg.Transports.ValidatedSchemes()
	if err != nil {
		return nil, err
	}
	if cfg.Network == nil {
		return nil, manifest.NewError(manifest.ErrInput, nil, "Git invocation network is required")
	}
	c := &Client{network: cfg.Network}
	httpTransport, err := c.network.HTTPTransport(source.HTTPTransportConfig{Material: cfg.Material})
	if err != nil {
		return nil, err
	}
	capacity := 1 + len(keys)
	if auth != nil {
		capacity++
	}
	c.options = make([]client.Option, 1, capacity)
	c.options[0] = client.WithHTTPClient(&http.Client{Transport: httpTransport})
	for _, scheme := range keys {
		c.options = append(c.options, client.WithTransport(scheme, streamTransport{cfg.Transports[scheme]}))
	}
	switch credentials := auth.(type) {
	case client.HTTPAuth:
		c.options = append(c.options, client.WithHTTPAuth(credentials))
	case client.SSHAuth:
		c.options = append(c.options, client.WithSSHAuth(credentials))
	}
	return c, nil
}

// List keeps upstream failures available to structural baseline classification.
func (c *Client) List(ctx context.Context, remoteURL string, peeling git.PeelingOption) ([]*plumbing.Reference, error) {
	remote := git.NewRemote(
		memory.NewStorage(),
		&config.RemoteConfig{Name: git.DefaultRemoteName, URLs: []string{remoteURL}},
	)
	refs, err := remote.ListContext(
		ctx,
		&git.ListOptions{ClientOptions: c.options, PeelingOption: peeling},
	)
	if err != nil {
		return refs, fmt.Errorf("list remote references: %w", err)
	}
	return refs, nil
}

// Fetch keeps caller policy and upstream failures available to structural classification.
func (c *Client) Fetch(ctx context.Context, st storage.Storer, remoteURL string, options *git.FetchOptions) error {
	opts := *options
	opts.ClientOptions = c.options
	remote := git.NewRemote(st, &config.RemoteConfig{Name: git.DefaultRemoteName, URLs: []string{remoteURL}})
	if err := remote.FetchContext(ctx, &opts); err != nil {
		return fmt.Errorf("fetch remote references: %w", err)
	}
	return nil
}

type streamTransport struct{ connect Transport }

func (t streamTransport) Handshake(ctx context.Context, req *transport.Request) (transport.Session, error) {
	conn, err := t.connect(ctx, TransportRequest{URL: req.URL, Command: req.Command, Protocol: int(req.Protocol)})
	if err != nil {
		return nil, err
	}
	session, err := transport.NewStreamSession(
		conn,
		req.Command,
	)
	if err != nil {
		return session, fmt.Errorf("negotiate git session: %w", err)
	}
	return session, nil
}
