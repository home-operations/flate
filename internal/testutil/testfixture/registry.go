package testfixture

import (
	"context"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/testutil"
)

func (f *Fixture) bindRegistry(tb testing.TB, declaration *registry) {
	tb.Helper()
	url := f.registryURL(tb, declaration.Chart)
	for _, file := range declaration.Files {
		path := f.path(tb, file)
		body, err := os.ReadFile(path)
		must(tb, err)
		if !strings.Contains(string(body), declaration.Sentinel) {
			tb.Fatalf("missing registry sentinel in %s", file)
		}
		must(tb, os.WriteFile(path, []byte(strings.ReplaceAll(string(body), declaration.Sentinel, url)), 0o600))
	}
}

func (f *Fixture) registryURL(tb testing.TB, chartPath string) string {
	tb.Helper()
	if registry := f.registries[chartPath]; registry != nil {
		return registry.URL
	}
	t, ok := tb.(*testing.T)
	if !ok {
		tb.Fatal("registry fixtures require a test")
	}
	chart := make(map[string]string)
	root := filepath.Join(f.dir, chartPath)
	must(tb, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		body, readErr := os.ReadFile(path)
		if readErr != nil {
			return fmt.Errorf("read chart: %w", readErr)
		}
		relative, relativeErr := filepath.Rel(filepath.Dir(root), path)
		if relativeErr != nil {
			return fmt.Errorf("chart path: %w", relativeErr)
		}
		chart[filepath.ToSlash(relative)] = string(body)
		return nil
	}))
	registry := testutil.NewChartRegistry(t, []map[string]string{chart}, false)
	if f.registries == nil {
		f.registries = make(map[string]*testutil.ChartRegistry)
	}
	f.registries[chartPath] = registry
	return registry.URL
}

// DialRegistry connects only to an OCI registry declared by the fixture.
func (f *Fixture) DialRegistry(ctx context.Context, network, address string) (net.Conn, bool, error) {
	for _, registry := range f.registries {
		host, _, _ := strings.Cut(strings.TrimPrefix(registry.URL, "oci://"), "/")
		if host == address {
			conn, err := registry.TLS.DialContext(ctx, network, address)
			if err != nil {
				return nil, true, fmt.Errorf("dial fixture registry: %w", err)
			}
			return conn, true, nil
		}
	}
	return nil, false, nil
}
