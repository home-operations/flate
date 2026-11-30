package testutil

import (
	"bufio"
	"context"
	"net"
	"net/http"
	"testing"
)

type httpsPipeConn struct {
	net.Conn

	cancel context.CancelFunc
}

func (c *httpsPipeConn) Close() error {
	err := c.Conn.Close()
	c.cancel()
	return err //nolint:wrapcheck // Preserve the connection close error.
}

// StubHTTPS routes HTTPS through in-memory connections. It changes process-wide
// transport and proxy settings, so callers MUST remain serial.
func StubHTTPS(t *testing.T, handle func(*http.Request) (*http.Response, error)) {
	t.Helper()
	for _, key := range []string{"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "all_proxy", "no_proxy"} {
		t.Setenv(key, "")
	}
	old := http.DefaultTransport
	base, ok := old.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", old)
	}
	transport := base.Clone()
	transport.DialTLSContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		client, server := net.Pipe()
		// Only client teardown may cancel the server request, after transport cancellation is recorded.
		ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		conn := &httpsPipeConn{Conn: client, cancel: cancel}
		done := make(chan struct{})
		go func() {
			defer close(done)
			defer func() { _ = server.Close() }()
			request, err := http.ReadRequest(bufio.NewReader(server))
			if err != nil {
				return
			}
			defer func() { _ = request.Body.Close() }()
			response, err := handle(request.WithContext(ctx)) //nolint:bodyclose // http.Response.Write closes the body.
			if err != nil {
				return
			}
			response.Close = true
			_ = response.Write(server)
		}()
		t.Cleanup(func() {
			_ = conn.Close()
			<-done
		})
		return conn, nil
	}
	http.DefaultTransport = transport //nolint:reassign // Serial callers replace the upstream transport.
	t.Cleanup(
		func() {
			transport.CloseIdleConnections()
			http.DefaultTransport = old //nolint:reassign // Restore the upstream transport for other tests.
		},
	)
}
