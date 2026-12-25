package cli

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type countedInput struct {
	reader io.Reader
	bytes  int
}

func (r *countedInput) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	r.bytes += n
	return n, err
}

func TestLoadInputs_Stdin(t *testing.T) {
	t.Parallel()
	const cipher = "ENC[AES256_GCM,data:x,iv:y,tag:z,type:str]"
	data := map[string]string{"Z": cipher, "A": cipher, "PLAIN": "readable", "EMPTY": ""}
	for _, tc := range []struct {
		name         string
		paths        []string
		encrypted    runtime.Object
		cancel, fail bool
	}{
		{name: "single", paths: []string{"-"}},
		{name: "duplicate", paths: []string{"-", "-"}, fail: true},
		{name: "canceled", paths: []string{"-"}, cancel: true, fail: true},
		{name: "file"},
		{name: "encrypted Secret", paths: []string{"-"}, encrypted: &corev1.Secret{Name: "encrypted", Namespace: "apps", StringData: data}},
		{name: "encrypted ConfigMap", paths: []string{"-"}, encrypted: manifesttest.ConfigMap("apps", "encrypted", data)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancel {
				cancel()
			}
			body := manifesttest.Manifests(externalConfig("supplied"))
			if tc.encrypted != nil {
				body = manifesttest.Manifests(tc.encrypted)
			}
			input := &countedInput{reader: strings.NewReader(body)}
			paths := tc.paths
			if paths == nil {
				paths = []string{substitutionInput(t, body)}
			}
			c := commonFlags{supply: paths}
			err := c.loadInputs(ctx, input)
			assert.FatalIf(t, (err != nil) != tc.fail, "load: %v", err)
			want := 0
			if !tc.fail && tc.paths != nil {
				want = len(body)
			}
			assert.Equal(t, input.bytes, want)
			if tc.fail {
				return
			}
			assert.FatalIf(t, len(c.suppliedObjects) != 1, "objects=%d", len(c.suppliedObjects))
			if tc.encrypted != nil {
				child := c.suppliedObjects[0]
				checkSuppliedData(t, child.Obj.(manifest.Data), "A", "Z")
				assert.Equal(t, len(child.Warnings), 0)
			}
		})
	}
}

func checkSuppliedData(t *testing.T, data manifest.Data, encrypted ...string) {
	t.Helper()
	for _, key := range encrypted {
		value, err := data.Value(key)
		assert.NoError(t, err)
		assert.Equal(t, value.Found, true)
		assert.Equal(t, value.Encrypted, true)
	}
	for key, want := range map[string]string{"PLAIN": "readable", "EMPTY": ""} {
		value, err := data.Value(key)
		assert.NoError(t, err)
		assert.Equal(t, value.Found, true)
		assert.Equal(t, value.Value, want)
	}
}

func TestLoadInputs_AnyKind(t *testing.T) {
	t.Parallel()
	const cipher = "ENC[AES256_GCM,data:YWJj,iv:ZGVm,tag:Z2hp,type:str]"
	values := map[string]string{"VALUE": cipher, "PLAIN": "readable", "EMPTY": ""}
	secret := &unstructured.Unstructured{
		Object: manifesttest.Document(&corev1.Secret{Name: "auth", Namespace: "apps", StringData: values}),
	}
	secret.Object["sops"] = map[string]any{"encrypted_regex": "stringData"}
	cm := &unstructured.Unstructured{Object: manifesttest.Document(manifesttest.ConfigMap("apps", "auth", values))}
	cm.Object["sops"] = map[string]any{"encrypted_regex": "data"}
	body := manifesttest.Manifests(
		externalConfig("supplied"),
		&sourcev1.GitRepository{
			Name:      "remote",
			Namespace: "apps",
			Spec:      sourcev1.GitRepositorySpec{URL: "file:///fixture"},
		},
		widgetDefinition(apix.NamespaceScoped),
		suppliedWidget("apps"),
		secret,
		cm,
	)
	c := commonFlags{supply: []string{"-"}}
	if err := c.loadInputs(t.Context(), strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	assert.FatalIf(t, len(c.suppliedObjects) != 6,
		"objects=%d", len(c.suppliedObjects))
	assert.FatalIf(
		t,
		c.suppliedObjects[3].Doc["spec"].(map[string]any)["payload"] != "retained",
		"%s",
		"raw payload lost",
	)

	for _, child := range c.suppliedObjects[4:] {
		checkSuppliedData(t, child.Obj.(manifest.Data), "VALUE")
		assert.Equal(t, len(child.Warnings), 0)
	}
}

func TestLoadInputs_DeviceStdin(t *testing.T) {
	t.Parallel()
	if _, err := os.Stat("/dev/stdin"); err != nil {
		t.Skip("/dev/stdin unavailable")
	}
	if os.Getenv("FLATE_TEST_DEV_STDIN") != "1" {
		executable, err := os.Executable()
		assert.FatalIf(t, err != nil, "%s", err)

		cmd := exec.CommandContext(t.Context(), executable, "-test.run=^"+regexp.QuoteMeta(t.Name())+"$")
		cmd.Env = append(os.Environ(), "FLATE_TEST_DEV_STDIN=1")
		cmd.Stdin = strings.NewReader(manifesttest.Manifests(externalConfig("supplied")))
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("stdin test: %v: %s", err, output)
		}
		return
	}
	input := &countedInput{reader: strings.NewReader("invalid injected stdin")}
	c := commonFlags{supply: []string{"/dev/stdin"}}
	if err := c.loadInputs(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	assert.FatalIf(
		t,
		len(c.suppliedObjects) != 1 || input.bytes != 0,
		"%s",
		"ordinary stdin path used the injected reader",
	)
}

//nolint:paralleltest // CLI invocations set the process logger.
func TestRun_SupplyStdin(t *testing.T) {
	root := substitutionFixture(t, substitutionReference("ConfigMap", false), "${VALUE}")
	body := manifesttest.Manifests(externalConfig("supplied"))
	input := &countedInput{reader: strings.NewReader(body)}
	var stdout, stderr bytes.Buffer
	cmd := New("test", RunConfig{})
	cmd.SetIn(input)
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{"build", "all", "--path", root, "--concurrency=2", "--supply", "-", "--no-progress"})
	if err := cmd.ExecuteContext(t.Context()); err != nil {
		t.Fatalf("stdin command: %v: %s", err, stderr.String())
	}
	if got := substitutionOutput(t, stdout.String()); got != "supplied" || input.bytes != len(body) {
		t.Fatalf("stdin result=%q bytes=%d", got, input.bytes)
	}
}
