package source

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"testing"
	"time"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/engine/source/cache"

	"github.com/home-operations/flate/internal/engine/source/fetcherr"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestSecretLookup_References(t *testing.T) {
	t.Parallel()
	assert.FatalIf(t, SecretLookup(nil) != nil, "%s", "unwired capture became wired")

	ca := testutil.SelfSignedCA(t)
	first := &manifest.Secret{Name: "shared", Namespace: "ns", StringData: map[string]any{
		"username": "alice", "password": "first", "ca.crt": ca, "address": "http://proxy.invalid",
	}}
	s := store.New()
	s.AddObject(first)
	var reads store.ReadSet
	owner := manifest.NamedResource{Kind: manifest.KindOCIRepository, Namespace: "ns", Name: "repo"}
	reads.Init(s, owner, nil)
	secrets := SecretLookup(&reads)
	assert.Equal(t, secrets("ns", "shared").Data, manifest.Data(first))
	assert.Equal(t, secrets("ns", "missing").Data, manifest.Data(nil))
	current := &manifest.Secret{Name: "shared", Namespace: "ns", StringData: map[string]any{"username": "rotated"}}
	s.AddObject(current)
	s.AddObject(&manifest.Secret{Name: "missing", Namespace: "ns"})
	assert.Equal(t, secrets("ns", "shared").Data, manifest.Data(first))
	assert.Equal(t, secrets("ns", "missing").Data, manifest.Data(nil))
	other := *current
	other.Namespace = "other"
	s.AddObject(&other)
	assert.Equal(t, secrets("other", "shared").Data, manifest.Data(&other))
	username, password, err := BasicAuthFromSecret(
		secrets("ns", "shared"),
		manifest.DiagnosticFor(owner, nil),
		"shared",
	)
	assert.NoError(t, err)
	assert.Equal(t, username, "alice")
	assert.Equal(t, password, "first")
	ref := &manifest.LocalObjectReference{Name: "shared"}
	material, err := ResolveTransport(secrets, manifest.DiagnosticFor(owner, nil), []TransportInput{
		{Reference: ref, Use: TransportCert}, {Reference: ref, Use: TransportProxy},
	})
	assert.NoError(t, err)
	assert.Equal(t, material.Certificate()[2], ca)
	var next store.ReadSet
	next.Init(s, owner, nil)
	assert.Equal(t, SecretLookup(&next)("ns", "shared").Data, manifest.Data(current))
	assert.FatalIf(
		t,
		SecretLookup(&next)("ns", "missing").Data == nil,
		"%s",
		"next execution retained the preceding absence",
	)
}

func TestMissingSecretErr(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, secret, want string }{
		{name: "Secret material", secret: "ghcr-creds", want: "secret ns/ghcr-creds not found"},
		{name: "source material", want: "not found"},
	} {
		t.Run(
			tc.name,
			func(t *testing.T) { t.Parallel(); testMissingSecretErrCase(t, &tc) },
		)
	}
}

func TestBasicAuthFromSecret_UnavailableMaterial(t *testing.T) {
	t.Parallel()
	const cipher = "ENC[AES256_GCM,data:YWJj,iv:ZGVm,tag:Z2hp,type:str]"
	encodedCipher := base64.StdEncoding.EncodeToString([]byte(cipher))
	owner := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "ns",
		Name:      "repo",
	}
	for _, tc := range []struct {
		name               string
		data, stringData   map[string]any
		field              string
		username, password string
		metadata           bool
	}{
		{name: "absent"},
		{name: "empty username", stringData: map[string]any{"username": "", "password": "plain"}},
		{name: "empty password", stringData: map[string]any{"username": "user", "password": ""}},
		{name: "empty username", stringData: map[string]any{"username": "", "password": "plain"}},
		{name: "empty password", stringData: map[string]any{"username": "user", "password": ""}},
		{name: "encoded empty username", data: map[string]any{"username": base64.StdEncoding.EncodeToString([]byte(""))}, stringData: map[string]any{"password": "plain"}},
		{name: "encoded empty password", data: map[string]any{"password": base64.StdEncoding.EncodeToString([]byte(""))}, stringData: map[string]any{"username": "user"}},
		{name: "malformed username", data: map[string]any{"username": "credential-payload!"}, stringData: map[string]any{"password": "plain"}, field: "username"},
		{name: "malformed password", data: map[string]any{"password": "credential-payload!"}, stringData: map[string]any{"username": "user"}, field: "password"},
		{name: "nonscalar username", stringData: map[string]any{"username": []any{"credential-payload"}, "password": "plain"}, field: "username"},
		{name: "nonscalar password", stringData: map[string]any{"username": "user", "password": map[string]any{"secret": "credential-payload"}}, field: "password"},
		{name: "missing username malformed password", data: map[string]any{"password": "credential-payload!"}, field: "password"},
		{name: "empty username malformed password", data: map[string]any{"password": "credential-payload!"}, stringData: map[string]any{"username": ""}, field: "password"},
		{name: "malformed username empty password", data: map[string]any{"username": "credential-payload!"}, stringData: map[string]any{"password": ""}, field: "username"},
		{name: "both malformed choose username", data: map[string]any{"username": "credential-payload!", "password": "credential-payload!"}, field: "username"},
		{name: "malformed raw data", data: map[string]any{"username": "%%%fixture"}, stringData: map[string]any{"password": "plain"}, field: "username"},
		{name: "valid", stringData: map[string]any{"username": "user", "password": "plain"}, username: "user", password: "plain"},
		{name: "valid encoded", data: map[string]any{"username": base64.StdEncoding.EncodeToString([]byte("user")), "password": base64.StdEncoding.EncodeToString([]byte("plain"))}, username: "user", password: "plain"},
		{name: "shadowed malformed data", data: map[string]any{"username": "credential-payload!"}, stringData: map[string]any{"username": "user", "password": "plain"}, username: "user", password: "plain"},
		{name: "clear metadata credentials", stringData: map[string]any{"username": "user", "password": "plain"}, username: "user", password: "plain", metadata: true},
		{name: "encoded clear metadata credentials", data: map[string]any{"username": base64.StdEncoding.EncodeToString([]byte("user")), "password": base64.StdEncoding.EncodeToString([]byte("plain"))}, username: "user", password: "plain", metadata: true},
		{name: "ciphertext username", stringData: map[string]any{"username": cipher, "password": "plain"}, metadata: true},
		{name: "ciphertext password", stringData: map[string]any{"username": "user", "password": cipher}},
		{name: "encoded ciphertext username", data: map[string]any{"username": encodedCipher}, stringData: map[string]any{"password": "plain"}, metadata: true},
		{name: "partial decode beside empty password", data: map[string]any{"username": encodedCipher + "!"}, stringData: map[string]any{"password": cipher}, field: "username", metadata: true},
		{name: "raw ciphertext encoded field", data: map[string]any{"username": cipher}, stringData: map[string]any{"password": cipher}, metadata: true},
		{name: "unsupported scalar beside empty password", stringData: map[string]any{"username": []any{"credential-payload"}, "password": cipher}, field: "username", metadata: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testBasicAuthFromSecretUnavailableMaterialCase1(t, &tc, &owner)
		})
	}
}

func testBasicAuthFromSecretUnavailableMaterialCase1(t *testing.T, tc *struct {
	name       string
	data       map[string]any
	stringData map[string]any
	field      string
	username   string
	password   string
	metadata   bool
}, owner *manifest.NamedResource,
) {
	t.Helper()

	secret2 := manifesttest.Document(&corev1.Secret{Name: "metadata-secret", Namespace: "elsewhere"})
	secret2["data"] = tc.data
	secret2["stringData"] = tc.stringData
	doc := secret2
	if tc.metadata {
		doc["sops"] = map[string]any{"version": "3.13.3", "mac": "metadata"}
	}
	result1, parseErr := manifest.ParseDoc(doc, manifest.ParseDocOptions{})
	obj := result1.Object
	assert.FatalIf(t, parseErr != nil, "%s", parseErr)

	sec := obj.(*manifest.Secret)
	username, password, err := BasicAuthFromSecret(
		store.ReferenceFacts{Data: sec, Original: sec, Warnings: result1.Warnings},
		manifest.DiagnosticFor((*owner), nil),
		"creds",
	)
	if tc.username != "" {
		assert.FatalIf(
			t,
			err != nil || username != tc.username || password != tc.password,
			"%s",
			"valid credentials were not preserved",
		)

		return
	}
	assert.FatalIf(t, username != "" || password != "", "%s", "credential failure returned partial credentials")

	if tc.field != "" {
		testBasicAuthFromSecretUnavailableMaterialCase1Part1(t, err, &tc)
		return
	}
	missing, ok := errors.AsType[*MissingSecretError](err)
	assert.FatalIf(t, !ok || !errors.Is(err, manifest.ErrMissingSecret),
		"expected MissingSecretError, got %v", err)

	wantSecret := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "ns", Name: "creds"}
	assert.FatalIf(t, missing.Owner != (*owner) || missing.Secret != wantSecret,
		"credential identities = %+v", missing)
}

func testBasicAuthFromSecretUnavailableMaterialCase1Part1(t *testing.T, err error, tc **struct {
	name       string
	data       map[string]any
	stringData map[string]any
	field      string
	username   string
	password   string
	metadata   bool
},
) {
	t.Helper()
	assert.FatalIf(t, !errors.Is(err, manifest.ErrInput) || !errors.Is(err, manifest.ErrFlux) ||
		errors.Is(err, manifest.ErrMissingSecret),
		"expected hard input failure, got %v", err)

	for _, context := range []string{"secret ns/creds", "[" + (*tc).field + "]"} {
		assert.ErrorIf(t, !strings.Contains(err.Error(), context),
			"input error missing context %q: %v", context, err)
	}
	assert.ErrorIf(
		t,
		strings.Contains(err.Error(), "credential-payload"),
		"%s",
		"input error exposed credential payload",
	)
}

func TestSecretLookup_SuppliedAuthTLSAndProxy(t *testing.T) {
	t.Parallel()
	ca := testutil.SelfSignedCA(t)
	supplied := &manifest.Secret{
		Name:      "material",
		Namespace: "apps",
		StringData: map[string]any{
			"username": "supplied",
			"password": "filled",
			"ca.crt":   ca,
			"address":  "http://proxy.invalid",
		},
	}
	snapshot := []store.Declaration{
		{Doc: testutil.ObjectDocument(supplied), Obj: supplied, Role: store.SuppliedDeclaration},
	}

	s := store.New()
	for _, declaration := range snapshot {
		s.AddDeclaration(declaration)
	}
	repository := &manifest.Secret{
		Name:       supplied.Name,
		Namespace:  supplied.Namespace,
		StringData: map[string]any{"username": "repository"},
	}
	s.AddObject(repository)
	owner := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "source",
	}
	var reads store.ReadSet
	reads.Init(s, owner, nil)
	defer reads.Close()
	lookup := SecretLookup(&reads)
	effective := lookup(owner.Namespace, supplied.Name)
	username, password, err := BasicAuthFromSecret(effective, manifest.DiagnosticFor(owner, nil), supplied.Name)
	assert.NoError(t, err)
	assert.Equal(t, username, "repository")
	assert.Equal(t, password, "filled")
	ref := &manifest.LocalObjectReference{Name: supplied.Name}
	material, err := ResolveTransport(
		lookup,
		manifest.DiagnosticFor(owner, nil),
		[]TransportInput{
			{Reference: ref, Use: TransportSecret, OptionalTLS: true, CAFallback: true},
			{Reference: ref, Use: TransportProxy},
		},
	)
	assert.NoError(t, err)
	assert.Equal(t, material.Certificate()[2], ca)
	assert.FatalIf(t, material.proxy == nil, "explicit proxy material is absent")
	assert.Diff(
		t,
		[3]string{material.proxy.Address, material.proxy.Username, material.proxy.Password},
		[3]string{"http://proxy.invalid", "repository", "filled"},
	)
	assert.FatalIf(
		t,
		s.GetObject(supplied.Named()) != repository || len(repository.StringData) != 1,
		"%s",
		"effective credential material entered canonical state",
	)
}

func TestAcquireMachine_Lifecycle(t *testing.T) {
	t.Parallel()
	cause := &fs.PathError{Op: "open", Path: "credential-canary", Err: fs.ErrPermission}
	for _, phase := range []string{"pre-canceled", "unavailable", "prepare failure", "expired preparation", "success", "unbounded", "acquire failure", "prepare cache failure", "acquire cache failure"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			testCause := *cause
			if phase == "acquire failure" || strings.HasSuffix(phase, "cache failure") {
				testCause.Path = "artifact"
			}
			testAcquireMachineLifecycleCase(t, new(&testCause), &phase)
		},
		)
	}
}

func TestMissingSecretError_RetryMachine(t *testing.T) {
	t.Parallel()
	for _, shape := range []string{"captured absence", "source only", "producer", "unavailable", "anonymous denied", "authored anonymous denied", "canceled", "no callback", "pending"} {
		t.Run(shape, func(t *testing.T) {
			t.Parallel()
			testMissingSecretErrorRetryMachineCase(t, &shape)
		},
		)
	}
}

func TestMissingSecretError_DeferredDenial(t *testing.T) {
	t.Parallel()
	for _, secret := range []string{"", "auth"} {
		t.Run(secret, func(t *testing.T) {
			t.Parallel()
			owner := manifest.NamedResource{Kind: manifest.KindOCIRepository, Namespace: "apps", Name: "repo"}
			missing, _ := errors.AsType[*MissingSecretError](
				MissingSecretErr(manifest.DiagnosticFor(owner, nil), secret, "unavailable"),
			)
			denied := &MissingSecretError{Owner: owner, AnonymousDenied: true}
			calls := 0
			missing.RetryAmbient = func(context.Context) (PreparedFetch, error) {
				return PreparedFetch{
					Fetch: func(context.Context, *store.SourceArtifact) (*store.SourceArtifact, error) {
						calls++
						return nil, denied
					},
				}, nil
			}
			request := missing.Input
			request.Demand, request.Unavailable, request.Ambient = values.SourceDemand, missing, missing.RetryAmbient != nil
			assessment := values.Resolve(&request)
			prepared, err := missing.RetryMachine(t.Context(), &assessment)
			assert.NoError(t, err)
			assert.Equal(t, calls, 0)
			_, err = prepared.Fetch(t.Context(), nil)
			assert.Equal(t, calls, 1)
			if secret == "" {
				assert.Equal(t, err, error(denied))
			} else {
				assert.Equal(t, err, error(missing))
			}
		})
	}
}

func testMissingSecretErrCase(t *testing.T, tc *struct {
	name   string
	secret string
	want   string
},
) {
	t.Helper()

	owner := manifest.NamedResource{
		Group:     "input.example",
		Kind:      manifest.KindOCIRepository,
		Namespace: "ns",
		Name:      "r",
	}
	err := MissingSecretErr(manifest.DiagnosticFor(owner, nil), tc.secret, "not found")
	if got := err.Error(); got != tc.want {
		t.Errorf("Error() = %q, want %q", got, tc.want)
	}
	assert.ErrorIf(
		t,
		!errors.Is(err, manifest.ErrMissingSecret),
		"%s",
		"errors.Is(err, ErrMissingSecret) = false, want true",
	)

	mse, ok := errors.AsType[*MissingSecretError](fmt.Errorf("git clone: %w", err))
	assert.FatalIf(t, !ok, "%s", "errors.AsType did not recover *MissingSecretError through a wrap")

	var wantSecret manifest.NamedResource
	if tc.secret != "" {
		wantSecret = manifest.NamedResource{
			Kind:      manifest.KindSecret,
			Namespace: "ns",
			Name:      tc.secret,
		}
	}
	assert.ErrorIf(t, mse.Secret != wantSecret,
		"recovered Secret = %v, want %v", mse.Secret, wantSecret)

	wantOwner := manifest.NamedResource{
		Group:     owner.Group,
		Kind:      manifest.KindOCIRepository,
		Namespace: "ns",
		Name:      "r",
	}
	assert.ErrorIf(t, mse.Owner != wantOwner || owner.Group != "input.example",
		"recovered Owner = %v, want %v; input = %v", mse.Owner, wantOwner, owner)
}

func testAcquireMachineLifecycleCase(t *testing.T, cause **fs.PathError,
	phase *string,
) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if (*phase) == "pre-canceled" {
		cancel()
	}
	timeout := time.Hour
	if (*phase) == "expired preparation" {
		timeout = -1
	}
	policy := &cache.Policy{Timeout: &timeout, MaxAge: time.Hour, Retry: cache.RetryConfig{Attempts: 3}}
	if (*phase) == "unbounded" {
		policy.Timeout = nil
	}
	prepared, acquired := 0, 0
	var preparation context.Context
	partial := &store.SourceArtifact{
		Warnings: []manifest.Warning{{Category: manifest.WarnSourceCredentialsUnavailable}},
	}
	preparedFetch, err := AcquireMachine(ctx, policy, func(ctx context.Context) error {
		prepared++
		preparation = ctx //nolint:fatcontext // The callback records the context for later cancellation assertions.
		if (*phase) == "unavailable" {
			return MissingSecretErr(manifest.DiagnosticIdentity{}, "", "unavailable")
		}
		if (*phase) == "prepare failure" {
			return (*cause)
		}
		if *phase == "prepare cache failure" {
			return &cache.Error{Err: *cause}
		}
		return nil
	}, func(got context.Context, pValue *cache.Policy, _ *store.SourceArtifact) (*store.SourceArtifact, error) {
		p := *pValue
		acquired++
		assert.FatalIf(t, got != ctx || got.Err() != nil || preparation.Err() == nil ||
			p.Timeout != policy.Timeout, "%s", "preparation cancellation or timeout changed")
		assert.FatalIf(t, p.MaxAge != policy.MaxAge ||
			p.Retry != policy.Retry, "%s", "preparation cancellation or acquisition policy changed")

		if (*phase) == "acquire failure" {
			return partial, (*cause)
		}
		if *phase == "acquire cache failure" {
			return partial, &cache.Error{Err: *cause}
		}
		return partial, nil
	})
	assert.Equal(t, acquired, 0)
	var artifact *store.SourceArtifact
	if err == nil {
		artifact, err = preparedFetch.Fetch(ctx, nil)
	}
	testAcquireMachineLifecycleResult(t, &machineLifecycleResult{
		phase:    phase,
		cause:    cause,
		prepared: prepared,
		acquired: acquired,
		artifact: artifact,
		partial:  partial,
		err:      err,
	})
}

func testMissingSecretErrorRetryMachineCase(t *testing.T, shape *string,
) {
	t.Helper()

	owner := manifest.NamedResource{Kind: manifest.KindOCIRepository, Namespace: "ns", Name: "source"}
	err := MissingSecretErr(manifest.DiagnosticFor(owner, nil), "auth", "not found")
	missing, _ := errors.AsType[*MissingSecretError](err)
	denial := &fetcherr.ResponseError{StatusCode: 401}
	calls := 0
	missing.RetryAmbient = func(context.Context) (PreparedFetch, error) {
		calls++
		if (*shape) == "unavailable" {
			return PreparedFetch{}, MissingSecretErr(manifest.DiagnosticFor(owner, nil), "", "unavailable")
		}
		if (*shape) == "anonymous denied" || (*shape) == "authored anonymous denied" {
			return PreparedFetch{}, &MissingSecretError{
				Owner:           owner,
				Detail:          "registry credentials unavailable",
				AnonymousDenied: true,
				Cause:           denial,
			}
		}
		return PreparedFetch{Fetch: func(context.Context, *store.SourceArtifact) (*store.SourceArtifact, error) {
			return &store.SourceArtifact{}, nil
		}}, nil
	}
	var reads *store.ReadSet
	if (*shape) == "source only" || (*shape) == "anonymous denied" {
		missing.Secret = manifest.NamedResource{}
	}
	if (*shape) == "producer" {
		s := store.New()
		declaration := &manifest.RawObject{
			APIVersion: "external-secrets.io/v1",
			Kind:       "ExternalSecret",
			Name:       "auth",
			Namespace:  "ns",
		}
		s.SetDiscoveryIndex(
			&manifest.DiscoveryIndex{
				Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					missing.Secret: {Productions: []manifest.Production{{Declaration: declaration.Named()}}},
				},
			},
		)
		reads = &store.ReadSet{}
		reads.Init(s, owner, nil)
		defer reads.Close()
		missing.Input.Facts = reads.ReferenceFacts(missing.Secret, nil, owner)
		assert.FatalIf(t, !missing.Input.Facts.Generated, "%s", "missing captured declaration")
	}
	if (*shape) == "no callback" {
		missing.RetryAmbient = nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if (*shape) == "canceled" {
		cancel()
	}
	request := missing.Input
	request.Demand, request.Unavailable, request.Ambient = values.SourceDemand, missing, missing.RetryAmbient != nil
	if *shape == "pending" {
		request.Settlement.Pending = []manifest.NamedResource{owner}
	}
	assessment := values.Resolve(&request)
	preparedFetch, got := missing.RetryMachine(ctx, &assessment)
	var artifact *store.SourceArtifact
	if got == nil {
		artifact, got = preparedFetch.Fetch(ctx, nil)
	}
	switch *shape {
	case "producer", "no callback", "pending", "unavailable", "authored anonymous denied":
		assert.FatalIf(t, !errors.Is(got, missing) || artifact != nil ||
			calls != map[string]int{"unavailable": 1, "authored anonymous denied": 1}[(*shape)], "missing identity or eligibility changed: %v calls=%d", got, calls)
	case "anonymous denied":
		unavailable, ok := errors.AsType[*MissingSecretError](got)
		assert.FatalIf(t, !ok || !unavailable.AnonymousDenied || !errors.Is(got, denial) ||
			!errors.Is(got, manifest.ErrMissingSecret) ||
			artifact != nil ||
			calls != 1, "anonymous denial lost its proof or typed cause: %v calls=%d", got, calls)
	case "canceled":
		assert.FatalIf(t, !errors.Is(got, context.Canceled) || calls != 0, "canceled retry: %v", got)
	default:
		assert.FatalIf(
			t,
			got != nil || artifact == nil || calls != 1,
			"eligible retry: %v calls=%d",
			got,
			calls,
		)
	}
}

type machineLifecycleResult struct {
	phase              *string
	cause              **fs.PathError
	prepared, acquired int
	artifact, partial  *store.SourceArtifact
	err                error
}

func testAcquireMachineLifecycleResult(t *testing.T, captures *machineLifecycleResult) {
	t.Helper()
	phase, cause := captures.phase, captures.cause
	prepared, acquired := captures.prepared, captures.acquired
	artifact, partial, err := captures.artifact, captures.partial, captures.err
	switch *phase {
	case "pre-canceled":
		assert.FatalIf(
			t,
			prepared != 0 || acquired != 0 || !errors.Is(err, context.Canceled),
			"canceled lifecycle: %d/%d %v",
			prepared,
			acquired,
			err,
		)
	case "unavailable":
		assert.FatalIf(
			t,
			prepared != 1 || acquired != 0 || !errors.Is(err, manifest.ErrMissingSecret),
			"unavailable: %d/%d %v",
			prepared,
			acquired,
			err,
		)
	case "expired preparation":
		assert.FatalIf(
			t,
			acquired != 0 || !errors.Is(err, context.DeadlineExceeded),
			"late success admitted acquisition: %v",
			err,
		)
	case "prepare cache failure", "acquire cache failure":
		cached, ok := errors.AsType[*cache.Error](err)
		assert.FatalIf(t, !ok || !errors.Is(err, *cause) || !errors.Is(err, manifest.ErrFlux),
			"cache failure changed: %v", err)
		assert.Equal(t, err, error(cached))
		assert.Equal(t, err.Error(), "cache: "+(*cause).Error())
		if *phase == "prepare cache failure" {
			assert.Equal(t, acquired, 0)
		} else {
			assert.Equal(t, artifact, partial)
		}
	case "prepare failure", "acquire failure":
		assert.FatalIf(t, !errors.Is(err, (*cause)) || !errors.Is(err, manifest.ErrFlux) ||
			strings.Contains(err.Error(), "canary"), "classification lost cause or exposed material: %v", err)
		assert.FatalIf(t, (*phase) == "prepare failure" && acquired != 0 ||
			(*phase) == "acquire failure" &&
				artifact != partial, "%s", "changed partial result or acquired after preparation failure")

		if *phase == "prepare failure" {
			assert.Equal(t, err.Error(), "machine credential acquisition failed")
		} else {
			assert.Equal(t, err.Error(), (*cause).Error())
		}

	case "success", "unbounded":
		assert.FatalIf(
			t,
			err != nil || artifact != partial || prepared != 1 || acquired != 1,
			"successful lifecycle: %d/%d %v",
			prepared,
			acquired,
			err,
		)
	}
}

func TestMissingSecretError_MachineMaterial(t *testing.T) {
	t.Parallel()
	for _, selected := range []bool{false, true} {
		t.Run(fmt.Sprintf("selected=%t", selected), func(t *testing.T) {
			t.Parallel()
			owner := manifest.NamedResource{Kind: manifest.KindOCIRepository, Namespace: "apps", Name: "repo"}
			missing, _ := errors.AsType[*MissingSecretError](
				MissingSecretErr(manifest.DiagnosticFor(owner, nil), "auth", "not found"),
			)
			denial := cache.MachineCredentialErr(&fetcherr.ResponseError{StatusCode: 401})
			missing.RetryAmbient = func(context.Context) (PreparedFetch, error) {
				prepared := PreparedFetch{
					Fetch: func(context.Context, *store.SourceArtifact) (*store.SourceArtifact, error) { return nil, denial },
				}
				if !selected {
					prepared.LocalUnavailable = missing
				}
				return prepared, nil
			}
			request := missing.Input
			request.Demand, request.Unavailable, request.Ambient = values.SourceDemand, missing, missing.RetryAmbient != nil
			assessment := values.Resolve(&request)
			prepared, err := missing.RetryMachine(t.Context(), &assessment)
			assert.NoError(t, err)
			_, err = prepared.Fetch(t.Context(), nil)
			if selected {
				assert.Equal(t, err, denial)
			} else {
				assert.Equal(t, err, error(missing))
			}
		})
	}
}

func TestResolveSecretRef_CapturedIdentity(t *testing.T) {
	t.Parallel()
	owner := manifest.DiagnosticFor(
		manifest.NamedResource{Kind: manifest.KindGitRepository, Namespace: "apps", Name: "repo"},
		nil,
	)
	ref := &manifest.LocalObjectReference{Name: "auth"}
	absent := ResolveSecretRef(nil, &owner, ref)
	result, err := SecretValue(&absent, &owner, ref.Name, "password")
	assert.NoError(t, err)
	missing := UnavailableSecret(&owner, &absent, &result)
	assert.Equal(t, missing.Secret, manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "apps", Name: "auth"})
	assert.Equal(t, errors.Is(missing, manifest.ErrMissingSecret), true)
	calls := 0
	facts := store.ReferenceFacts{Generated: true}
	captured := ResolveSecretRef(func(namespace, name string) store.ReferenceFacts {
		calls++
		assert.Equal(t, namespace, "apps")
		assert.Equal(t, name, "auth")
		return facts
	}, &owner, ref)
	assert.Equal(t, calls, 1)
	assert.Equal(t, captured.Generated, true)
	assert.Equal(t, captured.Data == nil, true)
}
