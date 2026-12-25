package discovery_test

import (
	"bytes"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/discovery"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestSession_OnlyRequiredStandaloneConstruction(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	input := fstest.MapFS{
		"one/kustomization.yaml": {
			Data: []byte(manifesttest.YAML(types.Kustomization{Resources: []string{"cm.yaml"}, NamePrefix: "built-"})),
		},
		"two/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
		"one/cm.yaml": manifesttest.ManifestFile(
			&fluxopv1.ResourceSet{
				Name:      "one",
				Namespace: "apps",
				Spec:      fluxopv1.ResourceSetSpec{Resources: []*apix.JSON{}},
			},
		),
		"two/cm.yaml": manifesttest.ManifestFile(
			&fluxopv1.ResourceSet{
				Name:      "two",
				Namespace: "apps",
				Spec:      fluxopv1.ResourceSetSpec{Resources: []*apix.JSON{}},
			},
		),
	}
	st := store.New()
	l := loader.New(st)
	session, err := discovery.BeginTest(
		t.Context(),
		testConfig(t, discovery.Config{
			Input:     &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
			Path:      root,
			Store:     st,
			Loader:    l,
			Selection: selection.Request{Changed: true},
		}),
	)
	assert.NoError(t, err)
	for _, object := range st.Objects() {
		if !manifest.KindOf(object).SourceArtifact {
			t.Fatalf("unexpected construction payload: %s", object.Named())
		}
	}
	one := manifest.NamedResource{
		Group:     manifest.FluxOperatorDomain,
		Kind:      manifest.KindResourceSet,
		Namespace: "apps",
		Name:      "built-one",
	}
	var required store.ReadSet
	required.Init(st, manifest.NamedResource{}, nil)
	defer required.Retire()
	required.RequireData(one)
	proposal, err := admitSelection(t.Context(), t, l, selection.PrepareRequest{Reads: &required})
	assert.NoError(t, err)
	advanced, err := session.Advance(t.Context(), proposal)
	assert.NoError(t, err)
	assert.Equal(t, advanced, true)
	assert.FatalIf(t, st.GetObject(
		manifest.NamedResource{
			Group:     manifest.FluxOperatorDomain,
			Kind:      manifest.KindResourceSet,
			Namespace: "apps",
			Name:      "two",
		},
	) != nil, "%v", "unrelated package was hydrated")

	built := l.PromotionDocuments(one)
	assert.Equal(t, len(built), 1)
	st.AddObject(built[0].Obj, built[0].Doc)
	proposal, err = admitSelection(
		t.Context(),
		t,
		l,
		selection.PrepareRequest{Generation: []store.Child{built[0]}, Reads: &required},
	)
	assert.NoError(t, err)
	advanced, err = session.Advance(t.Context(), proposal)
	assert.NoError(t, err)
	assert.Equal(t, advanced, false)
	result, err := session.Freeze(t.Context())
	assert.NoError(t, err)
	again, err := session.Freeze(t.Context())
	assert.NoError(t, err)
	assert.Equal(t, result, again)
	assert.Equal(t, result.Index, l.Index)
	assert.Equal(t, st.GetObject(one) != nil, true)
	assert.FatalIf(t, st.GetObject(
		manifest.NamedResource{
			Group:     manifest.FluxOperatorDomain,
			Kind:      manifest.KindResourceSet,
			Namespace: "apps",
			Name:      "two",
		},
	) != nil, "%v", "freeze hydrated an unrelated package")
}

func TestRun_RestrictedUsesSession(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	input := fstest.MapFS{
		"one/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
		"two/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
		"one/cm.yaml": manifesttest.ManifestFile(
			manifesttest.ConfigMap("apps", "one", map[string]string{"value": "selected"}),
		),
		"two/cm.yaml": manifesttest.ManifestFile(
			manifesttest.ConfigMap("apps", "two", map[string]string{"value": "unrelated"}),
		),
	}
	st := store.New()
	l := loader.New(st)
	one := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "one"}
	two := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "two"}
	result, err := discovery.Run(t.Context(), testConfig(t, discovery.Config{
		Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
		Path:  root, Store: st, Loader: l, Selection: selection.Request{Roots: []manifest.NamedResource{one}},
	}))
	assert.NoError(t, err)
	assert.Equal(t, result.Index, l.Index)
	assert.Equal(t, len(l.PromotionDocuments(one)), 0)
	assert.Equal(t, len(l.PromotionDocuments(two)), 0)
	assert.Equal(t, st.GetObject(one) != nil, true)
	assert.Equal(t, st.GetObject(two), nil)
	assert.Equal(t, l.Options.Session.Snapshot().Reconcile(one), true)
	assert.Equal(t, l.Options.Session.Snapshot().Reconcile(two), false)
}

func testSessionUnchangedEntryConstruction(t *testing.T) {
	t.Helper()
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	for side, name := range []string{"base", "head"} {
		t.Run(name, func(t *testing.T) {
			logs.Reset()
			root := t.TempDir()
			input := fstest.MapFS{
				"entry/kustomization.yaml": {Data: []byte(manifesttest.Resources("child.yaml"))},
				"entry/child.yaml": manifesttest.ManifestFile(
					manifesttest.Kustomization("apps", "child", "./workload"),
				),
				"workload/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
				"workload/cm.yaml": manifesttest.ManifestFile(
					manifesttest.ConfigMap("", "selected", map[string]string{"value": "changed"}),
				),
			}
			st := store.New()
			l := loader.New(st)
			configureSelection(t, l, selection.Request{Changed: true})
			source := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input}
			st.SetArtifact(manifest.BootstrapSourceID, source)
			peer := store.New()
			peer.SetArtifact(
				manifest.BootstrapSourceID,
				&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
			)
			stores := [2]*store.Store{st, peer}
			if side == 1 {
				stores[0], stores[1] = stores[1], stores[0]
			}
			var err error
			l.Options.Changes, err = change.Qualify(
				t.Context(),
				detectChanges(t, []string{"workload/cm.yaml"}, []string{"workload/cm.yaml"}),
				change.SourcePair{Stores: stores},
				manifest.WorkScope{},
			)
			assert.NoError(t, err)
			session, err := discovery.BeginTest(
				t.Context(),
				testConfig(t, discovery.Config{
					Input:     source,
					Path:      filepath.Join(root, "entry"),
					Store:     st,
					Loader:    l,
					Selection: selection.Request{Changed: true},
				}),
			)
			assert.NoError(t, err)
			requests := 0
			for {
				proposal, prepareErr := admitSelection(t.Context(), t, l,
					selection.PrepareRequest{Generation: nil, Reads: nil, History: nil, Invocation: true},
				)
				assert.NoError(t, prepareErr)
				for _, path := range proposal.Blocked {
					if path == "entry" {
						requests++
					}
				}
				advanced, advanceErr := session.Advance(t.Context(), proposal)
				assert.NoError(t, advanceErr)
				if !advanced {
					break
				}
			}
			_, err = session.Freeze(t.Context())
			assert.NoError(t, err)
			builds := strings.Count(logs.String(), `"msg":"kustomize: build"`)
			t.Logf("root construction requests=%d actual builds=%d", requests, builds)
			assert.Equal(t, requests, 0)
			assert.Equal(t, builds, 0)
		})
	}
}
