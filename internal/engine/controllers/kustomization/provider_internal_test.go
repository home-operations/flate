package kustomization

import (
	"context"
	"errors"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/kustomize"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/gitrepo"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestSubstitutionProvider_ExactIdentity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, kind, namespace, ref string
		accepted                   bool
	}{
		{"exact", manifest.KindConfigMap, "apps", "external", true},
		{"wrong kind", manifest.KindSecret, "apps", "external", false},
		{"wrong namespace", manifest.KindConfigMap, "other", "external", false},
		{"wrong name", manifest.KindConfigMap, "apps", "other", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			var source manifest.BaseManifest = &manifest.ConfigMap{Name: tc.ref, Namespace: tc.namespace, Data: map[string]any{"VALUE": "supplied"}}
			if tc.kind == manifest.KindSecret {
				source = &manifest.Secret{
					Name:       tc.ref,
					Namespace:  tc.namespace,
					StringData: map[string]any{"VALUE": "supplied"},
				}
			}
			st.AddDeclaration(
				store.Declaration{
					Obj:  source,
					Doc:  testutil.ObjectDocument(source),
					Role: store.SuppliedDeclaration,
				},
			)
			c := New(st, task.NewBounded(2), nil)
			c.Configure(Options{}, sourcecache.RetryConfig{})
			execution := c.newExecution(testutil.KustomizationID("apps", "consumer"))
			defer execution.run.Close()
			input := execution.run.Data().Lookup(
				manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "external"},
			)
			assert.FatalIf(t, (input.Data != nil) != tc.accepted, "input=%+v accepted=%t", input, tc.accepted)
		})
	}
}

func TestSubstitutionProvider_AcceptedSourceAndFallback(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ external, late manifest.BaseManifest }{
		{
			&manifest.ConfigMap{Name: "external", Namespace: "apps", Data: map[string]any{"VALUE": "supplied"}},
			&manifest.ConfigMap{Name: "external", Namespace: "apps", Data: map[string]any{"VALUE": "late"}},
		},
		{
			&manifest.Secret{Name: "external", Namespace: "apps", StringData: map[string]any{"VALUE": "supplied"}},
			&manifest.Secret{Name: "external", Namespace: "apps", StringData: map[string]any{"VALUE": "late"}},
		},
	} {
		t.Run(tc.external.Named().Kind, func(t *testing.T) {
			t.Parallel()
			external := tc.external
			st := store.New()
			other := external.WithNamespace("other")
			st.AddObject(other)
			c := New(st, task.NewBounded(2), nil)
			st.AddDeclaration(
				store.Declaration{
					Obj:  external,
					Doc:  testutil.ObjectDocument(external),
					Role: store.SuppliedDeclaration,
				},
			)
			c.Configure(Options{}, sourcecache.RetryConfig{})
			st.AddObject(tc.late)
			execution := c.newExecution(testutil.KustomizationID("apps", "consumer"))
			defer execution.run.Close()
			provider := values.NewStoreProvider(&execution.run.Reads, execution.run.Reads.ID())
			missing := manifest.NamedResource{Kind: external.Named().Kind, Namespace: "apps", Name: "absent"}
			assert.FatalIf(t, provider.Lookup(external.Named()).Data != tc.late.(manifest.Data) ||
				provider.Lookup(other.Named()).Data != other.(manifest.Data) ||
				provider.Lookup(missing).Data != nil, "%v", "provider lost repository precedence or exact identity")
			assert.FatalIf(
				t,
				!provider.Lookup(external.Named()).Data.HasKeys(),
				"%v",
				"readable supplied source reported unreadable",
			)

			{
				valueResult, err := values.NewStoreProvider(st, manifest.NamedResource{}).
					Lookup(external.Named()).Data.
					Value("VALUE")
				got := valueResult.Value
				assert.FatalIf(t, err != nil ||
					got != "late", "%v", "ordinary provider used supplied values")
			}
		})
	}
}

//nolint:paralleltest // This test changes process-global state.
//nolint:paralleltest // The test calls a helper that changes process-global state.
func TestSubstitutionProvider_SuppliedLookupAllocations(t *testing.T) {
	for _, source := range []manifest.BaseManifest{
		&manifest.ConfigMap{Name: "external", Namespace: "apps", Data: map[string]any{"VALUE": "supplied"}},
		&manifest.Secret{Name: "external", Namespace: "apps", StringData: map[string]any{"VALUE": "supplied"}},
	} {
		t.Run(source.Named().Kind, func(t *testing.T) {
			st := store.New()
			c := New(st, task.NewBounded(2), nil)
			st.AddDeclaration(
				store.Declaration{
					Obj:  source,
					Doc:  testutil.ObjectDocument(source),
					Role: store.SuppliedDeclaration,
				},
			)
			c.Configure(Options{}, sourcecache.RetryConfig{})
			execution := c.newExecution(testutil.KustomizationID("apps", "consumer"))
			defer execution.run.Close()
			provider := execution.run.Data()
			id := source.Named()
			assert.FatalIf(t, provider.Lookup(id).Data == nil, "%v", "provider lost supplied identity")
			{
				allocs := testing.AllocsPerRun(100, func() { provider.Lookup(id) })
				assert.FatalIf(t, allocs != 0, "supplied lookup allocated %g times, want 0", allocs)
			}
		})
	}
}

func TestReconcile_StrictSubstitutionClassification(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(t, root, "app/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"app/cm.yaml",
		manifesttest.ConfigMap("", "output", map[string]string{"value": "${MISSING}"}),
	)
	st := store.New()
	location, err := gitrepo.Locate(t.Context(), root, "")
	assert.NoError(t, err)
	inputDirectory, err := gittree.OpenDirectory(t.Context(), location)
	assert.NoError(t, err)
	input := inputDirectory.Artifact()
	assert.NoError(t, inputDirectory.Close())
	st.SetArtifact(manifest.BootstrapSourceID, input)
	owner := cachetest.New(t, "", sourcecache.New)
	tasks := task.NewBounded(2)
	trees := kustomize.NewTreeCache(owner, nil, tasks)
	c := New(st, tasks, trees)
	c.Configure(Options{Cache: owner, StrictSubstitutions: true}, sourcecache.RetryConfig{})
	consumer := manifesttest.Kustomization("apps", "consumer", "app")
	consumer.Spec.PostBuild = &kustomizev1.PostBuild{SubstituteStrategy: kustomizev1.SubstituteStrategyAlways}
	docs, err := testutil.SplitDocs(
		[]byte(
			manifesttest.YAML(consumer),
		),
	)
	assert.FatalIf(t, err != nil, "%v", err)
	parsed, err := manifest.ParseDoc(docs[0], manifest.ParseDocOptions{DefaultNamespace: ""})
	obj := parsed.Object
	assert.FatalIf(t, err != nil, "%v", err)
	ks := obj.(*manifest.Kustomization)
	st.AddObject(ks)
	tasks.Go(
		t.Context(),
		"reconcile",
		func(ctx context.Context) { err = c.newExecution(ks.Named()).reconcile(ctx, ks, manifest.DrainNone) },
	)
	tasks.BlockTillDone()
	assert.FatalIf(
		t,
		!errors.Is(err, manifest.ErrFlux) || !errors.Is(err, manifest.ErrInvalidSubstituteReference),
		"strict engine failure lost classification: %v",
		err,
	)
}
