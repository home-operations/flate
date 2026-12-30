package discovery

import (
	"path/filepath"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

func TestAdvance_UnreadableInputReachesFixpoint(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"flux/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "apps", Resources: []string{"consumer.yaml", "source.yaml"}}),
	)
	consumer := manifesttest.KustomizationFrom("", "consumer", "./app", manifesttest.GitSource("", "cluster"))
	consumer.Spec.PostBuild = manifesttest.SubstituteFrom("Secret", "settings")
	testutil.WriteManifests(t, root, "flux/consumer.yaml", consumer)
	testutil.WriteFile(
		t,
		root,
		"flux/source.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository("", "cluster", "git://fixture.invalid/repo"),
		),
	)
	testutil.WriteFile(t, root, "app/kustomization.yaml", manifesttest.Resources("settings.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"app/settings.yaml",
		manifesttest.WithSOPS(
			&corev1.Secret{
				Name:       "settings",
				StringData: map[string]string{"KEY": "ENC[AES256_GCM,data:x,iv:y,tag:z,type:str]"},
			},
			map[string]any{"mac": "encrypted"},
		),
	)
	st := store.New()
	l := loader.New(st)
	configureSelection(t, l, selection.Request{Changed: true})
	l.Options.Changes = detectChanges(t, []string{"flux/consumer.yaml"}, []string{"flux/consumer.yaml"})
	session, err := beginTest(
		t.Context(),
		testConfig(t, Config{
			Path:      filepath.Join(root, "flux"),
			RepoRoot:  root,
			SelfURLs:  []string{"git://fixture.invalid/repo"},
			Store:     st,
			Loader:    l,
			Selection: selection.Request{Changed: true},
		}),
	)
	assert.NoError(t, err)
	for range 3 {
		proposal, err := admitSelection(t.Context(), t, l,
			selection.PrepareRequest{Generation: nil, Reads: nil, History: nil, Invocation: true},
		)
		assert.NoError(t, err)
		advanced, err := session.Advance(t.Context(), proposal)
		assert.NoError(t, err)
		if !advanced {
			return
		}
	}
	t.Fatal("construction repeatedly readmitted the unreadable input without reaching a fixpoint")
}
