package loader

import (
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestFinalizeIndex_TransformedRunnableIdentity(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"children/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Resources:  []string{"child.yaml", "release.yaml"},
				NamePrefix: "pre-",
				NameSuffix: "-post",
			},
		),
	)
	testutil.WriteManifests(t, root, "children/child.yaml", manifesttest.Kustomization("apps", "child", "./app"))
	testutil.WriteManifests(
		t,
		root,
		"children/release.yaml",
		&helmv2.HelmRelease{
			Name:      "release",
			Namespace: "apps",
			Spec: helmv2.HelmReleaseSpec{
				Interval: metav1.Duration{Duration: time.Hour},
				ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "chart"},
			},
		},
	)
	st := store.New()
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps", Path: "./children"}
	st.AddObject(owner)
	index := rendererFixture(t, loaderFixture(st, nil), root)
	for _, authored := range []manifest.NamedResource{testutil.KustomizationID("apps", "child"), testutil.HelmReleaseID("apps", "release")} {
		id := authored
		id.Name = "pre-" + authored.Name + "-post"
		record, known := index.Lookup(id)
		assert.Equal(t, known, true)
		assert.Equal(t, record.Authored, authored)
		assert.Equal(t, record.Path, "")
		assert.Equal(t, index.IsFileIndexed(id), false)
		productions := st.Productions(id, index)
		assert.FatalIf(t, len(productions) != 1, "productions for %s: %v", id, productions)
		assert.Equal(t, productions[0].Owner, owner.Named())
		assert.Equal(t, productions[0].Authored, authored)
		assert.Equal(t, productions[0].Materializer(id), owner.Named())
		assert.Equal(t, st.GetObject(id), nil)
	}
}
