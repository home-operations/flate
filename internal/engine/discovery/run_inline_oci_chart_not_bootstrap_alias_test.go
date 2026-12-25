package discovery_test

import (
	"path/filepath"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/discovery"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRun_InlineOCIChartNotBootstrapAlias(t *testing.T) {
	t.Parallel()
	for _, scan := range []string{".", "entry"} {
		for _, kind := range []string{manifest.KindGitRepository, manifest.KindOCIRepository, manifest.KindBucket} {
			t.Run(scan+"/"+kind, func(t *testing.T) {
				t.Parallel()
				root := t.TempDir()
				testutil.WriteFile(
					t,
					root,
					"entry/release.yaml",
					manifesttest.YAML(
						&helmv2.HelmRelease{
							Name:      "release",
							Namespace: "apps",
							Spec: helmv2.HelmReleaseSpec{
								Interval: metav1.Duration{Duration: 10 * time.Minute},
								Chart: &helmv2.HelmChartTemplate{
									Kind: sourcev1.OCIRepositoryKind,
									Spec: helmv2.HelmChartTemplateSpec{URL: "oci://registry.example.test/chart"},
								},
							},
						},
					),
				)
				testutil.WriteManifests(
					t,
					root,
					"entry/ordinary.yaml",
					manifesttest.KustomizationFrom(
						"apps",
						"ordinary",
						"./apps",
						kustomizev1.CrossNamespaceSourceReference{Kind: kind, Name: "ordinary"},
					),
				)
				testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources("cm.yaml"))
				testutil.WriteManifests(t, root, "apps/cm.yaml", manifesttest.ConfigMap("", "input", nil))
				st := store.New()
				result, err := discovery.Run(
					t.Context(),
					testConfig(t, discovery.Config{Path: filepath.Join(root, scan), RepoRoot: root, Store: st}),
				)
				assert.NoError(t, err)
				assert.FatalIf(
					t,
					result.Index.Records[testutil.HelmReleaseID("apps", "release")].Declaration == nil,
					"%v",
					"inline release was not admitted",
				)
				generated := manifest.NamedResource{
					Group:     manifest.SourceDomain,
					Kind:      manifest.KindOCIRepository,
					Namespace: "apps",
					Name:      "apps-release",
				}
				assert.FatalIf(
					t,
					st.GetObject(generated) != nil || st.GetArtifact(generated, store.ArtifactContent) != nil,
					"%v",
					"ungenerated chart source became a bootstrap alias",
				)
				ordinary := manifest.NamedResource{
					Group:     manifest.SourceDomain,
					Kind:      kind,
					Namespace: "apps",
					Name:      "ordinary",
				}
				artifact, ok := st.GetArtifact(ordinary, store.ArtifactContent).(*store.SourceArtifact)
				assert.FatalIf(
					t,
					!ok || (artifact.Provider != store.ProviderAlias) || st.GetObject(ordinary) == nil,
					"tree source was not aliased: %+v",
					artifact,
				)
			})
		}
	}
}
