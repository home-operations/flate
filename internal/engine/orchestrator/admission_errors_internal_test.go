package orchestrator

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type admissionErrorFS struct {
	fs.FS

	armed atomic.Bool
	cause error
}

func (f *admissionErrorFS) Open(name string) (fs.File, error) {
	if name == "flux/input.yaml" && f.armed.Load() {
		return nil, f.cause
	}
	return f.FS.Open(name)
}

func TestRender_AdmissionErrorPrecedesOptionalPolicy(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, kind     string
		helm, optional bool
		allowMissing   bool
	}{
		{name: "helm_optional", kind: manifest.KindConfigMap, helm: true, optional: true},
		{name: "helm_allow_missing", kind: manifest.KindSecret, helm: true, allowMissing: true},
		{name: "substitute_optional", kind: manifest.KindConfigMap, optional: true},
		{name: "substitute_secret", kind: manifest.KindSecret, allowMissing: true},
	} {
		t.Run(
			tc.name,
			func(t *testing.T) {
				t.Parallel()
				root := t.TempDir()
				consumer := testutil.KustomizationID("apps", "consumer")
				declaration := manifesttest.YAML(manifesttest.Kustomization("apps", "consumer", "./payload"))
				if tc.helm {
					consumer = testutil.HelmReleaseID("apps", "consumer")
					release := testutil.HelmRelease(
						"consumer",
						"apps",
						"charts/demo",
						manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "charts"},
					)
					release.Spec.Interval.Duration = 10 * time.Minute
					declaration = manifesttest.YAML(release)
				}
				testutil.WriteFile(t, root, "flux/consumer.yaml", declaration)
				testutil.WriteFile(
					t,
					root,
					"flux/charts.yaml",
					manifesttest.YAML(
						manifesttest.GitRepository("apps", "charts", "https://fixture.invalid/repo"),
					),
				)
				settings := manifesttest.ConfigMap("apps", "input", map[string]string{"values.yaml": "{}"})
				var supplied runtime.Object = settings
				if tc.kind == manifest.KindSecret {
					supplied = &corev1.Secret{
						Name:       settings.Name,
						Namespace:  settings.Namespace,
						StringData: settings.Data,
					}
				}
				testutil.WriteManifests(t, root, "flux/input.yaml", supplied)
				testutil.WriteFile(t, root, "payload/kustomization.yaml", manifesttest.Resources())
				cause := errors.New("fixture exact hydration failed")
				inputFS := &admissionErrorFS{FS: os.DirFS(root), cause: cause}
				input := &store.SourceArtifact{
					Provider:  store.ProviderInput,
					LocalPath: root,
					LocalRoot: root,
					FS:        inputFS,
				}
				var missingKinds []string
				if tc.allowMissing {
					missingKinds = []string{manifest.KindSecret}
				}
				o, err := newTestOrchestrator(
					t,
					Tree{
						Path: filepath.Join(
							root,
							"flux",
						),
						RepoRoot: root,
						Input:    input,
						SelfURLs: []string{
							"https://fixture.invalid/repo",
						},
					},
					Config{
						RecordWork:        true,
						Concurrency:       2,
						AllowMissingKinds: missingKinds,
						Selection: selection.Request{
							Roots: []manifest.NamedResource{
								consumer,
							},
						},
					},
				)
				assert.NoError(t, err)
				// Exact hydration requires a frozen census without prepared entry payloads.
				assert.NoError(t, o.discover(t.Context()))
				assert.NoError(t, o.loader.FinalizeIndex(t.Context(), root, true))
				assert.NoError(t, o.completeBootstrap(t.Context()))
				assert.NoError(t, o.prepareInvocation(t.Context()))
				assert.NoError(t, o.installAdmission(t.Context()))
				dependency := manifest.NamedResource{Kind: tc.kind, Namespace: "apps", Name: "input"}
				assert.Equal(t, o.store.GetObject(dependency) == nil, true)
				var object manifest.BaseManifest
				controller := o.ksc.Controller
				if tc.helm {
					hr := o.store.GetDeclaration(consumer).(*manifest.HelmRelease).Clone()
					hr.ValuesFrom = []manifest.ValuesReference{{Kind: tc.kind, Name: "input", Optional: tc.optional}}
					object, controller = hr, o.hrc.Controller
				} else {
					ks := o.store.GetDeclaration(consumer).(*manifest.Kustomization).Clone()
					ks.PostBuild = &kustomizev1.PostBuild{
						SubstituteFrom: []kustomizev1.SubstituteReference{
							{
								Kind:     tc.kind,
								Name:     "input",
								Optional: tc.optional,
							},
						},
					}
					object = ks
				}
				o.store.AddObject(object)
				inputFS.armed.Store(true)
				var execution base.Execution
				execution.Init(controller, consumer)
				_, err = execution.DataInputs(
					t.Context(),
					object,
					values.NewStoreProvider(&execution.Reads, execution.Reads.ID()),
				)
				assert.Equal(t, errors.Is(err, cause), true)
				assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
				execution.Close()
				result, err := o.collectResult(t.Context(), o.run(t.Context()))
				t.Cleanup(result.Close)
				assert.Equal(t, errors.Is(err, manifest.ErrFlux), true)
				status, _ := o.store.GetStatus(consumer)
				assert.Equal(t, status.Status, store.StatusFailed)
				assert.Equal(t, strings.Contains(status.Message, cause.Error()), true)
				assert.Equal(t, status.IsDependencyFailure(), false)
				assert.Equal(t, o.store.GetObject(dependency) == nil, true)
				assert.Equal(t, o.store.GetArtifact(consumer, store.ArtifactContent) == nil, true)
				assert.Equal(t, len(outputByParent(result.Manifests)[consumer]), 0)
			},
		)
	}
}
