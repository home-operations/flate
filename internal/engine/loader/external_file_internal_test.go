package loader

import (
	"path/filepath"
	"slices"
	"testing"
	"testing/fstest"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func externalFileHelmReleaseFiles(child string) fstest.MapFS {
	source := manifesttest.GitRepository("flux-system", "flux-system", "https://example.invalid/repo.git")
	source.Spec.Reference = &sourcev1.GitRepositoryRef{Branch: "main"}
	source.Spec.Interval.Duration = time.Minute
	interval := metav1.Duration{Duration: 10 * time.Minute}
	owner := func(name, dir string) *kustomizev1.Kustomization {
		k := manifesttest.KustomizationFrom(source.Namespace, name, dir, manifesttest.GitSource("", source.Name))
		k.Spec.Interval, k.Spec.Prune = interval, true
		return k
	}
	release := &helmv2.HelmRelease{Name: "demo", Namespace: "default", Spec: helmv2.HelmReleaseSpec{
		Interval: interval, Values: manifesttest.JSON(map[string]string{"v": "2"}),
		Chart: &helmv2.HelmChartTemplate{Spec: helmv2.HelmChartTemplateSpec{
			Chart: "./charts/demo", SourceRef: &helmv2.CrossNamespaceObjectReference{
				Kind: sourcev1.GitRepositoryKind, Name: source.Name, Namespace: source.Namespace,
			},
		}},
	}}
	return fstest.MapFS{
		"site-a/sync.yaml":                manifesttest.ManifestFile(source, owner(source.Name, "./site-a")),
		"site-a/parent.yaml":              manifesttest.ManifestFile(owner("parent", "./layer/site-a")),
		"layer/site-a/kustomization.yaml": {Data: []byte(manifesttest.Resources("../common/child.yaml"))},
		"layer/common/child.yaml":         manifesttest.ManifestFile(owner(child, "./payload/one")),
		"payload/one/hr.yaml":             manifesttest.ManifestFile(release),
		"charts/demo/Chart.yaml":          {Data: []byte(manifesttest.ChartMetadata(release.Name, "0.1.0"))},
		"charts/demo/templates/cm.yaml": manifesttest.ManifestFile(
			manifesttest.ConfigMap("", release.Name, map[string]string{"v": "{{ .Values.v }}"}),
		),
	}
}

func TestFinalizeIndex_ExternalFileStructuralClosure(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{
			Provider:  store.ProviderInput,
			LocalPath: root,
			FS:        externalFileHelmReleaseFiles("child"),
		},
	)
	l := New(st)
	defer l.Close()
	l.SourceRoot = root
	hr := testutil.HelmReleaseID("default", "demo")
	child := testutil.KustomizationID("flux-system", "child")
	parent := testutil.KustomizationID("flux-system", "parent")
	configureSelection(t, l, selection.Request{Roots: []manifest.NamedResource{hr}, Changed: true})
	l.Options.Changes = detectChanges(t, []string{"payload/one/hr.yaml"}, []string{"payload/one/hr.yaml"})
	_, err := l.Load(t.Context(), filepath.Join(root, "site-a"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	assert.Equal(t, l.frozen, false)
	occurrence, known := l.Occurrence(child)
	assert.FatalIf(t, !known, "external child has no discovery occurrence")
	assert.Equal(t, occurrence.Identity, child)
	assert.Equal(t, occurrence.Authored, child)
	assert.Equal(t, occurrence.Path, "./payload/one")
	assert.Equal(t, occurrence.Declaration.File, "layer/common/child.yaml")
	record, known := l.Index.Lookup(child)
	assert.Equal(t, known, true)
	assert.Equal(t, record.Parent, parent)
	assert.Equal(t, slices.Contains(testutil.Owners(record.Productions), parent), true)
	assert.Equal(t, st.GetObject(child) == nil, true)
	assert.Equal(t, slices.Contains(l.Index.Claims["payload/one/"], child), true)
	assert.Equal(t, slices.ContainsFunc(l.scopes.contributions, func(c scopeContribution) bool {
		return c.owner == child && c.context.dir == "payload/one"
	}), true)
	payload, known := l.Index.Lookup(hr)
	assert.Equal(t, known, true)
	assert.Equal(t, slices.Contains(testutil.Owners(payload.Productions), child), true)
	construction := l.construction
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	assert.Equal(t, l.construction, construction)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	assert.Equal(t, l.frozen, true)
	assert.Equal(t, l.construction, construction)
	assert.Equal(t, st.GetObject(child) == nil, true)
	proposal, err := prepareSelection(t.Context(), t, l, selection.PrepareRequest{Invocation: true})
	assert.NoError(t, err)
	defer proposal.Retire()
	assert.Equal(t, slices.Contains(proposal.Selected, hr), true)
	assert.Equal(t, slices.Contains(proposal.Needed, child), true)
}
