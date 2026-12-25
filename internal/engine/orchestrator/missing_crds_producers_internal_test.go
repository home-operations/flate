package orchestrator

import (
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func testMissingCRDsChildrenAndProducersCase(
	t *testing.T,
	testCaseInput *struct {
		mode string

		enabled bool
	},
) {
	t.Helper()

	dir := crdFixture(t, testCaseInput.mode)
	var allowed []string
	if testCaseInput.enabled {
		allowed = []string{manifest.KindCustomResourceDefinition}
	}
	renderedSingleton1, err := renderTreesForTest(t.Context(), t,
		[]Tree{{Path: dir, RepoRoot: dir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
		Config{CacheDir: t.TempDir(), Concurrency: 2, AllowMissingKinds: allowed},
	)
	assert.FatalIf(t, len(renderedSingleton1) != 1, "missing render: %v", err)
	o := renderedSingleton1[0].Orchestrator
	res := renderedSingleton1[0].Result
	if (testCaseInput.mode == "absent" || testCaseInput.mode == "unreferenced") &&
		!testCaseInput.enabled {
		assert.FatalIf(
			t,
			err == nil || !strings.Contains(err.Error(), "dependency not found"),
			"strict absent error=%v",
			err,
		)
		assert.Equal(
			t,
			o.store.GetArtifact(
				manifest.NamedResource{
					Group:     fluxopv1.GroupVersion.Group,
					Kind:      manifest.KindResourceSet,
					Namespace: "flux-system",
					Name:      "flux-operator",
				},
				store.ArtifactContent,
			) == nil,
			true,
		)
		return
	}
	assert.FatalIf(t, err != nil, "%v", err)
	assertIssueChildren(t, o)
	crd := manifest.NamedResource{
		Group: apix.GroupName,
		Kind:  manifest.KindCustomResourceDefinition,
		Name:  "helmreleases.helm.toolkit.fluxcd.io",
	}
	var warnings []manifest.Warning
	{
		wValues := res.Warnings
		for wIndex := range wValues {
			w := wValues[wIndex]

			if w.Category == manifest.WarnMissingCRD {
				warnings = append(warnings, w)
			}
		}
	}
	if testCaseInput.mode == "absent" || testCaseInput.mode == "unreferenced" {
		assert.Diff(
			t,
			warnings,
			[]manifest.Warning{
				{
					Resource: crd,
					Subject:  manifest.DiagnosticFor(crd, nil),
					Related: []manifest.NamedResource{
						{
							Group:     fluxopv1.GroupVersion.Group,
							Kind:      manifest.KindResourceSet,
							Namespace: "flux-system",
							Name:      "flux-operator",
						},
					},
					Category: manifest.WarnMissingCRD,
					Count:    1,
					Message:  "CRD " + crd.String() + " absent from offline inputs; accepted for ResourceSet.fluxcd.controlplane.io/flux-system/flux-operator",
				},
			},
		)
		assert.Equal(t, o.store.GetObject(crd) == nil, true)
	} else {
		assert.Equal(t, len(warnings), 0)
		assert.Equal(t, o.store.GetObject(crd) != nil, true)
	}
}
