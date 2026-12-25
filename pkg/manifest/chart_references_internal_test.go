package manifest

import (
	"testing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestResolveChartSource_EffectiveNamespace(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, namespace, want, apiVersion, group string
		kind, version                            string
		resolve                                  bool
	}{
		{"inherited namespace", "", "effective", "", SourceDomain, KindHelmChart, "", true},
		{"explicit namespace", "other", "other", "", SourceDomain, KindHelmChart, "", true},
		{"explicit source group", "", "effective", SourceDomain + "/v1", SourceDomain, KindHelmChart, "", true},
		{"explicit core group", "", "effective", "v1", "", KindHelmChart, "", false},
		{"foreign group", "", "effective", "foreign.example/v1", "foreign.example", KindHelmChart, "", false},
		{"non-chart kind", "", "effective", "", SourceDomain, KindOCIRepository, "", false},
		{"already versioned", "", "effective", "", SourceDomain, KindHelmChart, "1.2.3", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testResolveChartSourceEffectiveNamespaceCase(t, &tc)
		},
		)
	}
}

func testResolveChartSourceEffectiveNamespaceCase(
	t *testing.T,
	testCaseInput *struct {
		name       string
		namespace  string
		want       string
		apiVersion string
		group      string
		kind       string
		version    string
		resolve    bool
	},
) {
	t.Helper()

	ref := &helmv2.CrossNamespaceSourceReference{
		Name:       "chart",
		Kind:       testCaseInput.kind,
		Namespace:  testCaseInput.namespace,
		APIVersion: testCaseInput.apiVersion,
	}
	parsed4, err := ParseDoc(
		manifesttest.Document(
			&helmv2.HelmRelease{Name: "app", Namespace: "authored", Spec: helmv2.HelmReleaseSpec{ChartRef: ref}},
		),
		ParseDocOptions{DefaultNamespace: ""},
	)
	obj := parsed4.Object
	assert.NoError(t, err)
	hr := obj.(*HelmRelease)
	hr.Chart.Version = testCaseInput.version
	assert.Equal(t, hr.ChartRef.Namespace, testCaseInput.namespace)
	projected := hr.WithNamespace("effective").(*HelmRelease)
	before := projected.Chart
	assert.Equal(
		t,
		projected.ChartSource(),
		NamedResource{
			Group:     testCaseInput.group,
			Kind:      testCaseInput.kind,
			Namespace: testCaseInput.want,
			Name:      "chart",
		},
	)
	called := false
	{
		err := projected.ResolveChartSource(func(id NamedResource) BaseManifest {
			called = true
			assert.Equal(
				t,
				id,
				NamedResource{
					Group:     SourceDomain,
					Kind:      KindHelmChart,
					Namespace: testCaseInput.want,
					Name:      "chart",
				},
			)
			return &HelmChartSource{
				Namespace:                id.Namespace,
				Chart:                    "resolved",
				ValuesFiles:              []string{"values.yaml"},
				IgnoreMissingValuesFiles: true,
				SourceRef: sourcev1.LocalHelmChartSourceReference{
					Kind: KindHelmRepository,
					Name: id.Name,
				},
			}
		})
		assert.NoError(t, err)
	}
	assert.Equal(t, called, testCaseInput.resolve)
	if testCaseInput.resolve {
		assert.Equal(
			t,
			projected.ChartSource(),
			NamedResource{Group: SourceDomain, Kind: KindHelmChart, Namespace: testCaseInput.want, Name: "chart"},
		)
		assert.Equal(t, projected.Chart.Name, "resolved")
		assert.Equal(t, projected.Chart.Version, "")
		assert.Diff(t, projected.ChartValuesFiles, []string{"values.yaml"})
		assert.Equal(t, projected.IgnoreMissingValuesFiles, true)
	} else {
		assert.Equal(t, projected.Chart, before)
	}
	assert.Equal(t, hr.ChartSource().Namespace, func() string {
		if testCaseInput.namespace != "" {
			return testCaseInput.namespace
		}
		return "authored"
	}())
	assert.Equal(t, hr.ChartRef.Namespace, testCaseInput.namespace)
	assert.Equal(t, hr.Namespace, "authored")
}
