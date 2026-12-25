package orchestrator

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	corev1 "k8s.io/api/core/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func operatorResourceSet(suspend bool) *fluxopv1.ResourceSet {
	const name, ns = "flux-operator", "flux-system"
	hour := metav1.Duration{Duration: time.Hour}
	source := &sourcev1.OCIRepository{Name: name, Namespace: ns, Spec: sourcev1.OCIRepositorySpec{
		Suspend:   suspend,
		Interval:  &hour,
		URL:       "oci://ghcr.io/controlplaneio-fluxcd/charts/flux-operator",
		Reference: &sourcev1.OCIRepositoryRef{SemVer: "*"},
		Verify: &sourcev1.OCIRepositoryVerification{
			Provider: "cosign",
			MatchOIDCIdentity: []sourcev1.OIDCIdentityMatch{
				{
					Issuer:  `^https://token\.actions\.githubusercontent\.com$`,
					Subject: `^https://github\.com/controlplaneio-fluxcd/charts/\.github/workflows/release\.yml@refs/tags/v\d+\.\d+\.\d+$`,
				},
			},
		},
	}}
	release := testutil.HelmRelease(name, ns, "", manifest.NamedResource{Kind: sourcev1.OCIRepositoryKind, Name: name})
	release.Spec.Interval = hour
	release.Spec.ServiceAccountName, release.Spec.ReleaseName, release.Spec.Suspend = name, name, suspend
	release.Spec.Values = manifesttest.JSON(map[string]any{
		"multitenancy": map[string]any{"enabled": true, "defaultServiceAccount": "default"},
		"reporting":    map[string]string{"interval": "5m"},
	})
	return &fluxopv1.ResourceSet{Name: name, Namespace: ns, Spec: fluxopv1.ResourceSetSpec{
		ServiceAccountName: name,
		DependsOn: []fluxopv1.Dependency{
			{
				APIVersion: apix.SchemeGroupVersion.String(),
				Kind:       manifest.KindCustomResourceDefinition,
				Name:       helmReleaseCRD().Name,
			},
		},
		Resources: []*apix.JSON{manifesttest.JSON(source), manifesttest.JSON(release)},
	}}
}

func helmReleaseCRD() *apix.CustomResourceDefinition {
	const plural = "helmreleases"
	return &apix.CustomResourceDefinition{
		Name: plural + "." + helmv2.GroupVersion.Group,
		Spec: apix.CustomResourceDefinitionSpec{
			Group: helmv2.GroupVersion.Group,
			Names: apix.CustomResourceDefinitionNames{
				Kind:     helmv2.HelmReleaseKind,
				Plural:   plural,
				Singular: "helmrelease",
			},
			Scope: apix.NamespaceScoped,
			Versions: []apix.CustomResourceDefinitionVersion{
				{
					Name:    helmv2.GroupVersion.Version,
					Served:  true,
					Storage: true,
					Schema: &apix.CustomResourceValidation{
						OpenAPIV3Schema: &apix.JSONSchemaProps{Type: "object", XPreserveUnknownFields: new(true)},
					},
				},
			},
		},
	}
}

func crdFixture(t *testing.T, mode string) string {
	t.Helper()
	dir := t.TempDir()
	testutil.GitInit(t, dir)
	testutil.WriteFile(t, dir, "kustomization.yaml", manifesttest.Resources("flux/ks.yaml"))
	testutil.WriteFile(t, dir, "flux/ks.yaml", manifesttest.YAML(dagOwner("apps", "apps", "")))
	testutil.WriteFile(t, dir, "apps/kustomization.yaml", manifesttest.Resources("rs.yaml"))
	rs := operatorResourceSet(true)
	if mode == "helm produced" {
		rs.Spec.DependsOn = append(
			[]fluxopv1.Dependency{
				{APIVersion: helmv2.GroupVersion.String(), Kind: manifest.KindHelmRelease, Name: "crd-producer"},
			},
			rs.Spec.DependsOn...)
	}
	testutil.WriteManifests(t, dir, "apps/rs.yaml", rs)
	switch mode {
	case "supplied":
		testutil.WriteManifests(t, dir, "apps/crd.yaml", helmReleaseCRD())
		testutil.WriteFile(t, dir, "apps/kustomization.yaml", manifesttest.Resources("rs.yaml", "crd.yaml"))
	case "indexed", "unreferenced":
		testutil.WriteManifests(t, dir, "indexed/crd.yaml", helmReleaseCRD())
		if mode == "indexed" {
			testutil.WriteFile(
				t,
				dir,
				"apps/kustomization.yaml",
				manifesttest.Resources("rs.yaml", "../indexed/crd.yaml"),
			)
		}
	case "produced", "unordered":
		dependency := ""
		if mode == "produced" {
			dependency = "crds"
		}
		testutil.WriteManifests(
			t,
			dir,
			"flux/ks.yaml",
			dagOwner("apps", "apps", dependency),
			dagOwner("crds", "crds", ""),
		)
		testutil.WriteFile(t, dir, "crds/kustomization.yaml", manifesttest.Resources("crd.yaml"))
		testutil.WriteManifests(t, dir, "crds/crd.yaml", helmReleaseCRD())
	case "helm produced", "sibling hr":
		testutil.WriteFile(t, dir, "flux/ks.yaml", manifesttest.YAML(dagOwner("apps", "apps", "")))
		release := testutil.HelmRelease("crd-producer", "flux-system", "charts/crds", manifest.BootstrapSourceID)
		release.Spec.Interval.Duration = time.Hour
		testutil.WriteManifests(t, dir, "apps/producer.yaml", release)
		testutil.WriteFile(t, dir, "apps/kustomization.yaml", manifesttest.Resources("rs.yaml", "producer.yaml"))
		testutil.WriteFile(t, dir, "charts/crds/Chart.yaml", manifesttest.ChartMetadata("crds", "0.1.0"))
		testutil.WriteManifests(t, dir, "charts/crds/templates/crd.yaml", helmReleaseCRD())
	}
	return dir
}

func assertIssueChildren(t *testing.T, o *Orchestrator) {
	t.Helper()
	id := manifest.NamedResource{
		Group:     fluxopv1.GroupVersion.Group,
		Kind:      manifest.KindResourceSet,
		Namespace: "flux-system",
		Name:      "flux-operator",
	}
	info, ok := o.store.GetStatus(id)
	assert.FatalIf(t, !ok || info.Status != store.StatusReady, "ResourceSet status=%+v", info)
	art, ok := o.store.GetArtifact(id, store.ArtifactContent).(*store.Emission)
	if !ok || len(art.Manifests) != 2 {
		t.Fatalf(
			"ResourceSet artifact=%+v status=%+v present=%t inventory=%t",
			art,
			info,
			o.store.GetObject(id) != nil,
			o.store.HasInventory(id),
		)
	}
	spec := manifesttest.Document(operatorResourceSet(false))["spec"].(map[string]any)
	children := spec["resources"].([]any)
	want := make([]map[string]any, 0, len(children))
	for _, child := range children {
		doc := child.(map[string]any)
		doc["spec"].(map[string]any)["suspend"] = true
		doc["metadata"].(map[string]any)["labels"] = map[string]any{
			"resourceset.fluxcd.controlplane.io/name":      "flux-operator",
			"resourceset.fluxcd.controlplane.io/namespace": "flux-system",
		}
		want = append(want, doc)
		parsed, err := manifest.ParseDoc(doc, manifest.ParseDocOptions{DefaultNamespace: ""})
		obj := parsed.Object
		assert.FatalIf(t, err != nil, "%v", err)
		{
			diff := cmp.Diff(
				o.store.GetObject(obj.Named()),
				obj,
				cmp.AllowUnexported(manifest.Kustomization{}, manifest.OCIRepository{}, manifest.HelmChartSource{}),
				cmpopts.IgnoreFields(manifest.Kustomization{}, "projection"),
				cmpopts.IgnoreUnexported(manifest.HelmRelease{}),
			)
			assert.FatalIf(t, diff != "", "stored objects changed (-want +got): %s", diff)
		}
	}
	slices.SortFunc(
		want,
		func(a, b map[string]any) int { return strings.Compare(manifest.DocKind(a), manifest.DocKind(b)) },
	)
	got := slices.Clone(art.Manifests)
	slices.SortFunc(got, func(a, b manifest.DocOccurrence) int {
		return strings.Compare(manifest.DocKind(a.Document), manifest.DocKind(b.Document))
	})
	assert.Diff(t, testutil.DocumentMaps(got), want)
}

func TestMissingCRDs_ChildrenAndProducers(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		mode    string
		enabled bool
	}{
		{"absent", false},
		{"supplied", false},
		{"indexed", false},
		{"produced", false},
		{"helm produced", false},
		{"unreferenced", false},
		{"unordered", false},
		{"sibling hr", false},
		{"absent", true},
		{"unreferenced", true},
		{"produced", true},
		{"helm produced", true},
	} {
		t.Run(fmt.Sprintf("enabled_%t/%s", tc.enabled, tc.mode), func(t *testing.T) {
			t.Parallel()
			testMissingCRDsChildrenAndProducersCase(t, &tc)
		},
		)
	}
}

type crdAssessmentOptions struct {
	missing *depwait.MissingPolicy
	kind    store.AssessmentKind
}

func acceptCRDGatesForTest(t *testing.T, st *store.Store, obj manifest.BaseManifest, opts crdAssessmentOptions) {
	t.Helper()
	reads := new(store.ReadSet)
	reads.Init(st, obj.Named(), nil)
	reads.GetObject(obj.Named())
	for ref := range manifest.References(obj, manifest.ReferenceAll) {
		if ref.Gate == 0 || !ref.IsCRD() {
			continue
		}
		reads.Require(ref.DependencyRef)
	}
	waiter := depwait.Waiter{Store: reads, Parent: obj.Named(), Missing: opts.missing}
	err := waiter.Assess(t.Context(), reads, manifest.DrainCascade, depwait.AssessGates)
	assert.Equal(t, err != nil, !opts.missing.AllowsKind(manifest.KindCustomResourceDefinition))
	reads.Accept(opts.kind)
	assert.Equal(t, reads.Valid(), true)
	reads.Retire()
	for range st.Sweep() {
	}
}

func TestWarnMissingCRDs_NoAcceptedInputs(t *testing.T) {
	t.Parallel()
	for _, repeats := range []int{1, 32} {
		t.Run(fmt.Sprintf("references=%d", repeats*2), func(t *testing.T) {
			t.Parallel()
			o := missingCRDsWithoutAcceptedInputs(repeats)
			o.warnMissingCRDs()
			assert.Equal(t, len(o.store.Warnings()), 0)
		})
	}
}

func BenchmarkWarnMissingCRDs_NoAcceptedInputs(b *testing.B) {
	manifest.KindOf(&manifest.RawObject{APIVersion: apix.SchemeGroupVersion.String(), Kind: manifest.KindCustomResourceDefinition}).
		Namespaced()
	var allocations [2]float64
	for i, repeats := range []int{1, 32} {
		o := missingCRDsWithoutAcceptedInputs(repeats)
		allocations[i] = testing.AllocsPerRun(10, o.warnMissingCRDs)
		b.Run(fmt.Sprintf("references=%d", repeats*2), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				o.warnMissingCRDs()
			}
		})
	}
	b.Logf("allocations for 2/64 declared references without accepted inputs: %v", allocations)
	assert.Equal(b, allocations[1], allocations[0])
}

func missingCRDsWithoutAcceptedInputs(repeats int) *Orchestrator {
	st := store.New()
	rs := &manifest.ResourceSet{Name: "app", Namespace: "apps"}
	for range repeats {
		for _, name := range []string{"a.example.com", "b.example.com"} {
			rs.DependsOn = append(rs.DependsOn, fluxopv1.Dependency{
				APIVersion: apix.SchemeGroupVersion.String(),
				Kind:       manifest.KindCustomResourceDefinition,
				Name:       name,
			})
		}
	}
	st.AddObject(rs)
	st.UpdateStatus(rs.Named(), store.StatusInfo{Status: store.StatusReady})
	st.RecordEmitted(rs.Named(), &store.Emission{Complete: true}, nil)
	return &Orchestrator{
		store: st,
		cfg: treeConfig{
			Config: Config{missing: depwait.NewMissingPolicy([]string{manifest.KindCustomResourceDefinition})},
		},
	}
}

func TestWarnMissingCRDs_FinalEligibilityAndOrdering(t *testing.T) {
	t.Parallel()
	s := store.New()
	o := &Orchestrator{
		store: s,
		cfg: treeConfig{
			Config: Config{missing: depwait.NewMissingPolicy([]string{manifest.KindCustomResourceDefinition})},
			Tree:   Tree{},
		},
	}
	crdA := manifest.NamedResource{
		Group: apix.GroupName,
		Kind:  manifest.KindCustomResourceDefinition,
		Name:  "a.example.com",
	}
	crdB := manifest.NamedResource{
		Group: apix.GroupName,
		Kind:  manifest.KindCustomResourceDefinition,
		Name:  "b.example.com",
	}
	ungatedCRD := manifest.NamedResource{Group: crdA.Group, Kind: crdA.Kind, Namespace: "ns"}
	for _, tc := range []struct {
		name                string
		status              store.Status
		hasStatus, artifact bool
	}{
		{"z", store.StatusReady, true, true},
		{"a", store.StatusReady, true, true},
		{"failed", store.StatusFailed, true, true},
		{"pending", store.StatusPending, true, true},
		{"no status", store.StatusReady, false, true},
		{"no artifact", store.StatusReady, true, false},
		{"source artifact", store.StatusReady, true, true},
		{"no accepted inputs", store.StatusReady, true, true},
		{"no CRD inputs", store.StatusReady, true, true},
		{"qualification assessment", store.StatusReady, true, true},
		{"entry binding assessment", store.StatusReady, true, true},
	} {
		rs := &manifest.ResourceSet{
			Name:      tc.name,
			Namespace: "ns",
			DependsOn: []fluxopv1.Dependency{
				{APIVersion: crdB.Group + "/v1", Kind: crdB.Kind, Name: crdB.Name, Namespace: "explicit"},
				{APIVersion: crdA.Group + "/v1", Kind: crdA.Kind, Name: crdA.Name},
				{APIVersion: crdA.Group + "/v1", Kind: crdA.Kind, Name: crdA.Name, Namespace: "explicit"},
				{APIVersion: manifest.CoreAPIVersion, Kind: manifest.KindConfigMap, Name: "missing"},
			},
		}
		rs.DependsOn = append(rs.DependsOn,
			fluxopv1.Dependency{APIVersion: "example.test/v1", Kind: crdA.Kind, Name: crdA.Name},
			fluxopv1.Dependency{APIVersion: corev1.SchemeGroupVersion.String(), Kind: crdB.Kind, Name: crdB.Name})
		for _, dep := range rs.DependsOn {
			manifest.KindOf(&manifest.RawObject{APIVersion: dep.APIVersion, Kind: dep.Kind}).Namespaced()
		}
		s.AddObject(rs)
		if tc.hasStatus {
			s.UpdateStatus(rs.Named(), store.StatusInfo{Status: tc.status, Reason: "", Message: ""})
		}
		if tc.artifact {
			if tc.name == "source artifact" {
				s.SetArtifact(rs.Named(), &store.SourceArtifact{})
			} else {
				s.RecordEmitted(rs.Named(), &store.Emission{Complete: true}, nil)
			}
		}
		if tc.name == "no accepted inputs" {
			continue
		}
		if tc.name == "no CRD inputs" {
			reads := new(store.ReadSet)
			reads.Init(s, rs.Named(), nil)
			reads.GetObject(rs.Named())
			reads.RequireData(
				manifest.NamedResource{Group: "", Kind: manifest.KindConfigMap, Namespace: "ns", Name: "missing"},
			)
			reads.Accept(store.AssessmentReconciled)
			assert.Equal(t, reads.Valid(), true)
			reads.Retire()
			for range s.Sweep() {
			}
			continue
		}
		kind := store.AssessmentReconciled
		switch tc.name {
		case "qualification assessment":
			kind = store.AssessmentQualificationSettled
		case "entry binding assessment":
			kind = store.AssessmentEntryBinding
		}
		acceptCRDGatesForTest(t, s, rs, crdAssessmentOptions{missing: o.cfg.missing, kind: kind})
	}
	testWarnMissingCRDsFinalEligibilityAndOrderingTail(
		t,
		&testWarnMissingCRDsFinalEligibilityAndOrderingTailInputs{
			o:          &o,
			crdA:       &crdA,
			crdB:       &crdB,
			s:          &s,
			ungatedCRD: &ungatedCRD,
		},
	)
}

func testWarnMissingCRDsFinalEligibilityAndOrderingTail(
	t *testing.T,
	tailCaseInput *testWarnMissingCRDsFinalEligibilityAndOrderingTailInputs,
) {
	t.Helper()
	(*tailCaseInput.o).
		warnMissingCRDs()
	want := slices.Grow([]manifest.Warning{}, 2-0)
	for _, crd := range []manifest.NamedResource{(*tailCaseInput.crdA), (*tailCaseInput.crdB)} {
		want = append(
			want,
			manifest.Warning{
				Resource: crd,
				Subject:  manifest.DiagnosticFor(crd, nil),
				Related: []manifest.NamedResource{
					{Group: fluxopv1.GroupVersion.Group, Kind: manifest.KindResourceSet, Namespace: "ns", Name: "a"},
					{Group: fluxopv1.GroupVersion.Group, Kind: manifest.KindResourceSet, Namespace: "ns", Name: "z"},
				},
				Category: manifest.WarnMissingCRD,
				Count:    1,
				Message:  "CRD " + crd.String() + " absent from offline inputs; accepted for ResourceSet.fluxcd.controlplane.io/ns/a, ResourceSet.fluxcd.controlplane.io/ns/z",
			},
		)
	}
	assert.Diff(t, (*tailCaseInput.s).Warnings(), want)
	{
		tcValues := []struct {
			name         string
			declared     []manifest.NamedResource
			inputsFrom   []fluxopv1.InputProviderReference
			gated        []manifest.NamedResource
			semantic     []manifest.NamedResource
			required     []manifest.NamedResource
			warned       []manifest.NamedResource
			semanticOnly bool
		}{
			{name: "no accepted footprint", declared: []manifest.NamedResource{(*tailCaseInput.crdA)}},
			{
				name:         "semantic input",
				semantic:     []manifest.NamedResource{(*tailCaseInput.crdA)},
				required:     []manifest.NamedResource{(*tailCaseInput.crdA)},
				semanticOnly: true,
			},
			{
				name: "ungated CRD reference",
				inputsFrom: []fluxopv1.InputProviderReference{
					{APIVersion: tailCaseInput.crdA.Group + "/v1", Kind: tailCaseInput.crdA.Kind},
				},
				semantic: []manifest.NamedResource{
					(*tailCaseInput.ungatedCRD),
				},
				required: []manifest.NamedResource{(*tailCaseInput.ungatedCRD)},
			},
			{
				name:     "gated and semantic inputs",
				declared: []manifest.NamedResource{(*tailCaseInput.crdA)},
				gated: []manifest.NamedResource{
					(*tailCaseInput.crdA),
				},
				semantic: []manifest.NamedResource{(*tailCaseInput.crdB)},
				required: []manifest.NamedResource{
					(*tailCaseInput.crdA),
					(*tailCaseInput.crdB),
				},
				warned: []manifest.NamedResource{(*tailCaseInput.crdA)},
			},
			{
				name:     "partial acceptance",
				declared: []manifest.NamedResource{(*tailCaseInput.crdA), (*tailCaseInput.crdB)},
				gated: []manifest.NamedResource{
					(*tailCaseInput.crdA),
				},
				required: []manifest.NamedResource{(*tailCaseInput.crdA)},
				warned:   []manifest.NamedResource{(*tailCaseInput.crdA)},
			},
		}
		for tcIndex := range tcValues {
			tc := tcValues[tcIndex]

			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				testWarnMissingCRDsFinalEligibilityAndOrderingCase3(
					t,
					testWarnMissingCRDsFinalEligibilityAndOrderingCase3Inputs{tc: &tc},
				)
			},
			)
		}
	}
	for _, state := range []string{"object", "ready", "pending", "failed", "disabled", "foreign object", "foreign status"} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			testWarnMissingCRDsFinalEligibilityAndOrderingCase4(
				t,
				testWarnMissingCRDsFinalEligibilityAndOrderingCase4Inputs{crdA: tailCaseInput.crdA, state: &state},
			)
		},
		)
	}
}

func testWarnMissingCRDsFinalEligibilityAndOrderingCase(
	t *testing.T,
	testCaseInput *struct {
		name string

		declared []manifest.
				NamedResource
		inputsFrom []fluxopv1.InputProviderReference
		gated      []manifest.
				NamedResource
		semantic     []manifest.NamedResource
		required     []manifest.NamedResource
		warned       []manifest.NamedResource
		semanticOnly bool
	},
) {
	t.Helper()

	st := store.New()
	rs := &manifest.ResourceSet{Name: "app", Namespace: "ns"}
	rs.InputsFrom = testCaseInput.inputsFrom
	for _, crd := range testCaseInput.declared {
		dep := fluxopv1.Dependency{
			APIVersion: crd.Group + "/v1",
			Kind:       crd.Kind,
			Name:       crd.Name,
			Namespace:  "explicit",
		}
		manifest.KindOf(&manifest.RawObject{APIVersion: dep.APIVersion, Kind: dep.Kind}).Namespaced()
		rs.DependsOn = append(rs.DependsOn, dep)
	}
	var owner manifest.BaseManifest = rs
	if testCaseInput.semanticOnly {
		owner = &manifest.Kustomization{Name: "app", Namespace: "ns"}
	}
	st.AddObject(owner)
	st.UpdateStatus(owner.Named(), store.StatusInfo{Status: store.StatusReady})
	st.RecordEmitted(owner.Named(), &store.Emission{Complete: true}, nil)
	st.SetArtifact(owner.Named(), &store.SourceArtifact{Key: "coexisting-content"})
	missing := depwait.NewMissingPolicy([]string{manifest.KindCustomResourceDefinition})
	if len(testCaseInput.gated)+len(testCaseInput.semantic) != 0 {
		reads := new(store.ReadSet)
		reads.Init(st, owner.Named(), nil)
		reads.GetObject(owner.Named())
		for _, id := range testCaseInput.gated {
			reads.Require(manifest.DependencyRef{NamedResource: id})
		}
		for _, id := range testCaseInput.semantic {
			reads.RequireData(id)
		}
		waiter := depwait.Waiter{Store: reads, Parent: owner.Named(), Missing: missing}
		assert.NoError(t, waiter.Assess(t.Context(), reads, manifest.DrainCascade, depwait.AssessGates))
		reads.Accept(store.AssessmentReconciled)
		assert.Equal(t, reads.Valid(), true)
		reads.Retire()
		for range st.Sweep() {
		}
	}
	assert.Diff(
		t,
		slices.SortedFunc(
			maps.Keys(maps.Collect(st.RequiredInputs(owner.Named()))),
			manifest.NamedResource.Compare,
		),
		testCaseInput.required,
	)
	(&Orchestrator{store: st, cfg: treeConfig{Config: Config{missing: missing}}}).warnMissingCRDs()
	var want []manifest.Warning
	if len(testCaseInput.warned) > 0 {
		want = make([]manifest.Warning, 0, len(testCaseInput.warned))
	}
	for _, crd := range testCaseInput.warned {
		want = append(want, manifest.Warning{
			Resource: crd,
			Subject:  manifest.DiagnosticFor(crd, nil),
			Related:  []manifest.NamedResource{owner.Named()},
			Category: manifest.WarnMissingCRD,
			Count:    1,
			Message: "CRD " + crd.String() + " absent from offline inputs; accepted for " + owner.Named().
				String(),
		})
	}
	assert.Diff(t, st.Warnings(), want)
}

type testWarnMissingCRDsFinalEligibilityAndOrderingCase2Inputs struct {
	crdA  *manifest.NamedResource
	state *string
}

func testWarnMissingCRDsFinalEligibilityAndOrderingCase2(
	t *testing.T,
	testCaseInput testWarnMissingCRDsFinalEligibilityAndOrderingCase2Inputs,
) {
	t.Helper()

	st := store.New()
	rs := &manifest.ResourceSet{
		Name:      "app",
		Namespace: "ns",
		DependsOn: []fluxopv1.Dependency{
			{
				APIVersion: testCaseInput.crdA.Group + "/v1",
				Kind:       testCaseInput.crdA.Kind,
				Name:       testCaseInput.crdA.Name,
				Namespace:  "explicit",
			},
		},
	}
	for _, dep := range rs.DependsOn {
		manifest.KindOf(&manifest.RawObject{APIVersion: dep.APIVersion, Kind: dep.Kind}).Namespaced()
	}
	st.AddObject(rs)
	st.UpdateStatus(rs.Named(), store.StatusInfo{Status: store.StatusReady, Reason: "", Message: ""})
	st.RecordEmitted(rs.Named(), &store.Emission{Complete: true}, nil)
	cfg := treeConfig{AllowMissingKinds: []string{manifest.KindCustomResourceDefinition}, Tree: Tree{}}
	switch *testCaseInput.state {
	case "foreign object":
		st.AddObject(
			&manifest.RawObject{
				APIVersion: "example.test/v1",
				Kind:       testCaseInput.crdA.Kind,
				Name:       testCaseInput.crdA.Name,
			},
		)
	case "foreign status":
		foreign := (*testCaseInput.crdA)
		foreign.Group = "example.test"
		st.UpdateStatus(foreign, store.StatusInfo{Status: store.StatusReady, Reason: "", Message: ""})
	case "object":
		st.AddObject(
			&manifest.RawObject{
				APIVersion: testCaseInput.crdA.Group + "/v1",
				Kind:       testCaseInput.crdA.Kind,
				Name:       testCaseInput.crdA.Name,
			},
		)
	case "disabled":
		cfg.AllowMissingKinds = nil
	default:
		status := store.StatusReady
		if (*testCaseInput.state) == "pending" {
			status = store.StatusPending
		}
		if (*testCaseInput.state) == "failed" {
			status = store.StatusFailed
		}
		st.UpdateStatus((*testCaseInput.crdA), store.StatusInfo{Status: status, Reason: "", Message: ""})
	}
	assert.NoError(t, snapshotSubstitutions(&cfg.Config))
	acceptCRDGatesForTest(t, st, rs, crdAssessmentOptions{missing: cfg.missing, kind: store.AssessmentReconciled})
	(&Orchestrator{store: st, cfg: cfg}).warnMissingCRDs()
	want := 0
	if strings.HasPrefix((*testCaseInput.state), "foreign") {
		want = 1
	}
	assert.Equal(t, len(st.Warnings()), want)
}

type testWarnMissingCRDsFinalEligibilityAndOrderingCase3Inputs struct {
	tc *struct {
		name       string
		declared   []manifest.NamedResource
		inputsFrom []fluxopv1.
				InputProviderReference
		gated    []manifest.NamedResource
		semantic []manifest.NamedResource

		required []manifest.NamedResource

		warned       []manifest.NamedResource
		semanticOnly bool
	}
}

func testWarnMissingCRDsFinalEligibilityAndOrderingCase3(
	t *testing.T,
	testCaseInput testWarnMissingCRDsFinalEligibilityAndOrderingCase3Inputs,
) {
	t.Helper()

	testWarnMissingCRDsFinalEligibilityAndOrderingCase(
		t,
		testCaseInput.tc,
	)
}

type testWarnMissingCRDsFinalEligibilityAndOrderingCase4Inputs struct {
	crdA  *manifest.NamedResource
	state *string
}

func testWarnMissingCRDsFinalEligibilityAndOrderingCase4(
	t *testing.T,
	testCaseInput testWarnMissingCRDsFinalEligibilityAndOrderingCase4Inputs,
) {
	t.Helper()

	testWarnMissingCRDsFinalEligibilityAndOrderingCase2(
		t,
		testWarnMissingCRDsFinalEligibilityAndOrderingCase2Inputs(testCaseInput),
	)
}

type testWarnMissingCRDsFinalEligibilityAndOrderingTailInputs struct {
	o **Orchestrator

	crdA *manifest.
		NamedResource

	crdB *manifest.
		NamedResource

	s **store.
		Store

	ungatedCRD *manifest.
			NamedResource
}
