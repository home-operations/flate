package manifest

import (
	"strconv"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestOutputEqual_FieldPolicy(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		kind, field string
		equal       bool
	}{
		{KindKustomization, "interval", true},
		{KindKustomization, "timeout", true},
		{KindKustomization, "retryInterval", true},
		{KindKustomization, "prune", true},
		{KindKustomization, "decryption.provider", false},
		{KindKustomization, "suspend", false},
		{KindKustomization, "futureOutputOption", false},
		{KindKustomization, "postBuild.substitute.IMAGE", false},
		{KindKustomization, "healthChecks.name", true},
		{KindKustomization, "healthChecks.future", false},
		{KindHelmRelease, "interval", true},
		{KindHelmRelease, "install.remediation.retries", true},
		{KindHelmRelease, "install.remediation.future", false},
		{KindHelmRelease, "install.replace", false},
		{KindHelmRelease, "install.disableHooks", false},
		{KindHelmRelease, "install.skipCRDs", false},
		{KindHelmRelease, "install.disableSchemaValidation", false},
		{KindHelmRelease, "suspend", false},
		{KindHelmRelease, "values.image", false},
		{KindHelmRelease, "chart.spec.version", false},
		{KindHelmRelease, "upgrade.remediation.strategy", true},
		{KindHelmRelease, "rollback.force", true},
	} {
		t.Run(tc.kind+"/"+tc.field, func(t *testing.T) {
			t.Parallel()
			var object BaseManifest = &Kustomization{Name: "app", Namespace: "apps"}
			if tc.kind == KindHelmRelease {
				object = &HelmRelease{Name: "app", Namespace: "apps"}
			}
			makeDoc := func(value string) map[string]any {
				doc := map[string]any{}
				assert.NoError(t, unstructured.SetNestedField(doc, value, strings.Split("spec."+tc.field, ".")...))
				return doc
			}
			docs := [2]map[string]any{makeDoc("before"), makeDoc("after")}
			original := [2]map[string]any{DeepCopyMap(docs[0]), DeepCopyMap(docs[1])}
			equal, err := OutputEqual(object, object, docs)
			assert.NoError(t, err)
			assert.Equal(t, equal, tc.equal)
			assert.Diff(t, docs, original)
		})
	}
}

func TestReference_CloneAndContentInput(t *testing.T) {
	t.Parallel()
	owner := &HelmRelease{
		Name:       "app",
		Namespace:  "apps",
		ValuesFrom: []ValuesReference{{Kind: KindConfigMap, Name: "values", ValuesKey: "chosen"}},
	}
	refs := []Reference{}
	for ref := range References(owner, ReferenceRelations) {
		refs = append(refs, ref.Clone())
	}
	assert.Equal(t, len(refs), 1)
	assert.Equal(t, refs[0].Key, "chosen")
	assert.Equal(t, refs[0].NamespaceDefault, true)
	assert.Equal(t, refs[0].ContentInput(), true)
}

func TestOutputEqual_OwnershipLabels(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                string
		labels, annotations map[string]string
		same                bool
	}{
		{name: "owner", labels: map[string]string{FluxKustomizeDomain + "/name": "parent"}, same: true},
		{name: "empty", labels: map[string]string{}, same: true},
		{name: "user label", labels: map[string]string{"app": "other"}},
		{name: "annotation", annotations: map[string]string{"app": "other"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			original := &Kustomization{Name: "app", Namespace: "apps"}
			built := original.Clone()
			built.Labels, built.Annotations = tc.labels, tc.annotations
			assert.Equal(t, Equal(original, built), false)
			equal, err := OutputEqual(original, built, [2]map[string]any{})
			assert.NoError(t, err)
			assert.Equal(t, equal, tc.same)
		})
	}
	for _, changed := range []bool{false, true} {
		t.Run(strconv.FormatBool(changed), func(t *testing.T) {
			t.Parallel()
			object := &OCIRepository{Name: "chart", Namespace: "apps"}
			docs := [2]map[string]any{}
			for side := range docs {
				docs[side] = manifesttest.Document(&sourcev1.OCIRepository{
					Name: object.Name, Namespace: object.Namespace,
					Labels: map[string]string{FluxKustomizeDomain + "/name": strconv.Itoa(side), "app": "same"},
					Spec:   sourcev1.OCIRepositorySpec{URL: "oci://fixture.invalid/chart"},
				})
			}
			if changed {
				docs[1]["spec"].(map[string]any)["futureInput"] = "changed"
			}
			originals := [2]map[string]any{DeepCopyMap(docs[0]), DeepCopyMap(docs[1])}
			equal, err := OutputEqual(object, object, docs)
			assert.NoError(t, err)
			assert.Equal(t, equal, !changed)
			assert.Diff(t, docs, originals)
		})
	}

	t.Run("empty labels", func(t *testing.T) {
		t.Parallel()
		object := &OCIRepository{Name: "chart", Namespace: "apps"}
		left := manifesttest.Document(&sourcev1.OCIRepository{Name: "chart"})
		right := DeepCopyMap(left)
		assert.NoError(t, unstructured.SetNestedStringMap(left, map[string]string{}, "metadata", "labels"))
		docs := [2]map[string]any{left, right}
		equal, err := OutputEqual(object, object, docs)
		assert.NoError(t, err)
		assert.Equal(t, equal, true)
		_, retained := left["metadata"].(map[string]any)["labels"]
		assert.Equal(t, retained, true)
	})
}

func TestOutputEqual_ReleaseEmissionMetadata(t *testing.T) {
	t.Parallel()
	for _, field := range []string{"annotations", "labels", "namespace", "unknown"} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			owner := &HelmRelease{Name: "app", Namespace: "apps"}
			docs := [2]map[string]any{}
			for side := range docs {
				docs[side] = manifesttest.Document(&helmv2.HelmRelease{
					Name: owner.Name, Namespace: owner.Namespace,
					Spec: helmv2.HelmReleaseSpec{Values: manifesttest.JSON(map[string]string{"value": "same"})},
				})
				assert.NoError(t, unstructured.SetNestedField(docs[side], strconv.Itoa(side), "metadata", field))
			}
			equal, err := OutputEqual(owner, owner, docs)
			assert.NoError(t, err)
			assert.Equal(t, equal, field == "annotations" || field == "labels")
		})
	}
}
