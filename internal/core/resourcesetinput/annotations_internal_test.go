package resourcesetinput

import (
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestCollectDataOperations_Parse(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, version, kind, copyFrom, checksumFrom string
		wantErr                                     string
		want                                        []ResourceKey
	}{
		{name: "exact empty copy namespace", version: "v1", kind: "ConfigMap", copyFrom: "/source", want: []ResourceKey{
			{Kind: "ConfigMap", Name: "source"},
		}},
		{name: "empty copy name", version: "v1", kind: "Secret", copyFrom: "ns/", want: []ResourceKey{
			{Kind: "Secret", Namespace: "ns"},
		}},
		{name: "native other kind still validates copy", version: "v1", kind: "Namespace", copyFrom: "bad", wantErr: "invalid " + fluxopv1.CopyFromAnnotation},
		{name: "foreign kind ignores copy", version: "other.example/v1", kind: "ConfigMap", copyFrom: "bad"},
		{name: "extra copy segment", version: "v1", kind: "ConfigMap", copyFrom: "ns/na/me", wantErr: "invalid " + fluxopv1.CopyFromAnnotation},
		{name: "checksum needs nonempty parts", checksumFrom: "ConfigMap//source", wantErr: "invalid " + fluxopv1.ChecksumFromAnnotation},
		{name: "unsupported checksum kind", checksumFrom: "configmap/ns/source", wantErr: "unsupported kind"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			annotations := map[string]string{}
			if tc.copyFrom != "" {
				annotations[fluxopv1.CopyFromAnnotation] = tc.copyFrom
			}
			if tc.checksumFrom != "" {
				annotations[fluxopv1.ChecksumFromAnnotation] = tc.checksumFrom
			}
			doc, convertErr := runtime.DefaultUnstructuredConverter.ToUnstructured(
				&metav1.PartialObjectMetadata{APIVersion: tc.version, Kind: tc.kind, Annotations: annotations},
			)
			assert.NoError(t, convertErr)
			operations, err := CollectDataOperations(1, func(int) map[string]any { return doc }, false)
			if tc.wantErr != "" {
				assert.FatalIf(t, err == nil, "expected %q", tc.wantErr)
				assert.Equal(t, strings.Contains(err.Error(), tc.wantErr), true)
				return
			}
			assert.NoError(t, err)
			assert.Diff(t, slices.Collect(operations.External()), tc.want)
		})
	}
}
