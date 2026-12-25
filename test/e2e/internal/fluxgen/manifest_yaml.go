package fluxgen

import (
	"bytes"
	"encoding/json"
	"slices"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func fluxKustomization(owner *Owner, ref manifest.NamedResource) *kustomizev1.Kustomization {
	return &kustomizev1.Kustomization{
		APIVersion: kustomizev1.GroupVersion.String(), Kind: manifest.KindKustomization,
		Name: owner.Name, Namespace: owner.Namespace,
		Spec: kustomizev1.KustomizationSpec{
			Interval: metav1.Duration{Duration: time.Minute},
			Path:     "./" + owner.Path,
			Prune:    true,
			SourceRef: kustomizev1.CrossNamespaceSourceReference{
				Kind:      ref.Kind,
				Name:      ref.Name,
				Namespace: ref.Namespace,
			},
		},
	}
}

func nativeKustomization(resources []string) *types.Kustomization {
	return &types.Kustomization{
		APIVersion: types.KustomizationVersion, Kind: types.KustomizationKind,
		Resources: resources,
	}
}

func modeledObject(object runtime.Object) map[string]any {
	var document map[string]any
	decoder := json.NewDecoder(bytes.NewReader(manifesttest.JSON(object).Raw))
	decoder.UseNumber()
	if err := decoder.Decode(&document); err != nil {
		panic(err)
	}
	pruneNull(document)
	return document
}

func pruneNull(object map[string]any) {
	for key, value := range object {
		switch child := value.(type) {
		case nil:
			delete(object, key)
		case map[string]any:
			pruneNull(child)
		case []any:
			for _, item := range child {
				if nested, ok := item.(map[string]any); ok {
					pruneNull(nested)
				}
			}
		}
	}
}

func sortDocuments(docs []map[string]any) {
	slices.SortStableFunc(
		docs,
		func(a, b map[string]any) int { return manifest.DocIdentity(a).Compare(manifest.DocIdentity(b)) },
	)
}
