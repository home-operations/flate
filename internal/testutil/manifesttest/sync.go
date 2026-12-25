package manifesttest

import (
	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
)

// AddSpec targets one field or subpath in a Flux object's spec.
func AddSpec(field string, value any) fluxpatch.JSON6902 {
	return fluxpatch.JSON6902{Op: "add", Path: "/spec/" + field, Value: JSON(value)}
}

// UpgradePatches sets CRD installation, rollback, remediation and optional chart values.
func UpgradePatches(values map[string]string, retries int) []fluxpatch.JSON6902 {
	edits := []fluxpatch.JSON6902{
		AddSpec("install", helmv2.Install{CRDs: helmv2.CreateReplace}),
		AddSpec("rollback", helmv2.Rollback{CleanupOnFail: true}),
		AddSpec(
			"upgrade",
			helmv2.Upgrade{
				CleanupOnFail: true,
				CRDs:          helmv2.CreateReplace,
				Strategy:      &helmv2.UpgradeStrategy{Name: string(helmv2.ActionStrategyRemediateOnFailure)},
				Remediation:   &helmv2.UpgradeRemediation{RemediateLastFailure: new(true), Retries: retries},
			},
		),
	}
	if len(values) != 0 {
		edits = append(edits, AddSpec("values", values))
	}
	return edits
}

// PatchRelease applies release edits through the Kustomization that owns it.
func PatchRelease(namespace, name string, edits []fluxpatch.JSON6902) []fluxpatch.Patch {
	updates := []fluxpatch.Patch{
		{
			Target: &fluxpatch.Selector{Kind: helmv2.HelmReleaseKind, Name: name, Namespace: namespace},
			Patch:  YAML(edits),
		},
	}
	return []fluxpatch.Patch{
		{
			Target: &fluxpatch.Selector{Kind: kustomizev1.KustomizationKind, Name: name, Namespace: namespace},
			Patch:  JSONPatch("add", "/spec/patches", updates),
		},
	}
}

// PatchSync attaches nested patches to the generated sync and optionally replaces its service account.
func PatchSync(instance *fluxopv1.FluxInstance, account string, workload []fluxpatch.Patch) {
	syncName := instance.Spec.Sync.Name
	patch := []fluxpatch.JSON6902{AddSpec("patches", workload)}
	if account != "" {
		patch = append(
			patch,
			fluxpatch.JSON6902{
				Op:    "replace",
				Path:  "/spec/serviceAccountName",
				Value: JSON(account),
			},
		)
	}
	if syncName == "" {
		syncName = instance.Namespace
	}
	instance.Spec.Kustomize = &fluxopv1.Kustomize{
		Patches: []fluxpatch.Patch{
			{
				Target: &fluxpatch.Selector{
					Kind:      kustomizev1.KustomizationKind,
					Name:      syncName,
					Namespace: instance.Namespace,
				},
				Patch: YAML(patch),
			},
		},
	}
}
