package manifest

import (
	"maps"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
)

// CatalogObject borrows immutable reporting and traversal facts without granting execution authority.
func CatalogObject(obj BaseManifest, id NamedResource) BaseManifest {
	return obj.catalog(id)
}

func (k *Kustomization) catalog(id NamedResource) BaseManifest {
	if k.Named() == id {
		return k
	}
	out := *k
	out.Name, out.Namespace = id.Name, id.Namespace
	return &out
}

func (h *HelmRelease) catalog(id NamedResource) BaseManifest {
	out := &HelmRelease{Name: id.Name, Namespace: id.Namespace, Labels: maps.Clone(h.Labels)}
	out.Suspend, out.TargetNamespace, out.HelmReleaseSpec.ReleaseName = h.Suspend, h.TargetNamespace, h.HelmReleaseSpec.ReleaseName
	out.ChartRef = h.ChartRef
	out.KubeConfig = h.KubeConfig
	if template := h.HelmReleaseSpec.Chart; template != nil {
		out.HelmReleaseSpec.Chart = &helmv2.HelmChartTemplate{Kind: template.Kind}
		out.HelmReleaseSpec.Chart.Spec.Chart, out.HelmReleaseSpec.Chart.Spec.Version = template.Spec.Chart, template.Spec.Version
		out.HelmReleaseSpec.Chart.Spec.SourceRef = template.Spec.SourceRef
		out.HelmReleaseSpec.Chart.Spec.Reference = template.Spec.Reference
	}
	source := out.deriveChartSource()
	out.source = source.declared
	out.Chart = HelmChart{Name: h.Chart.Name, Version: h.Chart.Version, Source: source.declared}
	if source.backing.hasSourceChartPath() {
		out.Chart.Source = source.backing.Source
	}
	return out
}

func (g *GitRepository) catalog(id NamedResource) BaseManifest {
	return &GitRepository{
		Name:              id.Name,
		Namespace:         id.Namespace,
		Labels:            maps.Clone(g.Labels),
		GitRepositorySpec: g.GitRepositorySpec,
	}
}

func (o *OCIRepository) catalog(id NamedResource) BaseManifest {
	out := &OCIRepository{Name: id.Name, Namespace: id.Namespace, Labels: maps.Clone(o.Labels)}
	out.Reference = o.Reference
	return out
}

func (*HelmRepository) catalog(id NamedResource) BaseManifest {
	return &HelmRepository{Name: id.Name, Namespace: id.Namespace}
}

func (h *HelmChartSource) catalog(id NamedResource) BaseManifest {
	out := &HelmChartSource{Name: id.Name, Namespace: id.Namespace, Labels: maps.Clone(h.Labels)}
	out.Chart, out.Version, out.SourceRef = h.Chart, h.Version, h.SourceRef
	return out
}

func (e *ExternalArtifact) catalog(id NamedResource) BaseManifest {
	return &ExternalArtifact{Name: id.Name, Namespace: id.Namespace, Labels: maps.Clone(e.Labels)}
}

func (b *Bucket) catalog(id NamedResource) BaseManifest {
	return &Bucket{Name: id.Name, Namespace: id.Namespace, Labels: maps.Clone(b.Labels)}
}

func (r *ResourceSet) catalog(id NamedResource) BaseManifest {
	return &ResourceSet{Name: id.Name, Namespace: id.Namespace, Labels: maps.Clone(r.Labels), Suspend: r.Suspend}
}

func (p *ResourceSetInputProvider) catalog(id NamedResource) BaseManifest {
	return &ResourceSetInputProvider{Name: id.Name, Namespace: id.Namespace, Labels: maps.Clone(p.Labels)}
}

func (*ConfigMap) catalog(id NamedResource) BaseManifest {
	return &ConfigMap{Name: id.Name, Namespace: id.Namespace}
}

func (*Secret) catalog(id NamedResource) BaseManifest {
	return &Secret{Name: id.Name, Namespace: id.Namespace}
}

func (r *RawObject) catalog(id NamedResource) BaseManifest {
	out := &RawObject{
		Kind:       r.Kind,
		APIVersion: r.APIVersion,
		Name:       id.Name,
		Namespace:  id.Namespace,
		labels:     maps.Clone(r.labels),
	}
	switch {
	case r.isArtifactGenerator():
		decoded := r.artifactGeneratorSpec()
		out.Spec, out.generator = decoded.compact.catalogFields(r.Spec), decoded.compact
	case r.Named().isFluxInstance():
		keys := [...]string{"sync", "distribution", "cluster", "kustomize"}
		out.Spec = make(map[string]any, len(keys))
		for _, key := range keys {
			if value, present := r.Spec[key]; present {
				out.Spec[key] = value
			}
		}
	case r.Kind == "ExternalSecret" && apiGroup(r.APIVersion) == "external-secrets.io":
		out.Spec = map[string]any{"target": r.Spec["target"], "data": r.Spec["data"], "dataFrom": r.Spec["dataFrom"]}
	case r.Kind == "SealedSecret" && apiGroup(r.APIVersion) == "bitnami.com":
		values := (specView{r.Spec}).child("encryptedData").m
		encrypted := make(map[string]any, len(values))
		for key := range values {
			encrypted[key] = nil
		}
		out.Spec = map[string]any{"template": r.Spec["template"], "encryptedData": encrypted}
	}
	return out
}
