package fluxgen

import (
	"cmp"
	"maps"
	"strings"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	"github.com/opencontainers/go-digest"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

// Publications predicts both full builds from the typed graph before serialization or rendering.
func (s *Spec) Publications() CLIProperty {
	delta := s.workloadChanges()
	delta.Before = append(delta.Before, s.declarations(false)...)
	delta.Documents = append(delta.Documents, s.declarations(true)...)
	return delta
}

func (s *Spec) declarations(head bool) []map[string]any {
	source := repositorySource(s.Seed)
	docs := []map[string]any{modeledObject(localGitRepository(source))}
	var root *Owner
	parents := make(map[int]*Owner)
	for _, edge := range s.Placements {
		switch edge.Feature { //nolint:exhaustive // Only entry and nesting change the owner of declarations.
		case RootKS:
			root = s.definitionRoot()
			docs = append(docs, modeledObject(fluxKustomization(root, source)))
		case FluxInstanceRoot:
			root = &Owner{Name: source.Name, Namespace: source.Namespace, Path: s.Entry}
			instance := s.instance(source)
			git, sync := syncResources(instance, root, source)
			instance.Labels = ownerLabels(root.identity())
			docs = []map[string]any{syncDeclaration(git), syncDeclaration(sync), modeledObject(instance)}
		case Nested:
			parents[edge.Peer] = &s.Owners[edge.Subject]
		}
	}
	for i := range s.Owners {
		ks := s.ownerDeclaration(i, head, s.workloads(i, head)[0].Name)
		if parent := cmp.Or(parents[i], root); parent != nil {
			ks.Labels = ownerLabels(parent.identity())
		}
		docs = append(docs, modeledObject(ks))
	}
	for j, edge := range s.Placements {
		docs = append(docs, s.edgeDeclarations(edge, root, s.placementValue(j, head))...)
	}
	return docs
}

func (s *Spec) edgeDeclarations(edge Placement, root *Owner, value string) []map[string]any {
	subject := &s.Owners[edge.Subject]
	var docs []map[string]any
	emit := func(publisher *Owner, objects ...runtime.Object) {
		for _, obj := range objects {
			if publisher != nil {
				metadata, err := meta.Accessor(obj)
				if err != nil {
					panic(err)
				}
				labels := ownerLabels(publisher.identity())
				maps.Copy(labels, metadata.GetLabels())
				metadata.SetLabels(labels)
			}
			docs = append(docs, modeledObject(obj))
		}
	}
	switch edge.Feature { //nolint:exhaustive // Other edges produce no additional declarations.
	case ArtifactFanout:
		peer := &s.Owners[edge.Peer]
		id := artifactSource(subject)
		generator := artifactGenerator(id, repositorySource(s.Seed), subject.Path+"/", peer.Path+"/")
		emit(root, generator)
		docs = append(docs, publishedArtifact(generator, id, nil, nil))
	case HelmLocal, ValuesFrom:
		emit(subject, s.chartRelease(edge, value))
	case ResourceSetInputs:
		g := edge.Providers
		if g == nil {
			emit(subject, inlineSet(subject, value))
			break
		}
		emit(subject, g.resourceSet(g.Consumer, subject.Namespace), g.resourceSet(g.Audit, subject.Namespace))
		emit(&s.Owners[edge.Peer], g.declarations(subject.Namespace, s.Value, value)...)
	}
	return docs
}

func (s *Spec) workloadChanges() CLIProperty {
	delta := CLIProperty{Before: s.renderedWorkloads("", false, true), Documents: s.renderedWorkloads("", true, true)}
	for _, edge := range s.Placements {
		if edge.Feature != ResourceSetInputs {
			continue
		}
		// ResourceSet output is attributed to the enclosing Kustomization in a diff.
		subject := s.Owners[edge.Subject].identity()
		delta.Parents = make(map[manifest.NamedResource]manifest.NamedResource)
		for _, docs := range [][]map[string]any{delta.Before, delta.Documents} {
			for _, doc := range docs {
				id := manifest.DocIdentity(doc)
				if id.Kind == manifest.KindConfigMap &&
					(id.Name == subject.Name || edge.Providers != nil && strings.HasPrefix(id.Name, edge.Providers.Consumer+"-")) {
					delta.Parents[id] = subject
				}
			}
		}
	}
	return delta
}

func (s *Spec) renderedWorkloads(kind string, head, tracking bool) []map[string]any {
	var docs []map[string]any
	if kind != manifest.KindConfigMap {
		for i := range s.Owners {
			docs = append(docs, s.deployments(i, head)...)
		}
	}
	if kind != deploymentKind {
		for i, edge := range s.Placements {
			docs = append(docs, s.outputMaps(edge, s.placementValue(i, head), tracking)...)
		}
	}
	return docs
}

func (s *Spec) deployments(i int, head bool) []map[string]any {
	owner := s.Owners[i]
	namespace, annotation := owner.Namespace, "literal"
	var patch string
	if head && i == s.Edit.Owner && s.Edit.WorkloadAnnotation != "" {
		annotation = s.Edit.WorkloadAnnotation
	}
	for j, edge := range s.Placements {
		if edge.Feature == Component && head && s.Edit.MissingInput && (i == edge.Subject || i == edge.Peer) {
			return nil
		}
		if edge.Subject != i {
			continue
		}
		switch edge.Feature { //nolint:exhaustive // Remaining edges leave the workload unchanged.
		case NamespaceXform:
			namespace += "-target"
		case SubstituteFromProduced, Substitute:
			annotation = s.placementValue(j, head)
		case Patch:
			patch = s.placementValue(j, head)
		}
	}
	var docs []map[string]any
	for j, workload := range s.workloads(i, head) {
		value := annotation
		if j == 0 && patch != "" {
			value = patch
		}
		if i == s.Edit.Owner && head && s.Edit.PatchConsumer {
			workload.Image = s.Edit.Workload.Image
		}
		output := deployment(workload, namespace, value)
		output.Labels = ownerLabels(owner.identity())
		docs = append(docs, modeledObject(output))
	}
	return docs
}

func (s *Spec) outputMaps(edge Placement, value string, tracking bool) []map[string]any {
	var docs []map[string]any
	subject := s.Owners[edge.Subject]
	switch edge.Feature { //nolint:exhaustive // The remaining edges emit no ConfigMap.
	case SubstituteFromProduced:
		publisher := s.Owners[edge.Peer]
		docs = append(
			docs,
			configMapModel(
				publisher.identity(),
				substitutionName(&subject),
				map[string]string{substitutionKey: value},
			),
		)
	case HelmLocal, ValuesFrom:
		if edge.Feature == ValuesFrom {
			publisher := s.Owners[edge.valuesOwner()]
			input := map[string]string{
				chartutil.ValuesfileName: manifesttest.YAML(map[string]string{providerValue: value}),
			}
			docs = append(docs, configMapModel(publisher.identity(), publisher.Name+"-values", input))
		}
		docs = append(docs, chartOutput(&subject, edge.Chart, value, tracking))
	case Component, Conflict:
		for _, i := range []int{edge.Subject, edge.Peer} {
			if i < 0 || value == "" {
				continue
			}
			id := s.Owners[i].identity()
			name, data := subject.Name+"-component", map[string]string{providerValue: value}
			if edge.Feature == Conflict {
				name, data = subject.Name+"-collision", map[string]string{conflictOwner: id.Name}
			}
			docs = append(docs, configMapModel(id, name, data))
		}
	case ResourceSetInputs:
		if edge.Providers != nil {
			return edge.Providers.Outputs(subject.Namespace, s.Value, value)
		}
		publisher := subject.identity()
		publisher.Group = fluxopv1.GroupOwnerLabelResourceSet
		docs = append(docs, configMapModel(publisher, subject.Name, map[string]string{providerValue: value}))
	}

	return docs
}

func chartOutput(subject *Owner, chart *ChartOrigin, value string, tracking bool) map[string]any {
	helm := manifest.NamedResource{
		Group: manifest.HelmReleaseDomain, Namespace: subject.Namespace, Name: subject.Name,
	}
	output := map[string]string{providerValue: value}
	name := subject.Name + "-chart"
	if chart != nil {
		name = chart.Name
		version := chart.Versions[chart.Selected]
		if tracking && chart.Source.Kind == manifest.KindOCIRepository {
			version += "+" + digest.Digest(chart.Digest).Encoded()[:digestPrefix]
		}
		output[chartVersionKey] = version
	}
	return configMapModel(helm, name, output)
}

func configMapModel(publisher manifest.NamedResource, name string, data map[string]string) map[string]any {
	object := manifesttest.ConfigMap(publisher.Namespace, name, data)
	object.Labels = ownerLabels(publisher)
	return modeledObject(object)
}

func ownerLabels(publisher manifest.NamedResource) map[string]string {
	return map[string]string{
		publisher.Group + "/name":      publisher.Name,
		publisher.Group + "/namespace": publisher.Namespace,
	}
}
