package fluxgen

import (
	"fmt"
	"path"

	"github.com/home-operations/flate/pkg/manifest"
)

func (s *Spec) ownerDeclaration(i int, edited bool, value, workloadName string) string {
	owner := &s.Owners[i]
	ref := manifest.NamedResource{Kind: "GitRepository", Name: sourceName, Namespace: system}
	var extra string
	if s.Feature == ArtifactFanout && (i == s.Subject || i == s.Peer) {
		ref = manifest.NamedResource{
			Kind:      "ExternalArtifact",
			Name:      "generated",
			Namespace: s.Owners[s.Subject].Namespace,
		}
		if i == s.Subject && edited && s.Edit.PatchConsumer {
			extra = workloadPatch(workloadName, "/spec/template/spec/containers/0/image", s.Edit.Workload.Image)
		}
	}
	if i == s.Subject {
		switch s.Feature { //nolint:exhaustive // Other features add no fields to this declaration.
		case Patch:
			extra = workloadPatch(workloadName, "/metadata/annotations/generated", value)
		case DependsOn, DependsOnXNS:
			peer := s.Owners[s.Peer]
			extra = fmt.Sprintf("  dependsOn: [{name: %s", peer.Name)
			if s.Feature == DependsOnXNS {
				extra += ", namespace: " + peer.Namespace
			}
			extra += "}]\n"
		case Substitute:
			extra = "  postBuild: {substitute: {VALUE: " + value + "}}\n"
		case SubstituteFromProduced:
			extra = "  postBuild: {substituteFrom: [{kind: ConfigMap, name: settings}]}\n"
		}
	}
	return kustomization(owner, ref, extra)
}

func workloadPatch(name, field, value string) string {
	return fmt.Sprintf(`  patches:
    - target: {kind: Deployment, name: %s}
      patch: |
        - op: replace
          path: %s
          value: '%s'
`, name, field, value)
}

type packageInput struct {
	resources []string
	config    string
}

func (s *Spec) packageInputs(files map[string]string, i int, edited bool, value string) (string, packageInput) {
	owner := &s.Owners[i]
	annotation := "literal"
	if i == s.Edit.Owner && edited && s.Edit.Kind == EditInput {
		annotation = value
	}
	if i == s.Peer {
		switch s.Feature { //nolint:exhaustive // Only these features add resources to the peer package.
		case SubstituteFromProduced:
			files[path.Join(owner.Path, "settings.yaml")] = configMap("settings", owner.Namespace, "VALUE: '"+value+"'")
			return annotation, packageInput{resources: []string{"settings.yaml"}}
		case Conflict:
			return annotation, writeConflict(files, owner)
		}
	}
	if i != s.Subject {
		return annotation, packageInput{}
	}
	switch s.Feature { //nolint:exhaustive // Other features use the ordinary workload package.
	case Nested:
		return annotation, packageInput{resources: []string{s.Owners[s.Peer].Name + ".yaml"}}
	case Component:
		return annotation, writeComponent(files, owner.Namespace, value, edited && s.Edit.MissingInput)
	case NamespaceXform:
		return annotation, packageInput{config: "namespace: transformed\n"}
	case HelmLocal, ValuesFrom:
		return annotation, writeHelmFeature(files, owner, s.Feature, value)
	case Substitute, SubstituteFromProduced:
		return "${VALUE}", packageInput{}
	case ResourceSetInputs:
		files[path.Join(owner.Path, "set.yaml")] = resourceSet(
			"generated", owner.Namespace, "\n    - value: '"+value+"'", "set-output",
		)
		return annotation, packageInput{resources: []string{"set.yaml"}}
	case Conflict:
		return annotation, writeConflict(files, owner)
	}
	return annotation, packageInput{}
}

func writeComponent(files map[string]string, namespace, value string, missing bool) packageInput {
	const dir = "components/shared"
	files[path.Join(dir, kustFile)] = component("resources: [input.yaml]\n")
	if !missing {
		files[path.Join(dir, "input.yaml")] = configMap("component-input", namespace, "value: '"+value+"'")
	}
	return packageInput{config: "components: [../../" + dir + "]\n"}
}

func component(config string) string {
	return "apiVersion: kustomize.config.k8s.io/v1alpha1\nkind: Component\n" + config
}

func configMap(name, namespace, data string) string {
	return fmt.Sprintf(`apiVersion: v1
kind: ConfigMap
metadata: {name: %s, namespace: %s}
data: {%s}
`, name, namespace, data)
}

type localHelm struct {
	name, namespace, interval, release, source string
	chart, template, output, values            string
}

func (h *localHelm) write(files map[string]string) {
	files[h.chart+"/Chart.yaml"] = "apiVersion: v2\nname: " + path.Base(h.chart) + "\nversion: 1.0.0\n"
	files[h.chart+"/templates/"+h.template] = configMap(h.output, h.namespace, "value: {{ .Values.value | quote }}")
	files[h.release] = fmt.Sprintf(`apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata: {name: %s, namespace: %s}
spec:
  interval: %s
  chart:
    spec:
      chart: %s
      sourceRef: {kind: GitRepository, name: %s}
%s`, h.name, h.namespace, h.interval, h.chart, h.source, h.values)
}

func writeHelmFeature(files map[string]string, owner *Owner, feature Feature, value string) packageInput {
	helm := localHelm{
		name: "generated", namespace: owner.Namespace, interval: "10m", release: path.Join(owner.Path, "release.yaml"),
		source: sourceName + ", namespace: " + system, chart: "charts/generated",
		template: "settings.yaml", output: "chart-output", values: "  values: {value: '" + value + "'}\n",
	}
	resources := []string{"release.yaml"}
	if feature == ValuesFrom {
		helm.values = "  valuesFrom: [{kind: ConfigMap, name: chart-values}]\n"
		files[path.Join(owner.Path, "values.yaml")] = configMap(
			"chart-values", owner.Namespace, "values.yaml: 'value: "+value+"'",
		)
		resources = append(resources, "values.yaml")
	}
	helm.write(files)
	return packageInput{resources: resources}
}

func resourceSet(name, namespace, inputs, output string) string {
	return fmt.Sprintf(`apiVersion: fluxcd.controlplane.io/v1
kind: ResourceSet
metadata: {name: %s, namespace: %s}
spec:
  inputs:%s
  resources:
    - apiVersion: v1
      kind: ConfigMap
      metadata: {name: %s, namespace: %s}
      data: {value: '<< inputs.value >>'}
`, name, namespace, inputs, output, namespace)
}

func (s *Spec) artifactGenerator() string {
	subject, peer := s.Owners[s.Subject], s.Owners[s.Peer]
	return fmt.Sprintf(`apiVersion: source.extensions.fluxcd.io/v1beta1
kind: ArtifactGenerator
metadata: {name: generator, namespace: %s}
spec:
  artifacts:
    - name: generated
      copy:
        - {from: '@repo/%s/', to: '@artifact/%s/'}
        - {from: '@repo/%s/', to: '@artifact/%s/'}
  sources:
    - {alias: repo, kind: GitRepository, name: %s, namespace: %s}
`, subject.Namespace, subject.Path, subject.Path, peer.Path, peer.Path, sourceName, system)
}

func writeConflict(files map[string]string, owner *Owner) packageInput {
	files[path.Join(owner.Path, "shared.yaml")] = configMap("shared-output", owner.Namespace, "owner: '"+owner.Name+"'")
	return packageInput{resources: []string{"shared.yaml"}}
}

func (f Feature) addsOwner() bool {
	switch f { //nolint:exhaustive // Only these features add an owner to the generated layout.
	case RootKS, FluxInstanceRoot, HelmLocal, ValuesFrom, ResourceSetInputs:
		return true
	default:
		return false
	}
}
