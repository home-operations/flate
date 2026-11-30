package fluxgen

import (
	"fmt"
	"path"
	"strings"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	sourceURL  = "https://example.test/generated.git"
	system     = "flux-system"
	sourceName = "cluster"
	kustFile   = "kustomization.yaml"
)

// Files renders a fresh tree from the recorded choices.
func (s *Spec) Files(side Side) map[string]string {
	files := make(map[string]string)
	edited := side != Base
	value := s.Value
	if edited && s.Edit.Value != "" {
		value = s.Edit.Value
	}

	entry, definitions := s.Entry, s.Entry
	var entryFiles []string
	switch s.Feature { //nolint:exhaustive // Other features use the declaration directory directly.
	case RootKS:
		definitions = "definitions"
		entryFiles = append(entryFiles, "root.yaml")
		root := Owner{Name: "root", Namespace: system, Path: definitions}
		ref := manifest.NamedResource{Kind: "GitRepository", Name: sourceName, Namespace: system}
		files[path.Join(entry, "root.yaml")] = kustomization(&root, ref, "")
	case FluxInstanceRoot:
		entryFiles = append(entryFiles, "instance.yaml")
		files[path.Join(entry, "instance.yaml")] = fmt.Sprintf(`apiVersion: fluxcd.controlplane.io/v1
kind: FluxInstance
metadata: {name: flux, namespace: %s}
spec:
  distribution: {version: 2.6.x}
  sync: {name: %s, kind: GitRepository, url: %s, ref: refs/heads/main, path: ./%s}
`, system, sourceName, sourceURL, entry)
	}
	if s.Feature != FluxInstanceRoot {
		entryFiles = append(entryFiles, "source.yaml")
		files[path.Join(entry, "source.yaml")] = fmt.Sprintf(`apiVersion: source.toolkit.fluxcd.io/v1
kind: GitRepository
metadata: {name: %s, namespace: %s}
spec: {url: %s, ref: {branch: main}}
`, sourceName, system, sourceURL)
	}

	resources := s.writeOwners(files, definitions, value, edited)
	if definitions == entry {
		entryFiles = append(entryFiles, resources...)
	} else {
		files[path.Join(definitions, kustFile)] = kustResources(resources)
	}
	files[path.Join(entry, kustFile)] = kustResources(entryFiles)
	return files
}

func (s *Spec) writeOwners(files map[string]string, dir, value string, edited bool) []string {
	resources := make([]string, 0, len(s.Owners)+1)
	for i := range s.Owners {
		owner := &s.Owners[i]
		filename := owner.Name + ".yaml"
		parent := dir
		if s.Feature == Nested && i == s.Peer {
			parent = s.Owners[s.Subject].Path
		} else {
			resources = append(resources, filename)
		}
		workloads := s.workloads(i, edited)
		files[path.Join(parent, filename)] = s.ownerDeclaration(i, edited, value, workloads[0].Name)
		annotation, input := s.packageInputs(files, i, edited, value)
		packageFiles := make([]string, 0, len(workloads)+len(input.resources))
		for _, item := range workloads {
			files[path.Join(owner.Path, item.File)] = deployment(item, owner.Namespace, annotation)
			packageFiles = append(packageFiles, item.File)
		}
		files[path.Join(owner.Path, kustFile)] = kustResources(append(packageFiles, input.resources...)) + input.config
	}
	if s.Feature == ArtifactFanout {
		resources = append(resources, "artifact.yaml")
		files[path.Join(dir, "artifact.yaml")] = s.artifactGenerator()
	}
	return resources
}

func (s *Spec) workloads(i int, edited bool) []Workload {
	base := s.Owners[i].Workload
	edit := s.Edit
	if i == edit.Owner {
		switch edit.Kind {
		case Add, Remove:
			if edited == (edit.Kind == Add) {
				return []Workload{base, edit.Workload}
			}
		case Rename, EditInput, EditValues:
			if edited && !edit.PatchConsumer {
				return []Workload{edit.Workload}
			}
		case NoOp:
		}
	}
	return []Workload{base}
}

func kustResources(resources []string) string {
	return "apiVersion: kustomize.config.k8s.io/v1beta1\nkind: Kustomization\nresources:\n- " +
		strings.Join(resources, "\n- ") + "\n"
}

func kustomization(owner *Owner, ref manifest.NamedResource, extra string) string {
	spec := fmt.Sprintf("  interval: 10m\n  path: ./%s\n  prune: true\n", owner.Path)
	spec += fmt.Sprintf("  sourceRef: {kind: %s, name: %s, namespace: %s}\n", ref.Kind, ref.Name, ref.Namespace)
	return testutil.KustomizationYAML(owner.Name, owner.Namespace, spec+extra)
}

func deployment(w Workload, namespace, value string) string {
	return fmt.Sprintf(`apiVersion: apps/v1
kind: Deployment
metadata:
  name: %s
  namespace: %s
  annotations: {generated: '%s'}
spec:
  selector: {matchLabels: {app: %s}}
  template:
    metadata: {labels: {app: %s}}
    spec:
      containers: [{name: app, image: %s}]
`, w.Name, namespace, value, w.Name, w.Name, w.Image)
}
