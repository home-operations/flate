package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	templatePath = 1 << iota
	ownedRelease
	dependentReader
	// EmissionLayouts determines whether Kustomization paths come from a template or declaration.
	EmissionLayouts = dependentReader + 3
)

// GenerateHelmChildren edits a package or a dependent while the chart emitting their prerequisite stays fixed.
func GenerateHelmChildren(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newReleaseRun(seed)
	mode := seed % EmissionLayouts
	if mode > dependentReader {
		if mode == dependentReader+1 {
			r.orderedReleases(false)
		} else {
			r.releaseReadiness(seed)
		}
		r.plan.Schema.Source.Choices = manifesttest.JSON([]any{r.release, r.peer, mode}).Raw
		return r.plan, r.want
	}
	id, child := r.id(), r.peer
	child.Namespace = id.Namespace
	emitted := fluxKustomization(&child, r.source)
	template := emitted.DeepCopy()
	var stderr string
	switch {
	case mode == dependentReader:
		r.release.Spec.Values = nil
	case mode&templatePath != 0:
		template.Spec.Path = valueExpression
		r.release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: emitted.Spec.Path})
	default:
		stderr = persistenceNotice(
			staleValueWarning(origSnapshot, id, providerValue),
			staleValueWarning(currentSnapshot, id, providerValue),
		)
	}
	r.chart.Templates[0].Data = []byte(manifesttest.YAML(template))
	files := r.files()
	entry := path.Join(r.command.Entry, id.Name+".yaml")
	if mode&ownedRelease != 0 {
		parent := Owner{Name: r.source.Name, Namespace: id.Namespace, Path: r.source.Name}
		files[entry] = manifesttest.Manifests(localGitRepository(r.source), fluxKustomization(&parent, r.source))
		files[path.Join(parent.Path, id.Name+".yaml")] = manifesttest.YAML(r.release)
	}
	config := manifesttest.ConfigMap(id.Namespace, child.Name, map[string]string{providerValue: r.value})
	file := child.Name + ".yaml"
	files[path.Join(child.Path, kustFile)] = manifesttest.Resources(file)
	files[path.Join(child.Path, file)] = manifesttest.YAML(config)
	r.command.Target = allTarget
	if mode == dependentReader {
		emitted.Labels = ownerLabels(id)
		r.emittedDependency(tb, files, []map[string]any{modeledObject(emitted), child.ownedDocument(tb, config)})
	} else {
		copyFiles(r.plan.Files, repository, files)
		before := child.ownedDocument(tb, config)
		config.Data[providerValue] = id.Name
		r.edit(path.Join(child.Path, file), manifesttest.YAML(config))
		delta := testutil.UnifiedResource(tb, child.Path, before, child.ownedDocument(tb, config))
		for range 2 {
			r.invoke(
				r.command.diff(comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}, diffVerb),
				&CLIProperty{Stdout: &delta, Stderr: stderr},
			)
		}
	}
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{r.release, template, mode}).Raw
	return r.plan, r.want
}

func (r *releaseRun) emittedDependency(tb testing.TB, files map[string]string, stable []map[string]any) {
	tb.Helper()
	id := r.id()
	reader := Owner{Name: id.Name, Namespace: id.Namespace, Path: r.source.Name}
	declaration := fluxKustomization(&reader, r.source)
	declaration.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: r.peer.Name}}
	declaration.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{substitutionKey: r.value}}
	body := manifesttest.ConfigMap(
		id.Namespace,
		id.Name,
		map[string]string{providerValue: "${" + substitutionKey + "}"},
	)
	file := id.Name + ".yaml"
	files[path.Join(reader.Path, kustFile)] = manifesttest.Resources(file)
	files[path.Join(reader.Path, file)] = manifesttest.YAML(body)
	owner := path.Join(r.command.Entry, r.peer.Name+".yaml")
	files[owner] = manifesttest.YAML(declaration)
	copyFiles(r.plan.Files, repository, files)
	body.Data[providerValue] = r.value
	before := reader.ownedDocument(tb, body)
	r.build(nil, "", &CLIProperty{Documents: append(stable, before)})
	declaration.Spec.PostBuild.Substitute[substitutionKey] = id.Name
	r.edit(owner, manifesttest.YAML(declaration))
	body.Data[providerValue] = id.Name
	after := reader.ownedDocument(tb, body)
	r.build(nil, "", &CLIProperty{Documents: append(stable, after)})
	delta := testutil.UnifiedResource(tb, reader.Path, before, after)
	r.invoke(
		r.command.diff(comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}, diffVerb),
		&CLIProperty{Stdout: &delta},
	)
}

func (r *releaseRun) releaseReadiness(seed uint64) {
	id := r.id()
	size := 1 + seed%uint64(len(r.peer.Name))
	field := r.source.Name
	values := map[string]any{
		providerValue:   r.value,
		chartVersionKey: r.chart.Metadata.Version,
		field:           map[string]uint64{providerValue: size},
	}
	r.release.Spec.Values = manifesttest.JSON(values)
	r.release.Spec.ReleaseName = id.Name
	dependency := r.release.DeepCopy()
	dependency.Name, dependency.Spec.ReleaseName = r.peer.Name, r.peer.Name
	expr := fmt.Sprintf(
		"dep.spec.values.%[1]s == self.spec.values.%[1]s && dep.spec.values[%[2]q].%[3]s == %[4]d && dep.metadata.generation == dep.status.observedGeneration",
		chartVersionKey,
		field,
		providerValue,
		size,
	)
	r.release.Spec.DependsOn = []helmv2.DependencyReference{{Name: dependency.Name, ReadyExpr: expr}}
	template := manifesttest.ConfigMap(
		id.Namespace,
		"{{ .Release.Name }}",
		map[string]string{providerValue: valueExpression, chartVersionKey: "{{ .Values." + chartVersionKey + " }}"},
	)
	r.chart.Templates[0].Data = []byte(manifesttest.YAML(template))
	files := r.files()
	files[path.Join(r.command.Entry, dependency.Name+".yaml")] = manifesttest.YAML(dependency)
	copyFiles(r.plan.Files, repository, files)
	names := []string{id.Name, dependency.Name}
	docs := make([]map[string]any, 0, len(names))
	warnings := make([]string, 0, len(names))
	slices.Sort(names)
	for _, name := range names {
		owner := testutil.HelmReleaseID(id.Namespace, name)
		docs = append(
			docs,
			configMapModel(
				owner,
				name,
				map[string]string{providerValue: r.value, chartVersionKey: r.chart.Metadata.Version},
			),
		)
		warnings = append(warnings, staleValueWarning("", owner, field))
	}
	r.command.Target = allTarget
	r.build(nil, "", &CLIProperty{Documents: docs, Stderr: persistenceNotice(warnings...)})
}

func staleValueWarning(prefix string, owner manifest.NamedResource, field string) string {
	return fmt.Sprintf("[%s] %s%s %s: values not used by the chart\n      %s",
		manifest.WarnStaleValues, prefix, owner.Kind, owner.NamespacedName(), field)
}
