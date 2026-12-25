package fluxgen

import (
	"fmt"
	"maps"
	"net/url"
	"path"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/opencontainers/go-digest"
	"helm.sh/helm/v4/pkg/chart/common"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	"helm.sh/helm/v4/pkg/registry"
	corev1 "k8s.io/api/core/v1"
	orasregistry "oras.land/oras-go/v2/registry"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	_ = iota
	registryDigest
	registryAlias
	registryEmission
	registryRepublish
	// RegistryPatchedChain uses dependent packages and a rewritten chart reference.
	RegistryPatchedChain
	heldTag
	heldRange
	heldDigest
	heldInline
	heldOwnVersion
	// RegistryLayouts includes installed and suspended chart references.
	RegistryLayouts
)

// RegistryInterval selects the declaration whose reconcile interval changes.
type RegistryInterval string

// Both intervals leave the generated chart and all workload images unchanged.
const (
	ReleaseInterval RegistryInterval = helmv2.HelmReleaseKind
	OwnerInterval   RegistryInterval = kustomizev1.KustomizationKind
)

// GenerateRegistryRelease pins a chart by tag or digest, or exposes its unresolved bootstrap alias.
func (e RegistryInterval) GenerateRegistryRelease(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newReleaseRun(seed)
	mode := seed % RegistryLayouts
	origin := ChartOrigin{
		Source:    r.source,
		Name:      r.chart.Name(),
		Versions:  []string{r.chart.Metadata.Version},
		PinDigest: mode == registryDigest,
	}
	origin.Source.Kind = sourcev1.OCIRepositoryKind
	switch mode {
	case registryAlias:
		origin.Source.Namespace, origin.Source.Name = system, r.peer.Name
		r.aliasedChart(origin.Source)
	case registryRepublish:
		r.republishRegistry(tb, &origin, seed)
	case RegistryPatchedChain:
		r.patchedSourceChain(tb, &origin, e)
	case registryEmission:
		r.emittedRegistry(tb, &origin)
	case heldTag, heldRange, heldDigest, heldInline, heldOwnVersion:
		r.suspendedChart(tb, &origin, mode)
	default:
		r.inlineRegistry(tb, &origin)
	}
	choices := []any{origin, r.release}
	if mode == RegistryPatchedChain {
		choices = append(choices, e)
	}
	r.plan.Schema.Source.Choices = manifesttest.JSON(choices).Raw
	return r.plan, r.want
}

func (r *releaseRun) suspendedChart(tb testing.TB, origin *ChartOrigin, mode uint64) {
	tb.Helper()
	id := r.id()
	repo := origin.ociRepository()
	ref := repo.Spec.Reference
	refSource := origin.Source
	refSource.Namespace = ""
	if mode == heldOwnVersion {
		refSource.Kind = sourcev1.HelmRepositoryKind
	}
	r.release = testutil.HelmRelease(id.Name, id.Namespace, origin.Name, refSource)
	r.release.Spec.Suspend = true
	source := origin.Source
	version := ref.Tag
	chart := ""
	switch mode {
	case heldDigest, heldRange:
		ref.SemVer = ">=" + ref.Tag
		version = ref.SemVer
		if mode == heldDigest {
			ref.Digest = digest.FromString(r.value).String()
			version = ref.Digest
		}
	case heldInline:
		r.release.Spec.ChartRef = nil
		r.release.Spec.Chart = &helmv2.HelmChartTemplate{
			Kind: source.Kind,
			Spec: helmv2.HelmChartTemplateSpec{OCIRepositorySpec: repo.Spec},
		}
		source.Name = id.Namespace + "-" + id.Name
	case heldOwnVersion:
		version = ref.Tag + "-" + r.value
		r.release.Spec.Chart.Spec.Version = version
		chart = origin.Name
		source.Name = id.Namespace + "-" + id.Name
		source.Kind = sourcev1.HelmChartKind
	}
	repo.Spec.Suspend = true
	r.plan.Files[path.Join(repository, r.command.Entry, id.Name+".yaml")] = manifesttest.Manifests(r.release, repo)
	row := chartInventory(id, source, chart, version)
	row["releaseName"], row["suspend"] = id.Name, true
	want := &CLIProperty{Stdout: jsonOutput(tb, []map[string]any{row})}
	cmd := r.command
	cmd.Format = jsonFormat
	for _, cmd.Target = range []string{r.command.Target, allTarget, ""} {
		r.invoke(cmd.get(), want)
	}
}

func (r *releaseRun) patchedSourceChain(tb testing.TB, origin *ChartOrigin, edit RegistryInterval) {
	tb.Helper()
	id := r.id()
	reader := Owner{Name: id.Name, Namespace: id.Namespace, Path: id.Name}
	provider := Owner{Name: r.peer.Name, Namespace: id.Namespace, Path: r.peer.Name}
	upstream := Owner{Name: provider.Name + "-" + reader.Name, Namespace: id.Namespace, Path: r.value}
	root := Owner{Name: r.source.Name, Namespace: system, Path: r.source.Name}
	owners := []*Owner{&reader, &provider, &upstream}
	workload := deployment(r.peer.Workload, id.Namespace, r.value)
	workload.Name = "{{ .Release.Name }}"
	r.chart = manifestChart(origin.Name, r.chart.Metadata.Version,
		manifesttest.ConfigMap("", workload.Name+"-settings", map[string]string{substitutionKey: r.value}), workload)
	ref := orasregistry.Reference{Registry: origin.host(), Repository: origin.Name, Reference: r.chart.Metadata.Version}
	origin.Digest = serveRegistry(tb, r.plan, ref, r.chart).Digest.String()
	files := map[string]string{
		path.Join(r.command.Entry, root.Name+".yaml"): manifesttest.YAML(
			fluxKustomization(&root, manifest.BootstrapSourceID),
		),
	}
	source := origin.ociRepository()
	source.Spec.LayerSelector = &sourcev1.OCILayerSelector{
		MediaType: registry.ChartLayerMediaType, Operation: sourcev1.OCILayerCopy,
	}
	entries := make([]string, len(owners))
	edits := map[string]string{}
	for i, owner := range owners {
		ks := fluxKustomization(owner, manifest.BootstrapSourceID)
		ks.Spec.Wait, ks.Spec.TargetNamespace = true, id.Namespace
		if owner != &upstream {
			ks.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: owners[i+1].Name}}
		} else {
			ks.Spec.Patches = []fluxpatch.Patch{{
				Target: &fluxpatch.Selector{Kind: id.Kind},
				Patch:  manifesttest.YAML([]fluxpatch.JSON6902{replaceOperation("/spec/chartRef/name", upstream.Name)}),
			}}
			source.Name = upstream.Name
		}
		hr := testutil.HelmRelease(owner.Name, id.Namespace, "", origin.Source)
		body := manifesttest.YAML(hr)
		member := path.Join(owner.Path, owner.Name+".yaml")
		files[member] = body
		if owner == &reader {
			r.release = hr
			ks.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, substitutionName(&provider))
			r.edit(member, body+"# "+r.value+"\n")
			edits[member] = body
		} else {
			files[path.Join(owner.Path, origin.Source.Kind+".yaml")] = manifesttest.YAML(source)
		}
		entries[i] = owner.Name + ".yaml"
		file := path.Join(root.Path, entries[i])
		files[file] = manifesttest.YAML(ks)
		if owner == &provider {
			if edit == OwnerInterval {
				ks.Spec.Interval.Duration *= 2
				edits[file] = manifesttest.YAML(ks)
			} else {
				hr.Spec.Interval.Duration *= 2
				edits[member] = manifesttest.YAML(hr)
			}
		}
	}
	files[path.Join(root.Path, kustFile)] = manifesttest.Resources(entries...)
	copyFiles(r.plan.Files, repository, files)
	r.checkSourceChain(tb, owners, origin.Source, edits)
}

func (r *releaseRun) checkSourceChain(
	tb testing.TB,
	owners []*Owner,
	source manifest.NamedResource,
	edits map[string]string,
) {
	tb.Helper()
	id := r.id()
	other := source
	other.Name = owners[2].Name
	roster := fmt.Sprintf("\n%s  ‒  %-*s  %s  unchanged\n%s\n  ✓ 5 passed · 1 skipped   <DUR>\n",
		passedRows(owners[0].identity(), owners[1].identity(), owners[2].identity()),
		len(manifest.KindKustomization), id.Kind, id.NamespacedName(), passedRows(source, other))
	r.command.cache, r.command.Target = "", allTarget
	inv := r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: &roster})
	inv.Argv = append(inv.Argv, baseFlag+"=HEAD")
	r.editFiles(nil, edits)
	r.command.Target, r.command.Format = imagesTarget, jsonFormat
	r.invoke(r.command.get(), &CLIProperty{Stdout: jsonOutput(tb, []string{r.peer.Workload.Image})})
	r.invoke(r.command.diff(baseRoute(), jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, []string{})})
	r.configureRegistry()
}

func (r *releaseRun) inlineRegistry(tb testing.TB, origin *ChartOrigin) {
	tb.Helper()
	id := r.id()
	before, after := []byte(r.value), []byte(r.value)
	before[len(before)-1] ^= 1
	cm := manifesttest.ConfigMap(id.Namespace, origin.Name, nil)
	template := manifesttest.Document(cm)
	// A chart expression occupies the base64 wire field until Helm renders it.
	template["binaryData"] = map[string]string{providerValue: valueExpression}
	r.chart.Templates[0].Data = []byte(manifesttest.YAML(template))
	ref := orasregistry.Reference{Registry: origin.host(), Repository: origin.Name, Reference: r.chart.Metadata.Version}
	origin.Digest = serveRegistry(tb, r.plan, ref, r.chart).Digest.String()
	r.release.Spec.Chart = &helmv2.HelmChartTemplate{
		Kind: sourcev1.OCIRepositoryKind,
		Spec: helmv2.HelmChartTemplateSpec{OCIRepositorySpec: origin.ociRepository().Spec},
	}
	file := path.Join(r.command.Entry, id.Name+".yaml")
	r.release.Spec.Values = manifesttest.JSON(map[string][]byte{providerValue: before})
	r.plan.Files[path.Join(repository, file)] = manifesttest.YAML(r.release)
	r.release.Spec.Values = manifesttest.JSON(map[string][]byte{providerValue: after})
	s := &r.plan.Schema
	s.Overlays = []testfixture.Overlay{
		writeOverlay(r.plan.Files, headCommit, nil, map[string]string{file: manifesttest.YAML(r.release)}),
	}
	s.Commits = append(s.Commits, syncCommit(headCommit, baseCommit, headCommit, 1))
	s.Case.Setup = []testfixture.Operation{{Commit: headCommit}}
	r.command.Scope.Name, r.command.cache, r.command.Format = id.Name, "", jsonFormat
	cm.Labels = ownerLabels(id)
	cm.BinaryData = map[string][]byte{providerValue: after}
	r.build(nil, "", &CLIProperty{Documents: []map[string]any{modeledObject(cm)}})
	report := fmt.Sprintf("\n  ✓  %s  %s\n\n  ✓ 1 passed   <DUR>\n", id.Kind, id.NamespacedName())
	r.invoke(r.command.step(testVerb, r.command.Scope), &CLIProperty{Stdout: &report})
	r.binaryEdit(tb, cm, before, after)
	r.configureRegistry()
}

func (r *releaseRun) binaryEdit(tb testing.TB, cm *corev1.ConfigMap, before, after []byte) {
	tb.Helper()
	redacted := func(payload []byte) []byte {
		const width = 16
		summary := fmt.Sprintf(
			"<redacted binary data: %d bytes sha256:%s>",
			len(payload),
			manifest.SHA256Hex(payload)[:width],
		)
		doc := modeledObject(cm)
		doc["binaryData"] = map[string]string{providerValue: summary}
		return manifesttest.JSON(doc).Raw
	}
	change := diff.Change{
		Parent: diff.Parent{NamedResource: r.id()}, APIVersion: corev1.SchemeGroupVersion.String(),
		Kind: manifest.KindConfigMap, Name: cm.Name, Namespace: cm.Namespace, Status: statusChanged,
		Old: redacted(before), New: redacted(after),
	}
	report := diffReport{Changes: []diff.Change{change}, Suppressed: []diff.Suppression{}}
	want := &CLIProperty{Stdout: jsonOutput(tb, report)}
	r.invoke(r.command.diff(baseRoute(), jsonFormat), want)
	scenario := &r.plan.Schema.Case
	scenario.Steps = append(
		scenario.Steps,
		testfixture.Step{ID: baseCommit, Edit: &testfixture.Operation{Commit: baseCommit}},
		overlayStep(headCommit, headCommit),
	)
	r.invoke(r.command.diff(comparisonInput{flag: baseFlag + "=HEAD"}, jsonFormat), want)
}

func (r *releaseRun) aliasedChart(missing manifest.NamedResource) {
	id := r.id()
	r.source = manifest.BootstrapSourceID
	r.plan.Schema.Repositories[0] = fixtureRepository(r.source)
	root := Owner{Name: r.source.Name, Namespace: system, Path: id.Namespace}
	r.command.Entry, r.command.Target = r.source.Name, allTarget
	dir := r.release.Spec.Chart.Spec.Chart
	r.release.Spec.Chart, r.release.Spec.Values = nil, nil
	r.release.Spec.ChartRef = &helmv2.CrossNamespaceSourceReference{
		Kind:      missing.Kind,
		Name:      missing.Name,
		Namespace: missing.Namespace,
	}
	sibling := testutil.HelmRelease(r.peer.Name, id.Namespace, dir, r.source)
	sibling.Spec.Values = manifesttest.JSON(map[string]string{providerValue: r.value})
	releases := []*helmv2.HelmRelease{r.release, sibling}
	owners := []Owner{
		{Name: id.Name, Namespace: id.Namespace, Path: path.Join(root.Path, id.Name, r.source.Name)},
		{Name: sibling.Name, Namespace: id.Namespace, Path: path.Join(root.Path, sibling.Name, r.source.Name)},
	}
	files := map[string]string{}
	docs := releaseOwners(files, r.source, owners, releases)
	delete(files, path.Join(root.Path, kustFile))
	files[path.Join(r.command.Entry, r.source.Name+".yaml")] = manifesttest.Manifests(
		localGitRepository(r.source),
		fluxKustomization(&root, missing),
	)
	writeChart(files, dir, r.chart)
	writeChart(files, id.Name, r.chart)
	copyFiles(r.plan.Files, repository, files)
	want := r.failure("track chart version: invalid artifact revision \"\"")
	for i, release := range releases {
		release.Labels = ownerLabels(owners[i].identity())
		docs = append(docs, modeledObject(release))
		release.Labels = ownerLabels(root.identity())
		docs = append(docs, modeledObject(release))
	}
	docs = append(
		docs,
		configMapModel(
			testutil.HelmReleaseID(id.Namespace, sibling.Name),
			r.chart.Name(),
			map[string]string{providerValue: r.value},
		),
	)
	want.Documents = docs
	r.build(nil, "", want)
}

func (r *releaseRun) emittedRegistry(tb testing.TB, origin *ChartOrigin) {
	tb.Helper()
	id := r.id()
	root := Owner{Name: r.source.Name, Namespace: id.Namespace, Path: r.source.Name}
	publisher := r.peer
	publisher.Namespace = id.Namespace
	publisher.Path = path.Join(root.Path, publisher.Name, id.Name)
	input := encryptedInput(id.Namespace, r.source.Name, r.value, id.Name)
	ks := fluxKustomization(&publisher, manifest.BootstrapSourceID)
	ks.Spec.TargetNamespace = id.Namespace
	ks.Spec.CommonMetadata = &kustomizev1.CommonMetadata{Labels: map[string]string{publisher.Name: id.Name}}
	origin.Source.Name = id.Name
	invalid := url.URL{Scheme: registry.OCIScheme, Host: origin.host()}
	ks.Spec.PostBuild = &kustomizev1.PostBuild{
		Substitute:     map[string]string{providerValue: invalid.String()},
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindSecret, Name: input.GetName()}},
	}
	git := localGitRepository(r.source)
	git.Namespace = ""
	r.release = testutil.HelmRelease(id.Name, "", "", origin.Source)
	file, child := root.Name+".yaml", publisher.Name+".yaml"
	source := origin.ociRepository()
	source.Namespace, source.Spec.URL = "", "${"+providerValue+"}"
	decl := path.Join(publisher.Path, child)
	files := map[string]string{
		path.Join(r.command.Entry, file):    manifesttest.YAML(fluxKustomization(&root, manifest.BootstrapSourceID)),
		path.Join(root.Path, kustFile):      manifesttest.Resources(file),
		path.Join(root.Path, file):          manifesttest.Manifests(ks, input),
		path.Join(publisher.Path, kustFile): manifesttest.Resources(file, child),
		path.Join(publisher.Path, file):     manifesttest.YAML(git),
		decl:                                manifesttest.Manifests(source, r.release),
	}
	copyFiles(r.plan.Files, repository, files)
	change := diff.Change{
		Parent:     diff.Parent{NamedResource: publisher.identity(), Path: publisher.Path},
		APIVersion: sourcev1.GroupVersion.String(),
		Kind:       origin.Source.Kind,
		Name:       id.Name,
		Namespace:  id.Namespace,
		Status:     statusChanged,
	}
	rendered := source.DeepCopy()
	rendered.Namespace, rendered.Spec.URL = id.Namespace, invalid.String()
	rendered.Labels = ownerLabels(publisher.identity())
	maps.Copy(rendered.Labels, ks.Spec.CommonMetadata.Labels)
	change.Old = manifesttest.JSON(modeledObject(rendered)).Raw
	source.Spec.Reference.Tag += "-" + publisher.Name
	rendered.Spec.Reference.Tag = source.Spec.Reference.Tag
	change.New = manifesttest.JSON(modeledObject(rendered)).Raw
	s := &r.plan.Schema
	s.Overlays = []testfixture.Overlay{
		writeOverlay(r.plan.Files, headCommit, nil, map[string]string{decl: manifesttest.Manifests(source, r.release)}),
	}
	s.Commits = append(s.Commits, syncCommit(headCommit, baseCommit, headCommit, 1))
	s.Case.Setup = []testfixture.Operation{{Commit: headCommit}}
	const warningCount = 4
	warnings := make([]string, 0, warningCount)
	_, err := orasregistry.ParseReference(invalid.Host)
	for _, side := range []string{sideOrig, sideCurrent} {
		warnings = append(
			warnings,
			unreadableVariable(manifest.DocIdentity(input.Object), side+" snapshot: "),
			fmt.Sprintf(
				"[%s] %s snapshot: %s %s: oras: %s\n      %s",
				manifest.WarnUnrelatedFailure,
				side,
				origin.Source.Kind,
				origin.Source.NamespacedName(),
				err,
				id,
			),
		)
	}
	report := diffReport{Changes: []diff.Change{change}, Suppressed: []diff.Suppression{}}
	r.command.Target = "ks"
	r.invoke(
		r.command.diff(baseRoute(), jsonFormat),
		&CLIProperty{Stdout: jsonOutput(tb, report), Stderr: persistenceNotice(warnings...)},
	)
	registryCredentials(tb, r.plan, origin.host())
	r.configureRegistry()
}

func (r *releaseRun) republishRegistry(tb testing.TB, origin *ChartOrigin, seed uint64) {
	tb.Helper()
	r.command.cache, r.command.Target, r.command.Format = "", allTarget, jsonFormat
	id := r.id()
	origin.Source.Name = id.Name
	object := deployment(r.peer.Workload, id.Namespace, r.value)
	values := map[string]any{"workload": modeledObject(object)}
	r.chart.Raw = []*common.File{{Name: chartutil.ValuesfileName, Data: []byte(manifesttest.YAML(values))}}
	r.chart.Templates[0].Data = []byte(
		"{{- $_ := set .Values.workload.spec \"replicas\" .Values.replicas -}}\n{{ toYaml .Values.workload }}",
	)
	ref := orasregistry.Reference{Registry: origin.host(), Repository: origin.Name, Reference: r.chart.Metadata.Version}
	origin.Digest = serveRegistry(tb, r.plan, ref, r.chart).Digest.String()
	child := Owner{Name: id.Name, Namespace: id.Namespace, Path: r.value}
	r.release = testutil.HelmRelease(id.Name, id.Namespace, "", origin.Source)
	root := r.peer
	file := r.peer.Name + ".yaml"
	target := path.Join(child.Path, id.Name+".yaml")
	files := map[string]string{
		path.Join(r.command.Entry, file): manifesttest.Manifests(
			localGitRepository(r.source),
			fluxKustomization(&root, r.source),
		),
		path.Join(root.Path, kustFile):  manifesttest.Resources(file),
		path.Join(root.Path, file):      manifesttest.YAML(fluxKustomization(&child, r.source)),
		path.Join(child.Path, kustFile): manifesttest.Resources(file, id.Name+".yaml"),
		path.Join(child.Path, file):     manifesttest.YAML(origin.ociRepository()),
	}
	const scale = 8
	var outputs, decls [2]map[string]any
	for side := range outputs {
		replicas := int32(seed%scale) + 1 + int32(side)
		r.release.Spec.Values = manifesttest.JSON(map[string]int32{replicaField: replicas})
		decls[side] = child.ownedDocument(tb, r.release)
		object.Spec.Replicas = &replicas
		object.Labels = ownerLabels(id)
		outputs[side] = modeledObject(object)
		files[target] = manifesttest.YAML(r.release)
		if side == 0 {
			copyFiles(r.plan.Files, repository, files)
		}
	}
	s := &r.plan.Schema
	s.Overlays = append(
		s.Overlays,
		writeOverlay(r.plan.Files, headCommit, nil, map[string]string{target: files[target]}),
	)
	s.Case.Setup = []testfixture.Operation{{Overlay: headCommit}}
	for _, changed := range []bool{false, true} {
		step := r.build(nil, deploymentKind, &CLIProperty{Stdout: jsonOutput(tb, outputs[1:])})
		allowSecret(step)
		if changed {
			step.Argv = append(step.Argv, baseFlag, "HEAD")
		}
	}
	report := diffReport{Changes: []diff.Change{
		documentChange(&diff.Parent{NamedResource: id}, outputs[0], outputs[1]),
		documentChange(&diff.Parent{NamedResource: child.identity(), Path: child.Path}, decls[0], decls[1]),
	}, Suppressed: []diff.Suppression{}}
	step := r.invoke(
		r.command.diff(comparisonInput{flag: baseFlag + "=HEAD"}, jsonFormat),
		&CLIProperty{Stdout: jsonOutput(tb, report)},
	)
	allowSecret(step)
	r.configureRegistry()
}
