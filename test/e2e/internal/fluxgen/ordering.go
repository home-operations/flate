package fluxgen

import (
	"fmt"
	"path"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/kio/filters"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	namespaceKind    = "Namespace"
	dependencyPath   = "/spec/dependsOn"
	objectSpecPath   = "/spec"
	objectNamePath   = "/metadata/name"
	objectLabelsPath = "/metadata/labels"
)

const (
	authoredName = iota
	prefixName
	suffixName
	patchedName
	fluxPatchedName
	substitutedName
	suppliedName
	replaceSubstitution
	nameEdits
)

const (
	declaredEdge = iota
	patchedEdge
	selectedEdge
	nestedEdge
	renamedReader
	strategicEdge
	kindEdge
	replacedEdge
	componentEdge
	suspendedReader
	unrelatedReader
	prefixedReader
	labeledReader
	fluxEdge
	expressionReader
	brokenHistory
	readerForms
)

// OrderingLayouts counts release readers, gate publications, and transitive failure.
const OrderingLayouts = readerForms + gateForms + 1

// The reader stays still as its dependency moves. The missing identity must be
// diagnosed on the affected side even if only the producer's package changed.
type orderingRun struct {
	*identityRun

	target, reader manifest.NamedResource
	rename, form   uint64
	configured     bool
	warnings       [2]string
}

// GenerateOrdering moves one target or its reader without editing both sides of an edge.
func GenerateOrdering(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := &orderingRun{
		identityRun: newIdentityRun(seed),
		rename:      seed % nameEdits,
		form:        seed % OrderingLayouts,
		configured:  seed/(OrderingLayouts*nameEdits)%2 == 0,
	}
	r.command.cache, r.command.Target, r.command.Format = "", allTarget, jsonFormat
	r.plan.Schema.Commits = nil
	var before, after map[string]string
	if r.form == OrderingLayouts-1 {
		r.missingChain(tb, seed)
		return r.plan, r.want
	}
	if r.form >= readerForms {
		r.rename, r.form = r.form-readerForms, declaredEdge
		if r.rename == gateSteadyRelative || r.rename == gateSteadyParent {
			r.form = unrelatedReader
		}
		r.source = manifest.BootstrapSourceID
		r.target, r.reader = testutil.KustomizationID(system, r.app.Name+"-"+r.peer.Name), r.app.identity()
		if r.rename == gateDirect || r.rename == gatePatchedReader {
			r.target = r.peer.identity()
		}
		before, after = r.gateSnapshot(tb, Base), r.gateSnapshot(tb, Head)
	} else {
		r.target, r.reader = r.idFor(r.peer.Name), r.idFor(r.app.Name)
		if r.form == prefixedReader {
			r.reader.Name = r.peer.Name + "-" + r.app.Name
		}
		r.release.Namespace = r.target.Namespace
		r.chart.Templates[0].Data = []byte(
			manifesttest.YAML(manifesttest.ConfigMap("", "{{ .Release.Name }}-"+r.peer.Name, nil)),
		)
		before, after = r.orderingSnapshot(tb, Base), r.orderingSnapshot(tb, Head)
	}
	r.plan.Schema.Source.Choices = manifesttest.JSON([]manifest.NamedResource{r.target, r.reader}).Raw
	route := writeComparison(r.plan, Committed, r.command.Entry, func(side Side) map[string]string {
		if side == Base {
			return before
		}
		return after
	})
	r.plan.Schema.Case.Setup = []testfixture.Operation{*route.prepare}
	if r.reader.Kind == manifest.KindKustomization {
		r.checkGate(tb, route, before, after)
		return r.plan, r.want
	}
	r.checkReleaseOrder(tb, route, before, after)
	return r.plan, r.want
}

func (r *orderingRun) checkReleaseOrder(tb testing.TB, route comparisonInput, before, after map[string]string) {
	tb.Helper()
	if r.form == brokenHistory {
		filename := path.Join(r.root.Path, r.peer.Name+".yaml")
		failure := fmt.Sprintf(
			"flate error: compare base ordering outputs: reconcile completed with 1 failure(s):\n  %s (%s): kustomize build ./%s: remove operation does not apply: doc is missing path: \"/metadata/%s/name\": missing value\n",
			r.peer.identity(),
			filename,
			r.peer.Path,
			r.value,
		)
		inv := r.build(
			nil,
			manifest.KindConfigMap,
			&CLIProperty{Code: 1, Stdout: jsonOutput(tb, r.output(r.target.Name).documents), Stderr: failure},
		)
		inv.Argv = append(inv.Argv, route.flag)
		return
	}
	old, next := r.output(r.target.Name), r.output(r.nextName())
	result := r.failureAt("")
	if r.form != expressionReader && r.form != strategicEdge {
		full := next.documents
		if r.form == unrelatedReader {
			cm := manifesttest.ConfigMap(r.reader.Namespace, r.reader.Name, nil)
			cm.Labels = ownerLabels(r.app.identity())
			cm.Labels[providerValue] = r.peer.Name
			full = append([]map[string]any{modeledObject(cm)}, full...)
		}
		result.Stdout = jsonOutput(tb, full)
		r.build(nil, manifest.KindConfigMap, &result)
		if r.rename >= patchedName {
			result.Stdout = jsonOutput(tb, next.documents)
			inv := r.build(nil, manifest.KindConfigMap, &result)
			inv.Argv = append(inv.Argv, route.flag)
		}
	}
	r.orderingDiff(route, old.nativeReport(tb, diff.FormatHuman, next, false), [2]int{0, result.Code})
	r.editFiles(after, before)
	r.orderingDiff(
		comparisonInput{flag: baseFlag + "=HEAD"},
		next.nativeReport(tb, diff.FormatHuman, old, false),
		[2]int{result.Code, 0},
	)
}

func (r *orderingRun) failureAt(prefix string, warning ...string) CLIProperty {
	if r.form == suspendedReader || r.form == unrelatedReader {
		return CLIProperty{Stderr: warningNotice(warning...)}
	}
	row := missingInputRow(prefix, r.target, r.reader.NamespacedName())
	return CLIProperty{Code: 1, Stderr: "\n" + row + warningNotice(warning...) + "\n  ✗ 1 failed · 1 blocked\n"}
}

func (r *orderingRun) orderingDiff(route comparisonInput, delta *string, exits [2]int) {
	side := sideCurrent
	if exits[0] != 0 {
		side = sideOrig
	}
	var warnings []string
	for i, file := range r.warnings {
		if file != "" {
			warnings = append(
				warnings,
				coverageWarning(
					[]string{sideOrig, sideCurrent}[i]+" snapshot: ",
					r.peer.identity(),
					r.source,
					file,
				),
			)
		}
	}
	want := r.failureAt(side+" snapshot: ", warnings...)
	want.Stdout = delta
	cmd := r.command
	step := cmd.diff(route, "")
	gate := r.reader.Kind == manifest.KindKustomization
	skip := manifest.KindHelmRelease
	if gate {
		skip = namespaceKind
	}
	if !gate || r.form != unrelatedReader {
		step.Invoke.Argv = append(
			step.Invoke.Argv,
			"--"+skipKindsFlag,
			strings.Join([]string{manifest.KindKustomization, manifest.KindGitRepository, skip}, ","),
		)
	}
	inv := r.invoke(step, &want)
	inv.ProbeExits = exits
	if want.Code != 0 {
		name, ns := r.reader.Name+"-"+r.peer.Name, r.reader.Namespace
		if gate {
			name, ns = r.reader.Name, r.app.Name
		}
		inv.OutOfScope = []testfixture.OutOfScopeDocument{
			{
				Side:       []string{"base", "head"}[exits[0]],
				APIVersion: corev1.SchemeGroupVersion.String(),
				Kind:       manifest.KindConfigMap,
				Namespace:  ns,
				Name:       name,
				Reason:     "The dependency no longer exists on one side. Its blocked reader withholds the otherwise healthy output on the other side.",
			},
		}
	}
	if r.form == declaredEdge && r.rename == authoredName {
		cmd.Target = "hr"
		if gate {
			cmd.Target = "ks"
		}
		cmd.Scope = cliScope{Namespace: r.reader.Namespace, Name: r.reader.Name}
		want.Stdout = new(string)
		r.invoke(cmd.diff(route, ""), &want).ProbeExits = exits
	}
}

func (r *orderingRun) output(name string) *presentation {
	return &presentation{documents: []map[string]any{configMapModel(r.idFor(name), name+"-"+r.peer.Name, nil)}}
}

func (r *orderingRun) nextName() string {
	switch r.rename {
	case prefixName:
		return r.root.Name + "-" + r.target.Name
	case suffixName:
		return r.target.Name + "-" + r.root.Name
	default:
		return r.root.Name
	}
}

func (r *orderingRun) orderingSnapshot(tb testing.TB, side Side) map[string]string {
	tb.Helper()
	files := map[string]string{}
	writeChart(files, r.release.Spec.Chart.Spec.Chart, r.chart)
	name := r.source.Name + ".yaml"
	files[path.Join(r.root.Path, name)] = manifesttest.YAML(localGitRepository(r.source))
	reader, producer := r.owner(&r.app), r.owner(&r.peer)

	release := r.release.DeepCopy()
	packageSpec := nativeKustomization([]string{name})
	packageSpec.Namespace = r.target.Namespace
	r.produce(side, producer, packageSpec, release)
	if r.rename == patchedName && r.configured && side == Head && r.form != brokenHistory {
		producer.Name += "-" + r.app.Name
	}
	if r.rename == suppliedName && r.form != brokenHistory {
		input := manifesttest.ConfigMap(system, r.root.Name, producer.Spec.PostBuild.Substitute)
		producer.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, input.Name)
		files[path.Join(r.root.Path, name)] = manifesttest.Manifests(localGitRepository(r.source), input)
	}
	files[path.Join(r.peer.Path, kustFile)] = manifesttest.YAML(packageSpec)
	files[path.Join(r.peer.Path, name)] = manifesttest.YAML(release)
	if r.form == expressionReader {
		r.hashedReader(files, name)
	} else {
		r.consume(files, name, reader)
	}
	for _, owner := range []*kustomizev1.Kustomization{reader, producer} {
		file := path.Join(r.root.Path, owner.Name+".yaml")
		if _, exists := files[file]; exists {
			tb.Fatalf("ordering declaration %q would overwrite another role", file)
		}
		files[file] = manifesttest.YAML(owner)
	}
	return files
}

func (r *orderingRun) produce(
	side Side,
	owner *kustomizev1.Kustomization,
	pkg *types.Kustomization,
	hr *helmv2.HelmRelease,
) {
	if r.form == brokenHistory {
		if side == Base {
			pkg.Patches = []types.Patch{
				recipePatch(
					r.target.Kind,
					r.target.Name,
					fluxpatch.JSON6902{Op: "remove", Path: "/metadata/" + r.value + "/name"},
				),
			}
		}
		return
	}
	value := r.target.Name
	if side == Head {
		value = r.nextName()
		switch r.rename {
		case authoredName:
			hr.Name = value
		case prefixName:
			pkg.NamePrefix = r.root.Name + "-"
		case suffixName:
			pkg.NameSuffix = "-" + r.root.Name
		case patchedName:
			pkg.Patches = []types.Patch{
				recipePatch(
					r.target.Kind,
					r.target.Name,
					fluxpatch.JSON6902{Op: patchAdd, Path: objectNamePath, Value: manifesttest.JSON(value)},
				),
			}
		case fluxPatchedName:
			owner.Spec.Patches = []fluxpatch.Patch{
				{
					Target: &fluxpatch.Selector{Kind: r.target.Kind, Name: r.target.Name},
					Patch:  manifesttest.JSONPatch(patchAdd, objectNamePath, value),
				},
			}
		}
	}
	if r.rename >= substitutedName {
		hr.Name = "$" + "{" + providerValue + "}"
		if r.rename == replaceSubstitution {
			hr.Name = "$" + "{" + providerValue + "/" + r.value + "/" + r.target.Name + "}"
			if side == Base {
				value = r.value
			}
		}
		owner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{providerValue: value}}
	}
}

func (r *orderingRun) consume(files map[string]string, name string, owner *kustomizev1.Kustomization) {
	hr := r.release.DeepCopy()
	hr.Name = r.app.Name
	hr.Spec.DependsOn = []helmv2.DependencyReference{{Name: r.target.Name}}
	pkg := nativeKustomization([]string{name})
	pkg.Namespace = r.target.Namespace
	var input runtime.Object = hr
	if r.form == labeledReader || r.form == selectedEdge {
		pkg.Patches = []types.Patch{
			recipePatch(
				r.reader.Kind,
				hr.Name,
				fluxpatch.JSON6902{
					Op:    patchAdd,
					Path:  objectLabelsPath,
					Value: manifesttest.JSON(map[string]string{providerValue: r.app.Name}),
				},
			),
		}
	}

	switch r.form {
	case declaredEdge:
		hr.Namespace = ""
		nested := r.peer.Name
		files[path.Join(r.app.Path, nested, kustFile)] = manifesttest.YAML(pkg)
		name = path.Join(nested, name)
		pkg = nativeKustomization([]string{nested})
	case fluxEdge:
		owner.Spec.Patches = []fluxpatch.Patch{
			{
				Target: &fluxpatch.Selector{Kind: r.reader.Kind, Name: hr.Name},
				Patch:  manifesttest.JSONPatch(patchAdd, dependencyPath, hr.Spec.DependsOn),
			},
		}
		hr.Spec.DependsOn = nil
	case prefixedReader:
		pkg.NamePrefix = r.peer.Name + "-"
	case patchedEdge, selectedEdge, nestedEdge, renamedReader, strategicEdge:
		name = r.patchDependency(files, pkg, hr)
	case kindEdge, unrelatedReader:
		cm := manifesttest.ConfigMap("", r.reader.Name, nil)
		input = cm
		patch := recipePatch(
			manifest.KindConfigMap,
			hr.Name,
			fluxpatch.JSON6902{
				Op:    patchAdd,
				Path:  "/apiVersion",
				Value: manifesttest.JSON(helmv2.GroupVersion.String()),
			},
			fluxpatch.JSON6902{Op: patchAdd, Path: "/kind", Value: manifesttest.JSON(r.reader.Kind)},
			fluxpatch.JSON6902{Op: patchAdd, Path: objectSpecPath, Value: manifesttest.JSON(hr.Spec)},
		)
		if r.form == unrelatedReader {
			cm.Labels = map[string]string{providerValue: r.peer.Name}
			patch.Patch = manifesttest.MergePatch(cm)
		}
		pkg.Patches = []types.Patch{patch}
	case replacedEdge, componentEdge:
		hr.Spec.DependsOn[0].Name = r.root.Name
		local := manifesttest.ConfigMap("", r.peer.Name, map[string]string{providerValue: r.target.Name})
		local.Annotations = map[string]string{filters.LocalConfigAnnotation: flagTrue}
		file := local.Name + ".yaml"
		files[path.Join(r.app.Path, file)] = manifesttest.YAML(local)
		pkg.Resources = append(pkg.Resources, file)
		replacement := types.ReplacementField{
			Source: &types.SourceSelector{
				Kind:      manifest.KindConfigMap,
				Name:      local.Name,
				FieldPath: "data." + providerValue,
			},
			Targets: []*types.TargetSelector{
				{
					Select:     &types.Selector{Kind: r.reader.Kind, Name: hr.Name},
					FieldPaths: []string{"spec.dependsOn.0.name"},
				},
			},
		}
		pkg.Replacements = []types.ReplacementField{replacement}
		if r.form == componentEdge {
			pkg.Components = []string{r.peer.Name}
			files[path.Join(r.app.Path, r.peer.Name, kustFile)] = manifesttest.YAML(
				types.Kustomization{
					Kind: types.ComponentKind, APIVersion: types.ComponentVersion,
					Replacements: pkg.Replacements,
				},
			)
			pkg.Replacements = nil
		}
	case suspendedReader:
		hr.Spec.Suspend = true
	}
	if r.configured {
		r.configureValues(files, pkg, r.app.Path)
	}
	files[path.Join(r.app.Path, name)] = manifesttest.YAML(input)
	files[path.Join(r.app.Path, kustFile)] = manifesttest.YAML(pkg)
}

func (r *orderingRun) hashedReader(files map[string]string, file string) {
	// The producer can be renamed to peer-reader. Keep the helper in the opposite order.
	helper := Owner{Name: r.app.Name + "-" + r.peer.Name, Namespace: system, Path: path.Join(r.value, r.root.Name)}
	files[path.Join(r.root.Path, helper.Name+".yaml")] = manifesttest.YAML(r.owner(&helper))
	for _, app := range []*Owner{&helper, &r.app} {
		hr := r.release.DeepCopy()
		hr.Name = app.Name
		name := app.Name + "-" + r.root.Name
		hr.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: manifest.KindConfigMap, Name: name}}
		if app == &r.app {
			expression := fmt.Sprintf(
				"self.spec.valuesFrom[0].name.startsWith('%s-') && dep.spec.valuesFrom[0].name.startsWith('%s-')",
				name,
				helper.Name+"-"+r.root.Name,
			)
			hr.Spec.DependsOn = []helmv2.DependencyReference{
				{Name: r.target.Name},
				{Name: helper.Name, ReadyExpr: expression},
			}
		}
		def := nativeKustomization([]string{file})
		def.Namespace = hr.Namespace
		r.configureValues(files, def, app.Path)
		def.ConfigMapGenerator = []types.ConfigMapArgs{
			{Name: name, LiteralSources: []string{"values.yaml=" + string(manifesttest.JSON(map[string]string{}).Raw)}},
		}
		files[path.Join(app.Path, kustFile)] = manifesttest.YAML(def)
		files[path.Join(app.Path, file)] = manifesttest.YAML(hr)
	}
}

func (r *orderingRun) patchDependency(
	files map[string]string,
	pkg *types.Kustomization,
	hr *helmv2.HelmRelease,
) string {
	name := pkg.Resources[0]
	if r.form == renamedReader {
		hr.Name = r.root.Name
	}
	patch := recipePatch(
		r.reader.Kind,
		hr.Name,
		fluxpatch.JSON6902{Op: patchAdd, Path: dependencyPath, Value: manifesttest.JSON(hr.Spec.DependsOn)},
	)
	switch r.form {
	case selectedEdge:
		patch.Target = &types.Selector{LabelSelector: providerValue + "=" + r.app.Name}
	case nestedEdge:
		nested := path.Base(r.leaf)
		files[path.Join(r.leaf, kustFile)] = manifesttest.Resources(name)
		pkg.Resources = []string{nested}
		name = path.Join(nested, name)
	case renamedReader:
		patch = recipePatch(
			r.reader.Kind,
			hr.Name,
			fluxpatch.JSON6902{Op: patchAdd, Path: objectNamePath, Value: manifesttest.JSON(r.reader.Name)},
			fluxpatch.JSON6902{Op: patchAdd, Path: dependencyPath, Value: manifesttest.JSON(hr.Spec.DependsOn)},
		)
	case strategicEdge:
		patch.Patch = manifesttest.MergePatch(hr)
		peer := hr.DeepCopy()
		peer.Name = r.peer.Name + "-" + r.app.Name
		file := peer.Name + ".yaml"
		files[path.Join(r.app.Path, file)] = manifesttest.YAML(peer)
		pkg.Resources = append(pkg.Resources, file)
		absent := manifesttest.Document(peer)
		if err := unstructured.SetNestedField(absent, nil, "spec", "dependsOn"); err != nil {
			panic(err)
		}
		pkg.Patches = append(
			pkg.Patches,
			types.Patch{
				Target: &types.Selector{Kind: r.reader.Kind, Name: peer.Name},
				Patch:  manifesttest.YAML(absent),
			},
		)
	}
	hr.Spec.DependsOn = nil

	pkg.Patches = append(pkg.Patches, patch)

	return name
}

func (r *orderingRun) configureValues(files map[string]string, pkg *types.Kustomization, dir string) {
	file := r.value + ".yaml"
	pkg.Configurations = []string{file}
	files[path.Join(dir, file)] = testutil.ValuesReferences(manifest.KindConfigMap)
}
