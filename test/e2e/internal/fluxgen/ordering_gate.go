package fluxgen

import (
	"path"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes plugin types only here.
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	gateDirect = iota
	gatePrefix
	gateSuffix
	gateNamespace
	gateFluxPatch
	gateNested
	gateReplacement
	gateRelative
	gateMoved
	gateSteadyRelative
	gateSteadyParent
	gatePatchedReader
	gateForms
)

func (r *orderingRun) gateSnapshot(tb testing.TB, side Side) map[string]string {
	tb.Helper()
	file := r.source.Name + ".yaml"
	files := map[string]string{}
	owner := r.gatePackage(tb, files, side, file)
	files[path.Join(r.root.Path, r.peer.Name+".yaml")] = manifesttest.YAML(owner)
	app := r.owner(&r.app)
	app.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: r.target.Name}}
	if r.rename == gatePatchedReader {
		outer := r.owner(&Owner{Name: r.root.Name, Namespace: system, Path: r.leaf})
		patch := recipePatch(
			r.reader.Kind,
			r.reader.Name,
			fluxpatch.JSON6902{Op: patchAdd, Path: dependencyPath, Value: manifesttest.JSON(app.Spec.DependsOn)},
		)
		app.Spec.DependsOn = nil
		files[path.Join(r.leaf, kustFile)] = manifesttest.YAML(
			types.Kustomization{Resources: []string{file}, Patches: []types.Patch{patch}},
		)
		files[path.Join(r.leaf, file)] = manifesttest.YAML(app)
		app = outer
	}
	files[path.Join(r.root.Path, r.app.Name+".yaml")] = manifesttest.YAML(app)
	files[path.Join(r.app.Path, kustFile)] = manifesttest.Resources(file)
	files[path.Join(r.app.Path, file)] = manifesttest.YAML(r.gateOutput(side))
	return files
}

func (r *orderingRun) gateOutput(side Side) *corev1.ConfigMap {
	cm := manifesttest.ConfigMap(r.app.Name, r.reader.Name, nil)
	if side == Head && r.form == unrelatedReader {
		cm.Data = map[string]string{providerValue: r.value}
	}
	return cm
}

func (r *orderingRun) changeGate(
	files map[string]string,
	gate, owner *kustomizev1.Kustomization,
	native *types.Kustomization,
) {
	name := r.root.Name + "-" + r.target.Name
	patch := recipePatch(
		r.target.Kind,
		r.target.Name,
		fluxpatch.JSON6902{Op: patchAdd, Path: objectNamePath, Value: manifesttest.JSON(name)},
	)
	switch r.rename {
	case gatePrefix:
		owner.Spec.NamePrefix = r.root.Name + "-"
	case gateSuffix:
		owner.Spec.NameSuffix = "-" + r.root.Name
	case gateNamespace:
		owner.Spec.TargetNamespace = r.app.Name
	case gateFluxPatch:
		owner.Spec.Patches = []fluxpatch.Patch{
			{Target: &fluxpatch.Selector{Kind: r.target.Kind, Name: r.target.Name}, Patch: patch.Patch},
		}
	case gateNested:
		component := types.Kustomization{
			APIVersion: types.ComponentVersion, Kind: types.ComponentKind,
		}
		owner.Spec.Components = []string{r.app.Name}
		component.Components = []string{r.root.Name}
		dir := path.Join(r.peer.Path, r.app.Name)
		files[path.Join(dir, kustFile)] = manifesttest.YAML(component)
		component.Components = nil
		component.Patches = []types.Patch{patch}
		files[path.Join(dir, r.root.Name, kustFile)] = manifesttest.YAML(component)
	case gateReplacement:
		replacement := &corev1.Namespace{Name: name}
		replacePath := name + ".yaml"
		files[path.Join(r.peer.Path, replacePath)] = manifesttest.YAML(replacement)
		native.Resources = append(native.Resources, replacePath)
		native.Replacements = []types.ReplacementField{{
			Source: &types.SourceSelector{Kind: namespaceKind, Name: name},
			Targets: []*types.TargetSelector{
				{Select: patch.Target, FieldPaths: []string{types.DefaultReplacementFieldPath}},
			},
		}}
	default:
		gate.Name = name
	}
}

func (r *orderingRun) transformGate(files map[string]string, dir string, native *types.Kustomization) {
	native.Transformers = []string{r.app.Name}
	plugin := manifesttest.Builtin(
		r.root.Name,
		&builtins.LabelTransformerPlugin{
			Labels:     map[string]string{providerValue: r.peer.Name},
			FieldSpecs: []types.FieldSpec{{Path: "metadata/labels", CreateIfNotPresent: true}},
		},
	)
	patch := recipePatch(
		plugin.GetKind(),
		plugin.GetName(),
		fluxpatch.JSON6902{Op: patchAdd, Path: "/labels/" + providerValue, Value: manifesttest.JSON(r.app.Name)},
	)
	file := r.peer.Name + ".yaml"
	files[path.Join(dir, r.app.Name, file)] = manifesttest.YAML(plugin)
	files[path.Join(dir, r.app.Name, kustFile)] = manifesttest.YAML(
		types.Kustomization{Resources: []string{file}, Patches: []types.Patch{patch}},
	)
}

func (r *orderingRun) checkGate(tb testing.TB, route comparisonInput, before, after map[string]string) {
	tb.Helper()
	want := r.failureAt("")
	want.Stdout = jsonOutput(tb, []map[string]any{})
	delta := new(string)
	filter := manifest.KindConfigMap
	if r.form == unrelatedReader {
		filter = ""
		r.command.Format = yamlFormat
		doc := func(side Side) *presentation {
			cm := r.gateOutput(side)
			cm.Labels = ownerLabels(r.reader)
			return &presentation{documents: []map[string]any{modeledObject(cm)}}
		}
		current := doc(Head)
		want.Stdout = new(documentStream(tb, current.documents))
		native := doc(Base).nativeReport(tb, diff.FormatHuman, current, false)
		delta = new(strings.Replace(*native, "\n(root level)\n", "\n\n", 1))
	} else {
		r.build(nil, filter, &want)
	}
	if file := r.warnings[1]; file != "" {
		stdout := want.Stdout
		want = r.failureAt("", coverageWarning("", r.peer.identity(), r.source, file))
		want.Stdout = stdout
	}
	inv := r.build(nil, filter, &want)
	inv.Argv = append(inv.Argv, route.flag)
	r.orderingDiff(route, delta, [2]int{0, want.Code})
	if r.rename == gateDirect || r.rename == gatePatchedReader {
		r.editFiles(after, before)
		r.orderingDiff(comparisonInput{flag: baseFlag + "=HEAD"}, delta, [2]int{1, 0})
	}
}

func (r *orderingRun) gatePackage(
	tb testing.TB,
	files map[string]string,
	side Side,
	file string,
) *kustomizev1.Kustomization {
	tb.Helper()
	owner := r.owner(&r.peer)
	dir := r.peer.Path
	if r.rename == gateDirect || r.rename == gatePatchedReader {
		if side == Head {
			owner.Name = r.root.Name + "-" + owner.Name
		}
		files[path.Join(dir, kustFile)] = manifesttest.Resources()
		return owner
	}

	if r.rename == gateSteadyParent || r.rename == gateMoved && side == Head {
		dir = path.Join(r.peer.Path, r.root.Name)
		owner.Spec.Path = "./" + r.app.Path + "/" + relativeTo(tb, r.app.Path, dir)
	}
	gate := r.owner(&Owner{Name: r.target.Name, Namespace: system, Path: r.value})
	gate.Spec.SourceRef.Namespace = system
	files[path.Join(gate.Spec.Path, kustFile)] = manifesttest.Resources()
	native := nativeKustomization([]string{file})
	if side == Head && r.form != unrelatedReader {
		r.changeGate(files, gate, owner, native)
	}
	if r.rename == gateRelative || r.rename == gateSteadyRelative {
		componentPath := r.value + "-" + r.peer.Name
		owner.Spec.Components = []string{relativeTo(tb, dir, componentPath)}
		native.Resources = nil
		files[path.Join(componentPath, kustFile)] = manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion, Kind: types.ComponentKind,
				Resources: []string{file},
			},
		)
		files[path.Join(componentPath, file)] = manifesttest.YAML(gate)
	} else {
		files[path.Join(dir, file)] = manifesttest.YAML(gate)
	}
	if r.rename == gateSteadyRelative || r.rename == gateRelative || r.rename == gateSteadyParent ||
		r.rename == gateMoved && side == Head {
		r.transformGate(files, dir, native)
		r.warnings[side-Base] = path.Join(dir, r.app.Name, kustFile)
	}
	files[path.Join(dir, kustFile)] = manifesttest.YAML(native)

	return owner
}
