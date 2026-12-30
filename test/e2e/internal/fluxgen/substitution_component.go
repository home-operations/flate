package fluxgen

import (
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	componentDirect = iota
	componentOrdered
	inheritedDirect
	inheritedOrdered
	unknownProvider
	componentRemoved
	componentRestored
	componentRenamed
	componentReverted
	memberRemoved
	memberRestored
	// ComponentReads includes both directions of losing a projected Secret producer.
	ComponentReads
	orderedRemoval
	orderedRestoration
)

// GenerateSecretComponent shares a producer component between unrelated owners with distinct substitutions.
func GenerateSecretComponent(stableReader bool) func(testing.TB, uint64) (*testfixture.Generated, []CLIProperty) {
	return func(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
		tb.Helper()
		mode := seed % ComponentReads
		if stableReader {
			mode = orderedRestoration - seed&1
		}
		m := substitutionGraph(seed)
		m.Ref = kustomizev1.SubstituteReference{Kind: manifest.KindSecret, Name: m.Reader.Name}
		m.Publisher.Namespace = m.Reader.Namespace
		if mode >= componentRemoved {
			m.Absent = Head
		}
		if mode == componentRestored || mode == componentReverted || mode == memberRestored ||
			mode == orderedRestoration {
			m.Absent = Base
		}
		r := newReleaseRun(seed)
		r.command.cache, r.command.Target, r.command.Format = "", allTarget, jsonFormat
		r.plan.Schema.Commits = nil
		r.plan.Schema.Source.Choices = manifesttest.JSON(&m).Raw
		term := manifesttest.ExternalSecret("", m.Reader.Name, "")
		kinds := strings.Join([]string{manifest.KindHelmRelease, manifest.KindConfigMap, term.GetKind()}, ",")
		before := m.componentState(tb, r, mode, Base)
		if mode == unknownProvider {
			copyFiles(r.plan.Files, repository, before.files)
			r.plan.Schema.Case.Setup = nil
			r.build(
				&m.Reader,
				kinds,
				&CLIProperty{
					Documents: before.build.Documents[:1],
					Stderr:    warningNotice(substituteWarning(m.Ref.Kind, m.Ref.Name, "")),
				},
			)
			return r.plan, r.want
		}
		after := m.componentState(tb, r, mode, Head)
		routes := r.snapshotRoutes(before.files, after.files, true)
		if m.Absent != 0 {
			m.missingComponent(tb, &r.cliRun, routes[1], []*substitutionState{&before, &after})
			return r.plan, r.want
		}
		for i, s := range []*substitutionState{&before, &after} {
			r.command.root = []string{baselineToken, repoToken}[i]
			docs := s.build.Documents
			warning := warningNotice(substituteWarning(m.Ref.Kind, m.Ref.Name, ""))
			full := &CLIProperty{Documents: docs[:len(docs)-1], Stderr: warning}
			narrow := &CLIProperty{Documents: docs[:1], Stderr: warning}
			changed := r.build(nil, kinds, full)
			allowSecret(changed)
			allowSecret(r.build(&m.Reader, kinds, narrow))
			inv := r.build(nil, kinds, narrow)
			allowSecret(inv)
			inv.Argv = append(inv.Argv, []string{"--path-orig=" + path.Join(repoToken, m.Entry), routes[1].flag}[i])
		}
		a, b := before.build.Documents, after.build.Documents
		delta := testutil.UnifiedResource(
			tb,
			"",
			a[len(a)-1],
			b[len(b)-1],
		) + "\n" + testutil.UnifiedResource(
			tb,
			m.Reader.Path,
			a[0],
			b[0],
		)
		allowSecret(
			r.invoke(r.command.diff(routes[1], diffVerb), &CLIProperty{Stdout: &delta, Stderr: m.componentWarning()}),
		)
		return r.plan, r.want
	}
}

func allowSecret(inv *testfixture.Invocation) {
	inv.Argv = append(inv.Argv, "--allow-missing-kinds", manifest.KindSecret)
}

func (m *substitution) componentWarning() string {
	return warningNotice(
		substituteWarning(m.Ref.Kind, m.Ref.Name, origSnapshot),
		substituteWarning(m.Ref.Kind, m.Ref.Name, currentSnapshot),
	)
}

func (m *substitution) missingComponent(tb testing.TB, r *cliRun, route comparisonInput, states []*substitutionState) {
	tb.Helper()
	mID := m.Reader.identity()
	other, side, index := sideOrig, sideCurrent, 1
	if m.Absent == Base {
		other, side, index = sideCurrent, sideOrig, 0
	}
	r.command.Target, r.command.Scope = "ks", cliScope{Name: mID.Name, Namespace: mID.Namespace}
	if m.Absent == Head {
		r.build(&m.Reader, "", &CLIProperty{Code: 1, Stderr: m.inputFailure("") + blockedSummary})
		allowSecret(
			r.build(
				&m.Reader,
				"",
				&CLIProperty{
					Documents: states[index].build.Documents[:1],
					Stderr:    warningNotice(substituteWarning(m.Ref.Kind, m.Ref.Name, "")),
				},
			),
		)
	}
	before, after := states[0].build.Documents[0], states[1].build.Documents[0]
	delta := testutil.UnifiedResource(tb, m.Reader.Path, before, after)
	allowSecret(r.invoke(r.command.diff(route, diffVerb), &CLIProperty{Stdout: &delta, Stderr: m.componentWarning()}))
	reason := unavailableReason(m.inputIdentity())
	note := diff.Suppression{
		Parent: diff.Parent{NamedResource: mID, Path: m.Reader.Path},
		Count:  1,
		Side:   sideCurrent,
		Reason: reason,
	}
	if m.Absent == Base {
		note.Side = sideOrig
	}
	stderr := m.inputFailure(
		side+" snapshot: ",
	) + warningNotice(
		substituteWarning(m.Ref.Kind, m.Ref.Name, other+" snapshot: "),
		suppressionMessage(&note),
	) + blockedSummary
	inv := r.invoke(r.command.diff(route, diffVerb), &CLIProperty{Code: 1, Stdout: new(""), Stderr: stderr})
	inv.ProbeExits[index] = 1
}

func (m *substitution) componentState(tb testing.TB, r *releaseRun, mode uint64, side Side) substitutionState {
	tb.Helper()
	files := map[string]string{}
	ns := m.Reader.Namespace
	parent := fluxKustomization(&m.Child, manifest.BootstrapSourceID)
	reader := fluxKustomization(&m.Reader, manifest.BootstrapSourceID)
	publisher := fluxKustomization(&m.Publisher, manifest.BootstrapSourceID)
	publisher.Spec.TargetNamespace, reader.Spec.TargetNamespace = ns, ns
	name := m.Ref.Name
	if mode == inheritedDirect || mode == inheritedOrdered || mode == unknownProvider {
		parent.Spec.TargetNamespace = ns
		parent.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{providerValue: name}}
		name = "${" + providerValue + "}"
		publisher.Namespace = ""
	}
	reader.Spec.PostBuild = manifesttest.SubstituteFrom(m.Ref.Kind, name)
	if mode == componentOrdered || mode == inheritedOrdered || mode >= orderedRemoval ||
		(mode == componentRemoved || mode == componentRestored || mode >= memberRemoved) && side != m.Absent {
		reader.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: publisher.Name}}
	}
	publisher.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{substitutionKey: name}}
	unused := publisher.DeepCopy()
	unused.Name = m.Child.Name + "-" + m.Publisher.Name
	unused.Spec.PostBuild.Substitute[substitutionKey] = unused.Name
	if mode == unknownProvider {
		parent.Spec.PostBuild.SubstituteFrom = []kustomizev1.SubstituteReference{
			{Kind: manifest.KindConfigMap, Name: m.Child.Name, Optional: true},
		}
		publisher.Spec.PostBuild.SubstituteFrom = []kustomizev1.SubstituteReference{
			{Kind: manifest.KindConfigMap, Name: "${" + substitutionKey + "}"},
		}
	}
	sibling := Owner{Name: m.Child.Name + "-" + m.Reader.Name, Namespace: ns, Path: m.Child.Name}
	file := m.Child.Name + ".yaml"
	files[path.Join(m.Entry, file)] = manifesttest.YAML(parent)
	files[path.Join(m.Child.Path, kustFile)] = manifesttest.Resources(file)
	declarations := []runtime.Object{publisher, reader, fluxKustomization(&sibling, manifest.BootstrapSourceID)}
	if mode < memberRemoved && (side != m.Absent || mode == componentRenamed || mode == componentReverted) {
		declarations = append(declarations, unused)
	}
	files[path.Join(m.Child.Path, file)] = manifesttest.Manifests(declarations...)
	files[path.Join(sibling.Path, file)] = manifesttest.YAML(manifesttest.ConfigMap(ns, sibling.Name, nil))
	files[path.Join(sibling.Path, kustFile)] = manifesttest.Resources(file)
	release, app := m.componentImages(r, files, mode, side)
	docs := slices.Concat([]map[string]any{modeledObject(release)}, m.componentProducers(tb, files, mode, side),
		[]map[string]any{configMapModel(sibling.identity(), sibling.Name, nil), modeledObject(app)})
	return substitutionState{files: files, build: CLIProperty{Documents: docs}}
}

func (m *substitution) componentProducers(
	tb testing.TB,
	files map[string]string,
	mode uint64,
	side Side,
) []map[string]any {
	tb.Helper()
	ns, file := m.Reader.Namespace, m.Child.Name+".yaml"
	unused := m.Child.Name + "-" + m.Publisher.Name
	owners := []string{m.Publisher.Name, unused}
	docs := make([]map[string]any, 0, len(owners))
	if side == m.Absent && mode < componentRenamed {
		files[path.Join(m.Publisher.Path, kustFile)] = manifesttest.Resources(file)
		files[path.Join(m.Publisher.Path, file)] = manifesttest.YAML(manifesttest.ConfigMap(ns, m.Publisher.Name, nil))
		return nil
	}
	dir := path.Join(m.Entry+"-"+m.Publisher.Name, m.Publisher.Name)
	relative, err := filepath.Rel(m.Publisher.Path, dir)
	assert.NoError(tb, err)
	k := types.Kustomization{
		APIVersion: types.ComponentVersion,
		Kind:       types.ComponentKind,
		Resources:  []string{file},
	}
	files[path.Join(dir, kustFile)] = manifesttest.YAML(k)
	files[path.Join(m.Publisher.Path, kustFile)] = manifesttest.YAML(
		types.Kustomization{Components: []string{relative}},
	)
	expr := "${" + substitutionKey + "}"
	if side == m.Absent {
		expr += "-" + m.Child.Name
	}
	files[path.Join(dir, file)] = manifesttest.YAML(manifesttest.ExternalSecret("", expr, expr))
	if mode >= memberRemoved {
		if side == m.Absent {
			files[path.Join(dir, file)] = manifesttest.YAML(manifesttest.ConfigMap("", m.Publisher.Name, nil))
		}
		return nil
	}
	for _, owner := range owners {
		target := m.Ref.Name
		if owner == unused {
			target = owner
		}
		input := manifesttest.ExternalSecret(ns, target, target)
		input.SetLabels(ownerLabels(testutil.KustomizationID(ns, owner)))
		input.SetAnnotations(componentOrigin(tb, path.Join(relative, file)))
		docs = append(docs, modeledObject(input))
	}
	return docs
}

func (m *substitution) componentImages(
	r *releaseRun,
	files map[string]string,
	mode uint64,
	side Side,
) (*helmv2.HelmRelease, *appsv1.Deployment) {
	ns, file := m.Reader.Namespace, m.Child.Name+".yaml"
	tag := m.Child.Name
	if side == Head {
		tag = m.Publisher.Name
	}
	if mode == componentRemoved || mode == componentRestored || mode >= memberRemoved {
		tag = m.Child.Name
	}
	release := testutil.HelmRelease(m.Reader.Name, ns, r.release.Spec.Chart.Spec.Chart, manifest.BootstrapSourceID)
	release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: tag})
	files[path.Join(m.Reader.Path, file)] = manifesttest.YAML(release)
	files[path.Join(m.Reader.Path, kustFile)] = manifesttest.Resources(file)
	release.Labels = ownerLabels(m.Reader.identity())
	image := m.Reader.Workload.Image + "-"
	app := deployment(m.Reader.Workload, ns, m.Value)
	app.Spec.Template.Spec.Containers[0].Image = image + valueExpression
	r.chart.Templates[0].Data = []byte(manifesttest.YAML(app))
	writeChart(files, release.Spec.Chart.Spec.Chart, r.chart)
	app.Spec.Template.Spec.Containers[0].Image = image + tag
	app.Labels = ownerLabels(r.id())
	return release, app
}
