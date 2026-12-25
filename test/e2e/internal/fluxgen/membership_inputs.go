package fluxgen

import (
	"encoding/base64"
	"fmt"
	"math/rand/v2"
	"path"
	"strconv"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktypes "k8s.io/apimachinery/pkg/types"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

type substitution struct {
	Reader, Publisher, Child                  Owner
	Entry, Value, Output                      string
	Ref                                       kustomizev1.SubstituteReference
	Feature                                   Feature
	Siblings, Duplicate, Shadowed, Competitor bool
	Encrypted, Supplied, External, Omitted    bool
	Absent                                    Side
	Directory, Explicit                       bool
}

func substitutionGraph(seed uint64) substitution {
	graph := generateComposition(seed).Graph
	edge := graph.Placements[0]
	reader, publisher := graph.Owners[edge.Subject], graph.Owners[edge.Peer]
	var child Owner
	for i, owner := range graph.Owners {
		if i != edge.Subject && i != edge.Peer {
			child = owner
			break
		}
	}
	return substitution{
		Reader:    reader,
		Publisher: publisher,
		Child:     child,
		Entry:     graph.Entry,
		Value:     graph.Value,
		Output:    reader.Workload.Name,
		Ref:       kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: publisher.Name},
		Feature:   Substitute,
	}
}

func chooseSubstitution(seed uint64) substitution {
	const stream = 6
	const (
		indexed = iota
		secret
		encrypted
		declaration
		release
		families
	)
	rng := rand.New(rand.NewPCG(seed, stream)) //nolint:gosec // Seeded test choices.
	m := substitutionGraph(seed)
	random := func() bool { return rng.Uint64()&1 == 0 }
	switch rng.IntN(families) {
	case indexed:
		m.Siblings = random()
		m.Duplicate = random()
		m.Competitor = random()
		m.Shadowed = m.Competitor && random()
	case secret:
		m.Ref.Kind = manifest.KindSecret
		standalone := random()
		switch {
		case standalone:
			m.Siblings = random()
			if random() {
				m.Feature = SubstituteFromProduced
			}
		case random():
			m.External = true
		default:
			m.Absent = Base
			if !random() {
				m.Absent = Head
			}
		}
	case encrypted:
		m.Ref.Kind = manifest.KindSecret
		m.Encrypted = true
		m.Omitted = random()
		m.Supplied = !m.Omitted && random()
	case declaration:
		m.Feature = Nested
		if random() {
			m.Feature = ArtifactFanout
		} else {
			m.Omitted = random()
			m.Directory = !m.Omitted && random()
			m.Explicit = !m.Omitted && random()
			m.Child.Namespace = m.Reader.Namespace
		}
	case release:
		m.Feature = HelmLocal
		m.Publisher.Namespace = m.Child.Namespace
	}
	return m
}

type substitutionState struct {
	files map[string]string
	build CLIProperty
}

func (m *substitution) snapshot(side Side) substitutionState {
	state := substitutionState{files: make(map[string]string)}
	value := m.Value
	if side == Head {
		value = m.Publisher.Name + "-" + value
	}
	if m.Feature == HelmLocal {
		m.release(&state, value)
		return state
	}
	files := state.files
	reader := m.Reader.substitutionReader(files, m.Output, m.Ref)
	if m.Feature == Nested || m.Feature == ArtifactFanout {
		m.editDeclaration(&state, value)
		value = m.Reader.Name
	}
	other := "unused"
	if m.Absent == side || m.Encrypted && m.Omitted {
		state.build.Code = 1
		state.build.Stderr = m.inputFailure("")
	}
	if m.Absent != side {
		if m.Ref.Kind == manifest.KindConfigMap {
			value = m.indexedConfigMaps(files, value)
		} else {
			value = m.secretInput(&state, reader, value)
			if m.Siblings {
				other = value
			}
		}
	}
	files[path.Join(m.Entry, m.Reader.Name+".yaml")] = manifesttest.Manifests(reader)
	if state.build.Code == 0 {
		state.build.Documents = append(state.build.Documents, m.Reader.substitutedOutput(m.Output, value, other))
	}
	if m.Duplicate {
		second := reader.DeepCopy()
		second.Name = m.Child.Name
		files[path.Join(m.Entry, second.Name+".yaml")] = manifesttest.Manifests(second)
		otherReader := m.Reader
		otherReader.Name = second.Name
		state.build.Documents = append(state.build.Documents, otherReader.substitutedOutput(m.Output, value, other))
	}
	return state
}

func (m *substitution) indexedConfigMaps(files map[string]string, value string) string {
	ns, name := m.Reader.Namespace, m.Ref.Name
	dir, file := path.Join(inputsDir, name), name+".yaml"
	var inputs []runtime.Object
	inputs = append(inputs, manifesttest.ConfigMap(ns, name, map[string]string{substitutionKey: value}))
	if m.Siblings {
		inputs = append(
			inputs,
			manifesttest.ConfigMap("", m.Child.Name, map[string]string{substitutionKey: m.Child.Namespace}),
			&corev1.Namespace{Name: ns},
		)
	}
	if m.Competitor {
		alternate := m.Child.Name + ".yaml"
		if (alternate > file) != m.Shadowed {
			alternate, file = file, alternate
		}
		files[path.Join(dir, alternate)] = manifesttest.Manifests(
			manifesttest.ConfigMap(ns, name, map[string]string{substitutionKey: m.Child.Name}),
		)
		if m.Shadowed {
			value = m.Child.Name
		}
	}
	files[path.Join(dir, file)] = manifesttest.Manifests(inputs...)
	return value
}

func encryptedValue(value []byte, scope, name string) string {
	return fmt.Sprintf(
		"ENC[AES256_GCM,data:%s,iv:%s,tag:%s,type:str]",
		base64.StdEncoding.EncodeToString(value),
		base64.StdEncoding.EncodeToString([]byte(scope)),
		base64.StdEncoding.EncodeToString([]byte(name)),
	)
}

func (m *substitution) secretInput(
	s *substitutionState,
	reader *kustomizev1.Kustomization,
	value string,
) string {
	files := s.files
	publisher := &m.Publisher
	ns, name := reader.Namespace, m.Ref.Name
	dir := publisher.Path
	file := name + ".yaml"
	var inputs []runtime.Object
	secret := &corev1.Secret{Name: name, Namespace: ns, StringData: map[string]string{substitutionKey: value}}
	if m.Encrypted && !m.Omitted {
		secret.Namespace = ""
		value = fallbackValue
		if m.Supplied {
			value = m.Child.Name
		} else {
			s.build.Stderr = persistenceNotice(unreadableVariable(m.inputIdentity(), ""))
		}
	}
	if m.Encrypted {
		sealed := encryptedInput(ns, name, secret.StringData[substitutionKey], m.Child.Name)
		sealed.SetNamespace(secret.Namespace)
		inputs = append(inputs, sealed)
	} else {
		inputs = append(inputs, secret)
	}
	if m.Siblings {
		inputs = append(
			inputs,
			&corev1.Secret{Name: m.Child.Name, Namespace: ns, StringData: map[string]string{"OTHER": value}},
		)
		reader.Spec.PostBuild.SubstituteFrom = append(
			reader.Spec.PostBuild.SubstituteFrom,
			kustomizev1.SubstituteReference{Kind: m.Ref.Kind, Name: m.Child.Name},
		)
	}
	if m.External {
		dir = m.Child.Path
		value = fallbackValue
		s.build.Stderr = persistenceNotice(substituteWarning(m.Ref.Kind, m.Ref.Name, ""))
		external := manifesttest.ExternalSecret(ns, m.Child.Name, name)
		files[path.Join(publisher.Path, file)] = manifesttest.Manifests(external)
		external.SetLabels(ownerLabels(publisher.identity()))
		s.build.Documents = append(s.build.Documents, modeledObject(external))
	}
	if m.External || m.Feature == SubstituteFromProduced || m.Omitted {
		files[path.Join(m.Entry, publisher.Name+".yaml")] = manifesttest.Manifests(
			fluxKustomization(publisher, manifest.BootstrapSourceID),
		)
		if m.Omitted {
			m.memberOnly(s)
		} else {
			files[path.Join(publisher.Path, kustFile)] = manifesttest.Resources(file)
		}
	}
	files[path.Join(dir, file)] = manifesttest.Manifests(inputs...)
	return value
}

func (m *substitution) memberOnly(s *substitutionState) {
	owner := &m.Publisher
	member := manifesttest.ConfigMap(
		owner.Namespace,
		owner.Name+"-stable",
		map[string]string{providerValue: owner.Name},
	)
	file := member.Name + ".yaml"
	s.files[path.Join(owner.Path, kustFile)] = manifesttest.Resources(file)
	s.files[path.Join(owner.Path, file)] = manifesttest.Manifests(member)
	s.build.Documents = append(s.build.Documents, configMapModel(owner.identity(), member.Name, member.Data))
}

func (m *substitution) editDeclaration(s *substitutionState, value string) {
	source := manifest.BootstrapSourceID
	publisher, child := &m.Publisher, &m.Child
	files := s.files
	file := child.Name + ".yaml"
	if m.Feature == ArtifactFanout {
		generator := artifactGenerator(artifactSource(publisher), source)
		generator.UID = ktypes.UID(publisher.Name)
		generator.Annotations = map[string]string{watcherv1.ReconcileAnnotation: watcherv1.DisabledValue}
		generator.Spec.Sources[0].Alias = value
		generator.Spec.OutputArtifacts = []watcherv1.OutputArtifact{}
		files[path.Join(m.Reader.Path, file)] = manifesttest.Manifests(generator)
		config := nativeKustomization([]string{m.Output + ".yaml", file})
		config.Namespace = m.Reader.Namespace
		files[path.Join(m.Reader.Path, kustFile)] = manifesttest.YAML(config)
		generator.Labels = ownerLabels(m.Reader.identity())
		s.build.Documents = append(s.build.Documents, modeledObject(generator))
		return
	}
	files[path.Join(m.Entry, publisher.Name+".yaml")] = manifesttest.Manifests(fluxKustomization(publisher, source))
	object := manifesttest.ConfigMap("", child.Workload.Name, map[string]string{providerValue: value})
	files[path.Join(child.Path, file)] = manifesttest.Manifests(object)
	config := nativeKustomization([]string{file})
	config.Namespace = child.Namespace
	files[path.Join(child.Path, kustFile)] = manifesttest.YAML(config)
	declaration := fluxKustomization(child, source)
	if !m.Explicit {
		declaration.Namespace = ""
	}
	if m.Omitted {
		m.memberOnly(s)
		release := testutil.HelmRelease(child.Name, child.Namespace, m.Output, source)
		release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: value})
		files[path.Join(publisher.Path, file)] = manifesttest.Manifests(declaration, release)
		return
	}
	shared := publisher.Name
	files[path.Join(shared, file)] = manifesttest.Manifests(declaration)
	files[path.Join(shared, kustFile)] = manifesttest.YAML(config)
	reference := path.Join("..", "..", shared)
	if !m.Directory {
		reference = path.Join(reference, file)
	}
	config.Resources = []string{reference}
	files[path.Join(publisher.Path, kustFile)] = manifesttest.YAML(config)
	declaration.Namespace = child.Namespace
	declaration.Labels = ownerLabels(publisher.identity())
	s.build.Documents = append(
		s.build.Documents,
		modeledObject(declaration),
		configMapModel(child.identity(), object.Name, object.Data),
	)
}

func (m *substitution) release(s *substitutionState, value string) {
	source := manifest.BootstrapSourceID
	publisher := &m.Publisher
	owner := fluxKustomization(publisher, source)
	owner.Spec.PostBuild = &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{m.Ref}}
	s.files[path.Join(m.Entry, publisher.Name+".yaml")] = manifesttest.Manifests(owner)
	file := m.Reader.Name + ".yaml"
	chart := valueChart(m.Output, m.Reader.Namespace, "1.0."+strconv.Itoa(len(m.Value)), false)
	dir := path.Join(chartutil.ChartsDir, chart.Name())
	writeChart(s.files, dir, chart)
	release := testutil.HelmRelease(m.Reader.Name, m.Reader.Namespace, dir, source)
	release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: "${VALUE}"})
	s.files[path.Join(publisher.Path, file)] = manifesttest.Manifests(release)
	s.files[path.Join(publisher.Path, kustFile)] = manifesttest.Resources(file)
	s.files[m.Ref.Name+".yaml"] = manifesttest.Manifests(
		manifesttest.ConfigMap(publisher.Namespace, m.Ref.Name, map[string]string{substitutionKey: value}),
	)
	release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: value})
	release.Labels = ownerLabels(publisher.identity())
	id := manifest.NamedResource{
		Group:     manifest.HelmReleaseDomain,
		Kind:      manifest.KindHelmRelease,
		Namespace: release.Namespace,
		Name:      release.Name,
	}
	s.build.Documents = []map[string]any{
		modeledObject(release),
		configMapModel(id, m.Output, map[string]string{providerValue: value}),
	}
}

func substituteWarning(kind, name, prefix string) string {
	return fmt.Sprintf(
		"[%s] %ssubstituteFrom %s %q could not be read offline; its variables are unavailable, so their ${VAR} references may remain unsubstituted or resolve to defaults or empty values",
		manifest.WarnUnresolvedSubstitution,
		prefix,
		kind,
		name,
	)
}

func (m *substitution) inputIdentity() manifest.NamedResource {
	return manifest.NamedResource{Kind: m.Ref.Kind, Namespace: m.Reader.Namespace, Name: m.Ref.Name}
}

func (m *substitution) inputFailure(prefix string) string {
	return "\n" + missingInputRow(prefix, m.inputIdentity(), m.Reader.identity().NamespacedName())
}

func (m *substitution) unavailable(tb testing.TB) *CLIProperty {
	tb.Helper()
	reason := unavailableReason(m.inputIdentity())
	note := diff.Suppression{
		Parent: diff.Parent{NamedResource: m.Reader.identity(), Path: m.Reader.Path},
		Count:  1,
		Reason: reason,
		Side:   sideOrig,
	}
	if m.Absent == Head {
		note.Side = sideCurrent
	}
	if m.Absent != 0 {
		return withheld(tb, m.inputFailure(string(note.Side)+" snapshot: "), blockedSummary, note)
	}
	note = failedSnapshots(note.Parent.NamedResource, reason)
	return withheld(
		tb,
		m.inputFailure(origSnapshot)+m.inputFailure(currentSnapshot),
		"\n  ✗ 2 failed · 2 blocked\n",
		note,
	)
}

const blockedSummary = "\n  ✗ 1 failed · 1 blocked\n"

func (m *substitution) invalidVariable(tb testing.TB, run *cliRun, comparison comparisonInput) {
	tb.Helper()
	app := m.Publisher.identity()
	invalid := manifesttest.ConfigMap(
		app.Namespace,
		m.Ref.Name,
		map[string]string{substitutionKey: m.Publisher.Name + "-" + m.Value, m.Child.Name: m.Child.Namespace},
	)
	run.edit(m.Ref.Name+".yaml", manifesttest.Manifests(invalid))
	reason := "invalid substitute variable " + m.Child.Name
	failure := fmt.Sprintf("%s  %s  %s\n", app.Kind, app.NamespacedName(), reason)
	const summary = "\n  ✗ 1 failed\n"
	want := &CLIProperty{Code: 1, Stderr: "\n  ✗  " + failure + persistenceNotice() + summary}
	unscoped := run.command
	unscoped.Scope = cliScope{}
	run.invoke(unscoped.build(), want)
	run.build(nil, "", want)
	hr := manifest.NamedResource{
		Group:     manifest.HelmReleaseDomain,
		Kind:      manifest.KindHelmRelease,
		Namespace: m.Reader.Namespace,
		Name:      m.Reader.Name,
	}
	report := withheld(
		tb,
		"\n  ✗  current snapshot: "+failure,
		summary,
		diff.Suppression{Parent: diff.Parent{NamedResource: hr}, Reason: reason, Side: sideCurrent, Count: 1},
		diff.Suppression{
			Parent: diff.Parent{NamedResource: app, Path: m.Publisher.Path},
			Reason: reason,
			Side:   sideCurrent,
			Count:  1,
		},
	)
	run.invoke(run.command.diff(comparison, jsonFormat), report).ProbeExits = [2]int{0, 1}
}

// GenerateSubstitution follows an edited input through indexing, ownership, and namespace selection.
func GenerateSubstitution(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	m := chooseSubstitution(seed)
	run := newCLIRun(
		generatedRepository(seed, repositorySource(seed)),
		&m,
		&cliChoice{Target: allTarget, Format: jsonFormat, cache: m.Reader.Name},
	)
	before, after := m.snapshot(Base), m.snapshot(Head)
	comparison := directoryComparison(run.plan, ".", before.files, after.files)
	if m.Feature == HelmLocal {
		run.command.Scope.Namespace = m.Reader.Namespace
	}
	for index, s := range []*substitutionState{&before, &after} {
		run.command.root = []string{baselineToken, repoToken}[index]
		if s.build.Code == 1 {
			s.build.Stderr += persistenceNotice() + blockedSummary
		}
		run.build(nil, "", &s.build)
	}
	expected := &CLIProperty{Before: before.build.Documents, Documents: after.build.Documents}
	switch {
	case m.Absent != 0 || m.Encrypted && !m.Supplied && !m.Omitted:
		expected = m.unavailable(tb)
	case m.External:
		expected.Stderr = persistenceNotice(
			substituteWarning(m.Ref.Kind, m.Ref.Name, origSnapshot),
			substituteWarning(m.Ref.Kind, m.Ref.Name, currentSnapshot),
		)
	case m.Duplicate:
		winner := 0
		if m.Child.Name > m.Reader.Name {
			winner = 1
		}
		expected.Before = expected.Before[winner : winner+1]
		expected.Documents = expected.Documents[winner : winner+1]
	}
	step := run.command.diff(comparison, jsonFormat)
	step.Invoke.Argv = append(step.Invoke.Argv, "--strip-attr=unused/"+m.Reader.Name)
	step.Invoke.ProbeExits = [2]int{before.build.Code, after.build.Code}
	run.invoke(step, expected)
	if m.Supplied {
		file := m.Ref.Name + ".yaml"
		run.plan.Schema.Inputs = inputsDir
		secret := &corev1.Secret{
			Name:       m.Ref.Name,
			Namespace:  m.Reader.Namespace,
			StringData: map[string]string{substitutionKey: m.Child.Name},
		}
		run.plan.Files[path.Join(inputsDir, file)] = manifesttest.Manifests(secret)
		for _, item := range run.plan.Schema.Case.Steps {
			item.Invoke.Argv = append(item.Invoke.Argv, supplyFlag, "@@inputs@@/"+file)
		}
	}
	if m.Feature == HelmLocal {
		m.invalidVariable(tb, &run, comparison)
	}
	return run.plan, run.want
}
