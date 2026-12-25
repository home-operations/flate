package fluxgen

import (
	"fmt"
	"math/rand/v2"
	"path"
	"strconv"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// ConfigMapEdit changes one input while leaving its readers in place.
type ConfigMapEdit string

const (
	fallbackValue  = "fallback"
	activeSentinel = "active"
)

// Edits that remove an input on either side require optional readers.
const (
	AddConfigMap    ConfigMapEdit = "addition"
	DeleteConfigMap ConfigMapEdit = "deletion"
	RenameConfigMap ConfigMapEdit = "file-move"
	MoveConfigMap   ConfigMapEdit = "namespace-move"
	EditConfigMap   ConfigMapEdit = "value-edit"
)

// ConfigMapMembership records the readers, input identity, and side-specific edit for replay.
type ConfigMapMembership struct {
	Version     int           `json:"version"`
	Seed        uint64        `json:"seed"`
	Edit        ConfigMapEdit `json:"edit"`
	Optional    bool          `json:"optional"`
	Nested      bool          `json:"nested"`
	UnderParent bool          `json:"underParent,omitempty"`
	Namespaces  []string      `json:"namespaces"`
	Subject     int           `json:"subject"`
	Consumer    string        `json:"consumer"`
	Input       string        `json:"input"`
	Output      string        `json:"output"`
	Value       string        `json:"value"`
}

type membershipInput struct {
	file      string
	namespace string
	value     string
}

// GenerateConfigMapMembership places the edited input among namespaced readers.
func GenerateConfigMapMembership(edit ConfigMapEdit, optional, nested bool, seed uint64) ConfigMapMembership {
	rng := rand.New(rand.NewPCG(seed, 1)) //nolint:gosec // A fixed stream makes failures replayable.
	tag := strconv.FormatUint(uint64(rng.Uint32()), 36)
	const version, minTenants, maxTenants = 2, 2, 3
	namespaces := make([]string, minTenants+rng.IntN(maxTenants-minTenants+1))
	for i := range namespaces {
		namespaces[i] = fmt.Sprintf("tenant-%s-%d", tag, i)
	}
	return ConfigMapMembership{
		Version: version, Seed: seed, Edit: edit, Optional: optional, Nested: nested,
		Namespaces: namespaces, Subject: rng.IntN(len(namespaces)), Consumer: "reader-" + tag,
		Input: "settings-" + tag, Output: "output-" + tag, Value: "value-" + tag,
	}
}

func (in membershipInput) object(name string) *corev1.ConfigMap {
	return manifesttest.ConfigMap(in.namespace, name, map[string]string{substitutionKey: in.value})
}

func (m *ConfigMapMembership) inputs(side Side) []membershipInput {
	subject := m.Namespaces[m.Subject]
	destination := m.Namespaces[(m.Subject+1)%len(m.Namespaces)]
	p := membershipInput{
		file: path.Join(m.Input, subject, m.Input+".yaml"), namespace: subject, value: m.Value + "-base",
	}
	inputs := make([]membershipInput, 0, len(m.Namespaces))
	for i, namespace := range m.Namespaces {
		if namespace == subject || m.Edit == MoveConfigMap && namespace == destination {
			continue
		}
		inputs = append(inputs, membershipInput{
			file: path.Join(m.Input, namespace, m.Input+".yaml"), namespace: namespace,
			value: m.Value + "-decoy-" + strconv.Itoa(i),
		})
	}
	if m.Edit == AddConfigMap && side == Base || m.Edit == DeleteConfigMap && side == Head {
		return inputs
	}
	if side == Head {
		switch m.Edit {
		case AddConfigMap, EditConfigMap:
			p.value = m.Value + "-head"
		case MoveConfigMap:
			p.namespace = destination
			p.value = m.Value + "-head"
		case RenameConfigMap:
			p.file = path.Join(path.Dir(p.file), m.Input+"-moved.yaml")
		case DeleteConfigMap:
		}
	}
	return append(inputs, p)
}

func (m *ConfigMapMembership) readings(side Side) []map[string]any {
	readings := make(map[string]string, len(m.Namespaces))
	for _, namespace := range m.Namespaces {
		readings[namespace] = fallbackValue
	}
	docs := make([]map[string]any, 0, len(readings))
	for _, input := range m.inputs(side) {
		readings[input.namespace] = input.value
		if m.UnderParent {
			// With every target below its declaration directory, the aggregate includes loose files.
			docs = append(docs, modeledObject(input.object(m.Input)))
		}
	}
	for _, namespace := range m.Namespaces {
		reader := m.reader(namespace)
		docs = append(docs, reader.substitutedOutput(m.Output, readings[namespace], "unused"))
	}
	return docs
}

func (m *ConfigMapMembership) reader(namespace string) Owner {
	return Owner{Name: m.Consumer, Namespace: namespace, Path: path.Join(m.Output, namespace)}
}

func substitutionOutput(name, value, other, sentinel string) *corev1.ConfigMap {
	output := manifesttest.ConfigMap(
		"",
		name,
		map[string]string{providerValue: value, "other": other, "sentinel": sentinel},
	)
	output.UID = "retained"
	output.Annotations = map[string]string{"flate.test/preserved": "exact"}
	return output
}

func (o *Owner) substitutedOutput(name, value, other string) map[string]any {
	output := substitutionOutput(name, value, other, activeSentinel)
	output.Namespace = o.Namespace
	output.Labels = ownerLabels(o.identity())
	return modeledObject(output)
}

func (o *Owner) substitutionReader(
	files map[string]string,
	output string,
	ref kustomizev1.SubstituteReference,
	extra ...string,
) *kustomizev1.Kustomization {
	config := nativeKustomization(append([]string{output + ".yaml"}, extra...))
	config.Namespace = o.Namespace
	files[path.Join(o.Path, kustFile)] = manifesttest.YAML(config)
	files[path.Join(o.Path, config.Resources[0])] = manifesttest.Manifests(
		substitutionOutput(output, "${VALUE:-fallback}", "${OTHER:-unused}", "${SENTINEL}"),
	)
	reader := fluxKustomization(o, manifest.BootstrapSourceID)
	reader.Spec.PostBuild = &kustomizev1.PostBuild{
		Substitute:     map[string]string{"SENTINEL": activeSentinel},
		SubstituteFrom: []kustomizev1.SubstituteReference{ref},
	}
	return reader
}

func (m *ConfigMapMembership) files(side Side) map[string]string {
	files := make(map[string]string)
	for _, namespace := range m.Namespaces {
		reader := m.reader(namespace)
		declaration := path.Join(m.Consumer, namespace+".yaml")
		if m.Nested {
			dir := "children-" + m.Consumer
			if m.UnderParent {
				dir = path.Dir(declaration)
			}
			parent := Owner{Name: "parent-" + m.Consumer, Namespace: namespace, Path: path.Join(dir, namespace)}
			files[declaration] = manifesttest.Manifests(fluxKustomization(&parent, manifest.BootstrapSourceID))
			files[path.Join(parent.Path, kustFile)] = kustResources([]string{reader.Name + ".yaml"})
			declaration = path.Join(parent.Path, reader.Name+".yaml")
		}
		consumer := reader.substitutionReader(
			files,
			m.Output,
			kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: m.Input, Optional: m.Optional},
		)
		files[declaration] = manifesttest.Manifests(consumer)
	}
	for _, input := range m.inputs(side) {
		files[input.file] = manifesttest.Manifests(input.object(m.Input))
	}
	return files
}

// ConfigMapMembershipPlan prepares a baseline and current build followed by a diff for the named comparison mode.
func ConfigMapMembershipPlan(m *ConfigMapMembership, mode Mode) (*testfixture.Generated, []CLIProperty) {
	run := newCLIRun(
		generatedRepository(m.Seed, repositorySource(m.Seed)),
		m,
		&cliChoice{Target: allTarget, Format: jsonFormat},
	)
	plan, c, cmd := run.plan, &run.plan.Schema.Case, &run.command
	schema := &plan.Schema
	var comparison comparisonInput
	if mode == Directories {
		comparison = directoryComparison(plan, ".", m.files(Base), m.files(Head))
		cmd.root = baselineToken
	} else {
		comparison = writeComparison(plan, mode, ".", m.files)
		c.Setup = []testfixture.Operation{{Commit: baseCommit}}
	}
	before, after := m.readings(Base), m.readings(Head)
	run.build(nil, manifest.KindConfigMap, &CLIProperty{Documents: before})
	if comparison.prepare != nil {
		if m.Edit == RenameConfigMap {
			base := m.files(Base)
			changed := changedFiles(base, m.files(Head))
			from, to := changed[0], changed[1]
			if _, ok := base[from]; !ok {
				from, to = to, from
			}
			schema.Overlays[0] = testfixture.Overlay{
				Name: comparison.prepare.Overlay,
				Operations: []testfixture.Operation{{
					Rename: &testfixture.Rename{From: path.Join(repository, from), To: path.Join(repository, to)},
				}},
			}
			delete(plan.Files, path.Join("overlays", comparison.prepare.Overlay, repository, to))
		}
		c.Steps = append(c.Steps, testfixture.Step{ID: "change-input", Edit: comparison.prepare})
	}
	cmd.root = repoToken
	run.build(nil, manifest.KindConfigMap, &CLIProperty{Documents: after})
	step := cmd.diff(comparison, jsonFormat)
	step.Invoke.Argv = append(step.Invoke.Argv, "--strip-attr=unused/"+m.Input)
	run.invoke(step, &CLIProperty{Before: before, Documents: after})
	return plan, run.want
}
