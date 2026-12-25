package fluxgen

import (
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

type inputScope struct {
	substitution

	Source manifest.NamedResource
	Tag    string
}

func chooseInputScope(seed uint64) inputScope {
	const (
		loose = iota
		projected
		tagged
		required
		ignored
		layouts
	)
	m := inputScope{substitution: substitutionGraph(seed), Source: repositorySource(seed)}
	m.Reader.Namespace, m.Publisher.Namespace = m.Source.Namespace, m.Source.Namespace
	m.Ref.Optional = true
	m.Absent = Base
	if seed/layouts%2 != 0 {
		m.Absent = Head
	}
	switch seed % layouts {
	case loose:
	case projected, tagged:
		m.Feature = SubstituteFromProduced
		if seed%layouts == tagged {
			m.Tag = m.Child.Name
		}
	case required, ignored:
		m.Ref.Optional = false
		m.Omitted = seed%layouts == ignored
		if m.Omitted {
			m.Source = manifest.BootstrapSourceID
		}
	}
	return m
}

type scopedInputState struct {
	files           map[string]string
	batches         map[manifest.NamedResource][]map[string]any
	workload, input map[string]any
	build           CLIProperty
}

func (s *inputScope) tree(side Side) scopedInputState {
	active := side != s.Absent
	ref := s.Source
	reader := s.Reader
	files := make(map[string]string)
	git := localGitRepository(ref)
	git.Spec.Reference = nil
	consumer := fluxKustomization(&reader, ref)
	consumer.Spec.PostBuild = &kustomizev1.PostBuild{
		Substitute:     map[string]string{"SENTINEL": activeSentinel},
		SubstituteFrom: []kustomizev1.SubstituteReference{s.Ref},
	}
	if !s.Omitted {
		consumer.Spec.SourceRef.Namespace = ""
		files[path.Join(s.Entry, ref.Name+".yaml")] = manifesttest.Manifests(git)
	}
	file := s.Ref.Name + ".yaml"
	data := map[string]string{substitutionKey: s.Value}
	input := manifesttest.ConfigMap(reader.Namespace, s.Ref.Name, data)
	state := scopedInputState{files: files, batches: make(map[manifest.NamedResource][]map[string]any)}
	if s.Feature == SubstituteFromProduced {
		s.projectedInput(&state, consumer, input, active)
	} else if active || s.Omitted {
		files[path.Join(s.Entry, file)] = manifesttest.Manifests(input)
	}
	if s.Omitted {
		ignore := path.Join(s.Entry, ".krmignore")
		files[ignore] = ""
		if !active {
			files[ignore] = file + "\n"
		}
	}
	files[path.Join(s.Entry, reader.Name+".yaml")] = manifesttest.Manifests(consumer)
	workload := manifesttest.ConfigMap(
		reader.Namespace,
		s.Output,
		map[string]string{"sentinel": "${SENTINEL}", providerValue: "${VALUE:-fallback}"},
	)
	if s.Omitted {
		workload.Namespace = s.Child.Namespace
	}
	files[path.Join(reader.Path, kustFile)] = manifesttest.Resources(s.Output + ".yaml")
	files[path.Join(reader.Path, s.Output+".yaml")] = manifesttest.Manifests(workload)
	if !active && !s.Ref.Optional {
		state.build = CLIProperty{Code: 1, Stderr: s.inputFailure("") + persistenceNotice() + blockedSummary}
	} else {
		workload.Data["sentinel"] = activeSentinel
		workload.Data[providerValue] = fallbackValue
		if active {
			workload.Data[providerValue] = s.Value
		}
		workload.Labels = ownerLabels(reader.identity())
		state.workload = modeledObject(workload)
		state.batches[reader.identity()] = []map[string]any{state.workload}
	}
	state.build.Documents = []map[string]any{}
	for _, id := range slices.SortedFunc(maps.Keys(state.batches), manifest.NamedResource.Compare) {
		state.build.Documents = append(state.build.Documents, state.batches[id]...)
	}
	return state
}

func (s *inputScope) projectedInput(
	state *scopedInputState,
	consumer *kustomizev1.Kustomization,
	input *corev1.ConfigMap,
	active bool,
) {
	provider, files, file := s.Publisher, state.files, s.Ref.Name+".yaml"
	consumer.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: provider.Name}}
	origin := fluxKustomization(&provider, s.Source)
	if s.Tag != "" {
		supplier := localGitRepository(s.Source)
		supplier.Name = s.Child.Name
		supplier.Spec.Reference = &sourcev1.GitRepositoryRef{Tag: s.Tag}
		origin.Spec.SourceRef.Name = supplier.Name
		files[path.Join(s.Entry, supplier.Name+".yaml")] = manifesttest.Manifests(supplier)
	} else {
		origin.Spec.TargetNamespace = s.Reader.Namespace
		peer := s.Child
		sibling := consumer.DeepCopy()
		sibling.Spec.DependsOn = nil
		sibling.Name, sibling.Namespace = peer.Name, peer.Namespace
		sibling.Spec.SourceRef.Namespace = s.Source.Namespace
		sibling.Spec.Path = "./" + peer.Path
		files[path.Join(s.Entry, peer.Name+".yaml")] = manifesttest.Manifests(sibling)
		files[path.Join(peer.Path, kustFile)] = manifesttest.Resources(peer.Name + ".yaml")
		files[path.Join(peer.Path, peer.Name+".yaml")] = manifesttest.Manifests(
			manifesttest.ConfigMap(
				peer.Namespace,
				peer.Name,
				map[string]string{providerValue: "${VALUE:-fallback}"},
			),
		)
		state.batches[peer.identity()] = []map[string]any{
			configMapModel(peer.identity(), peer.Name, map[string]string{providerValue: fallbackValue}),
		}
	}
	files[path.Join(s.Entry, provider.Name+".yaml")] = manifesttest.Manifests(origin)
	stable := manifesttest.ConfigMap("", s.Child.Name, map[string]string{providerValue: s.Child.Namespace})
	resources := []string{stable.Name + ".yaml"}
	files[path.Join(provider.Path, resources[0])] = manifesttest.Manifests(stable)
	stable.Namespace = origin.Spec.TargetNamespace
	stable.Labels = ownerLabels(provider.identity())
	docs := []map[string]any{modeledObject(stable)}
	if active {
		files[path.Join(provider.Path, file)] = manifesttest.Manifests(input)
		resources = append(resources, file)
		state.input = configMapModel(provider.identity(), input.Name, input.Data)
		docs = append(docs, state.input)
		slices.SortFunc(
			docs,
			func(a, b map[string]any) int { return manifest.DocIdentity(a).Compare(manifest.DocIdentity(b)) },
		)
	}
	files[path.Join(provider.Path, kustFile)] = manifesttest.Resources(resources...)
	state.batches[provider.identity()] = docs
}

func (s *inputScope) routes(run *cliRun, before, after *scopedInputState) []comparisonInput {
	if s.Tag == "" {
		return run.snapshotRoutes(before.files, after.files, s.Ref.Optional && s.Feature == Substitute)
	}
	checkout := make(map[string]string)
	for file, body := range before.files {
		if !strings.HasPrefix(file, s.Publisher.Path+"/") {
			checkout[file] = body
			delete(before.files, file)
			delete(after.files, file)
		}
	}
	directory := directoryComparison(run.plan, s.Entry, before.files, after.files)
	run.pinDirectories(s.Tag, checkout)
	return []comparisonInput{directory}
}

// GenerateInputScope varies required and optional inputs in the scan, a sibling package, or a tagged source.
func GenerateInputScope(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	scope := chooseInputScope(seed)
	run := newCLIRun(
		generatedRepository(seed, scope.Source),
		&scope,
		&cliChoice{Entry: scope.Entry, Target: allTarget, Format: jsonFormat, cache: scope.Reader.Name},
	)
	before, after := scope.tree(Base), scope.tree(Head)
	routes := scope.routes(&run, &before, &after)
	for side, state := range []*scopedInputState{&before, &after} {
		run.command.root = []string{baselineToken, repoToken}[side]
		state.build.Stdout = jsonOutput(tb, state.build.Documents)
		run.build(nil, "", &state.build)
	}
	report := &CLIProperty{}
	if scope.Ref.Optional {
		body := testutil.UnifiedResource(tb, scope.Reader.Path, before.workload, after.workload)
		if scope.Feature == SubstituteFromProduced {
			projected := testutil.UnifiedResource(tb, scope.Publisher.Path, before.input, after.input)
			parts := []string{body, projected}
			if scope.Reader.identity().Compare(scope.Publisher.identity()) > 0 {
				slices.Reverse(parts)
			}
			body = strings.Join(parts, "\n")
		}
		report.Stdout = &body
	} else {
		report = scope.unavailable(tb)
		report.Stdout = new("")
	}
	for _, route := range routes {
		if scope.Ref.Optional && scope.Feature == Substitute {
			changed := run.build(nil, "", &after.build)
			changed.Argv = append(changed.Argv, route.flag)
		}
		invoke := func(command *cliChoice) {
			run.invoke(command.diff(route, diffVerb), report).ProbeExits = [2]int{before.build.Code, after.build.Code}
		}
		invoke(&run.command)
		if scope.Omitted {
			named := run.command
			named.Target, named.Scope.Name = "ks", scope.Reader.Name
			invoke(&named)
		}
	}
	return run.plan, run.want
}
