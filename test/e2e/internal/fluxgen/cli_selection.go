package fluxgen

import (
	"cmp"
	"math/rand/v2"
	"path"
	"strconv"
	"testing"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	selectionAttributes uint64 = iota
	selectionTag
	selectionDeployment
	selectionExtension
	selectionAggregate
	selectionImages
	selectionBrokenPeer
	selectionAbsent
	selectionData
)

const (
	nativePartitions = selectionData + 1 + uint64(Rename) + iota
	changedPartitions
	detachedPartitions
	singlePartition
	movedPartitions
	partitionTables
	partitionNames
	partitionJSON
	partitionYAML
	partitionChanged
	partitionOnlyKs
	partitionOnlyRelease
	partitionEmpty
	partitionReport
	partitionBoth
	partitionAdd
	partitionRemove
	partitionReplacement
	partitionPartial
	partitionNamed
	partitionSharedInput
	partitionPrivateInput
	partitionSupply
	partitionMissing
	partitionBroken
	partitionClassicBuilder
	partitionInstanceBuilder
	partitionAuthoredParent
	partitionClassicValues
	partitionInstanceValues
	partitionSharedClassic
	partitionSharedInstance
	partitionSharedRef
	partitionSharedMember
	partitionFilteredSync
	partitionWorkloadOnly
	partitionSyncBuilder
	partitionChartSync
	namedHealthy
	namedGate
	namedTwin
	namedAbsent
	namedLabels
	directRelease
	nestedRelease
	setRelease
	failedParent
	failedSibling
	selectedSource
	unavailableSource
	// SelectionLayouts spans resource selection and namespace and cluster boundaries.
	SelectionLayouts
)

type selectionLayout struct {
	Layout                     uint64
	Apps                       []Owner
	Subject                    int
	Ref                        manifest.NamedResource
	Entry, Format, Target, Tag string
}

// SelectionVariant identifies the one-choice comparison that a replay can exercise.
func SelectionVariant(seed uint64) string {
	switch seed % SelectionLayouts {
	case detachedPartitions, singlePartition, movedPartitions:
		return "same-interval"
	case partitionChanged:
		return "unchanged-release"
	default:
		return ""
	}
}

// GenerateSelection projects independently modeled full builds through several CLI scopes.
func GenerateSelection(explore bool) func(testing.TB, uint64) (*testfixture.Generated, []CLIProperty) {
	return func(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
		tb.Helper()
		layout := seed % SelectionLayouts
		if layout >= nativePartitions {
			r := newEntryScope(seed, layout)
			r.clusterSelection(tb, layout, explore)
			return r.plan, r.want
		}
		const stream = 3
		rng := rand.New(rand.NewPCG(seed, stream)) //nolint:gosec // Seeded test choices.
		apps := cliApps(rng)
		for i := range apps {
			apps[i].Namespace = "ns-" + apps[i].Name
		}
		options := chooseCLI(seed, rng, apps)
		idx := rng.IntN(len(apps))
		subject := &apps[idx]
		output := "result-" + subject.Name
		source := repositorySource(seed)
		ref := manifest.BootstrapSourceID
		var tag string
		if layout == selectionTag {
			tag = "release-" + subject.Name
			ref = source
		}
		choices := selectionLayout{layout, apps, idx, ref, options.Entry, options.Format, options.Target, tag}
		run := newCLIRun(
			generatedRepository(seed, source),
			choices,
			&cliChoice{Entry: options.Entry, Target: allTarget, Format: options.Format},
		)
		if layout > selectionTag {
			run.command.cache = subject.Name
		}
		plan := run.plan
		before, after := choices.tree(tb, Base), choices.tree(tb, Head)
		comparison := directoryComparison(plan, options.Entry, before.files, after.files)
		if tag != "" {
			checkout := make(map[string]string)
			for _, app := range apps {
				checkout[path.Join(app.Path, output+".yaml")] = manifesttest.Manifests(
					manifesttest.ConfigMap("", output, map[string]string{providerValue: app.Name}),
				)
			}
			run.pinDirectories(tag, checkout)
		}
		switch layout {
		case selectionAttributes, selectionTag:
			run.compareSelections(&choices, comparison, [2][]map[string]any{before.docs, after.docs})
		case selectionAggregate:
			run.namespaceInventory(tb, &choices, after.docs)
		case selectionImages, selectionBrokenPeer:
			run.namespaceImages(tb, &choices, comparison)
		default:
			run.namespaceDiff(tb, &choices, comparison, [2]map[string]any{before.resource, after.resource})
		}
		return plan, run.want
	}
}

func (r *entryScope) clusterSelection(tb testing.TB, layout uint64, explore bool) {
	tb.Helper()
	if layout >= partitionReport && layout <= partitionBroken {
		r.command.Entry = "."
	}
	switch {
	case layout >= selectedSource:
		r.orderedSelection(tb, layout == unavailableSource)
	case layout >= directRelease:
		r.selectedLineage(tb, layout)
	case layout >= namedHealthy:
		r.namedSelection(tb, layout)
	case layout >= partitionFilteredSync:
		r.clusterInstall(tb, layout)
	case layout == partitionSharedMember:
		r.sharedMember(tb)
	case layout == partitionSharedRef:
		r.clusterRefs(tb)
	case layout >= partitionSharedClassic:
		r.sharedApplication(tb, layout == partitionSharedClassic)
	case layout >= partitionClassicValues:
		r.clusterValues(tb, layout == partitionClassicValues)
	case layout >= partitionClassicBuilder:
		r.clusterBuilders(tb, layout)
	case layout >= partitionMissing:
		r.clusterFailure(tb, layout == partitionMissing)
	case layout == partitionSupply, layout >= partitionReport && layout < partitionPartial:
		r.clusterReport(tb, layout)
	case layout >= partitionSharedInput:
		r.clusterInputs(tb, layout)
	case layout >= partitionPartial:
		r.partitionSelection(tb, layout)
	case layout >= partitionTables:
		r.partitionInventory(tb, layout, explore)
	default:
		r.partitions(tb, layout, explore)
	}
}

func (s *selectionLayout) tree(tb testing.TB, side Side) packageState {
	tb.Helper()
	state := packageState{files: make(map[string]string)}
	if s.Tag != "" {
		git := localGitRepository(s.Ref)
		git.Spec.Reference = &sourcev1.GitRepositoryRef{Tag: s.Tag}
		state.files[path.Join(s.Entry, s.Ref.Name+".yaml")] = manifesttest.Manifests(git)
	}
	var members []string
	var declarations []map[string]any
	absent := s.Layout == selectionAbsent
	switch s.Layout {
	case selectionData + uint64(Add):
		absent = side == Base
	case selectionData + uint64(Remove):
		absent = side == Head
	}
	aggregate := s.Layout == selectionAggregate || s.Layout == selectionImages || s.Layout == selectionBrokenPeer
	for i := range s.Apps {
		a := &s.Apps[i]
		selected := i == s.Subject
		if selected && absent {
			continue
		}
		ks := a.declaration(s.Ref)
		file := a.Name + ".yaml"
		if aggregate {
			members = append(members, file)
			declarations = append(declarations, modeledObject(ks))
		} else if s.Layout > selectionTag {
			ks.Spec.TargetNamespace = a.Namespace
		}
		if !selected && s.Layout == selectionBrokenPeer {
			ks.Spec.Path = path.Join(ks.Spec.Path, strconv.Itoa(int(side)))
		}
		state.files[path.Join(s.Entry, file)] = manifesttest.Manifests(ks)
		s.workload(tb, a, side, &state)
	}
	if len(members) > 0 {
		state.files[path.Join(s.Entry, kustFile)] = manifesttest.Resources(members...)
		state.docs = append(state.docs, declarations...)
	}
	return state
}

func (s *selectionLayout) workload(tb testing.TB, a *Owner, side Side, state *packageState) {
	tb.Helper()
	dir := a.Path
	output := "result-" + s.Apps[s.Subject].Name
	member := output + ".yaml"
	recipe := nativeKustomization([]string{member})
	if s.Layout <= selectionTag {
		recipe.Namespace = a.Namespace
	}
	state.files[path.Join(dir, kustFile)] = manifesttest.YAML(recipe)
	version := a.Name + "-" + strconv.Itoa(int(side))
	selected := a == &s.Apps[s.Subject]
	var obj runtime.Object
	switch {
	case selected && s.Layout == selectionDeployment:
		d := deployment(Workload{Name: output, Image: image(a.Name, 0)}, "", a.Name)
		d.Spec.Replicas = new(int32(side))
		obj = d
	case selected && s.Layout == selectionExtension:
		x := a.customObject(output)
		assert.NoError(tb, unstructured.SetNestedField(x.Object, version, "spec", providerValue))
		obj = x
	case s.Layout == selectionImages || s.Layout == selectionBrokenPeer:
		p := &corev1.Pod{Name: output, Namespace: a.Namespace}
		p.Spec.Containers = []corev1.Container{{Name: a.Name, Image: image(a.Name, uint64(side))}}
		obj = p
	default:
		if selected && s.Layout == selectionData+uint64(Rename) {
			output = version
		}
		c := manifesttest.ConfigMap("", output, map[string]string{providerValue: version})
		if s.Layout == selectionAttributes {
			c.UID = "retained"
			c.Data[providerValue] = a.Role
			c.Annotations = map[string]string{"checksum/" + output: version}
		}
		if s.Layout == selectionAggregate {
			c.Namespace = a.Namespace
		}
		obj = c
	}
	state.files[path.Join(dir, member)] = manifesttest.Manifests(obj)
	metadata, err := meta.Accessor(obj)
	assert.NoError(tb, err)
	metadata.SetNamespace(a.Namespace)
	doc := a.ownedDocument(tb, obj)
	state.docs = append(state.docs, doc)
	if selected {
		state.resource = doc
	}
}

func (r *cliRun) namespaceDiff(tb testing.TB, s *selectionLayout, route comparisonInput, docs [2]map[string]any) {
	tb.Helper()
	a := &s.Apps[s.Subject]
	parent := diff.Parent{NamedResource: a.identity(), Path: a.Path}
	report := diffReport{Changes: []diff.Change{}, Suppressed: []diff.Suppression{}}
	if docs[0] != nil && docs[1] != nil && manifest.DocIdentity(docs[0]) != manifest.DocIdentity(docs[1]) {
		report.Changes = []diff.Change{documentChange(&parent, docs[0], nil), documentChange(&parent, nil, docs[1])}
	} else if docs[0] != nil || docs[1] != nil {
		report.Changes = append(report.Changes, documentChange(&parent, docs[0], docs[1]))
	}
	cmd := r.command
	cmd.Scope.Namespace = a.Namespace
	targets := []string{allTarget, s.Target, "ks"}
	for i, target := range targets {
		cmd.Target = target
		if i == len(targets)-1 {
			cmd.Scope.Name = a.Name
		}
		r.cached(cmd.diff(route, jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, report)})
		if s.Layout == selectionAbsent {
			break
		}
	}
}

func (r *cliRun) namespaceInventory(tb testing.TB, s *selectionLayout, docs []map[string]any) {
	tb.Helper()
	cmd := r.command
	cmd.Format = jsonFormat
	a := &s.Apps[s.Subject]
	r.invoke(cmd.build(), &CLIProperty{Stdout: jsonOutput(tb, docs)})
	cmd.Scope.Namespace = a.Namespace
	r.invoke(cmd.get(), &CLIProperty{Stdout: jsonOutput(tb, []map[string]any{a.inventory(s.Ref)})})
	for _, scope := range []cliScope{{Namespace: a.Namespace}, {Name: a.Name}, {}} {
		cmd.Scope = scope
		cmd.Target = allTarget
		if scope.Name != "" {
			cmd.Target = s.Target
		}
		ids := make([]manifest.NamedResource, 0, len(s.Apps))
		for i := range s.Apps {
			if cmd.includes(&s.Apps[i]) {
				ids = append(ids, s.Apps[i].identity())
			}
		}
		r.cached(cmd.step(testVerb, scope), &CLIProperty{Stdout: passedTests(ids...)})
	}
}

func (r *cliRun) namespaceImages(tb testing.TB, s *selectionLayout, route comparisonInput) {
	tb.Helper()
	cmd := r.command
	cmd.Target = imagesTarget
	a := &s.Apps[s.Subject]
	cmd.Scope.Namespace = a.Namespace
	images := []string{image(a.Name, uint64(Head)), image(a.Name, uint64(Base))}
	r.cached(cmd.diff(route, ""), &CLIProperty{Stdout: listedImages(tb, "", images[:1])})
	if s.Layout == selectionBrokenPeer {
		return
	}
	step := cmd.diff(route, "")
	step.Invoke.Argv = append(step.Invoke.Argv, "--include-removed")
	r.cached(step, &CLIProperty{Stdout: listedImages(tb, "", images)})
	cmd.Scope = cliScope{}
	all := make([]string, len(s.Apps))
	for i := range s.Apps {
		all[i] = image(s.Apps[i].Name, uint64(Head))
	}
	r.cached(cmd.diff(route, ""), &CLIProperty{Stdout: listedImages(tb, "", all)})
}

func (r *cliRun) pinDirectories(tag string, checkout map[string]string) {
	plan, c := r.plan, &r.plan.Schema.Case
	for _, repo := range plan.Schema.Repositories {
		pin, tip := repo.Name+"-pin", repo.Name+"-checkout"
		first := syncCommit(pin, "", "", 0)
		first.Repository = repo.Name
		first.Refs = []string{plumbing.NewTagReferenceName(tag).String()}
		second := syncCommit(tip, pin, tip, 1)
		second.Repository = repo.Name
		dir := path.Join("overlays", tip)
		copyFiles(plan.Files, path.Join(dir, repo.Name), checkout)
		plan.Schema.Overlays = append(plan.Schema.Overlays, testfixture.Overlay{Name: tip, Directory: dir})
		plan.Schema.Commits = append(plan.Schema.Commits, first, second)
		c.Setup = append(c.Setup, testfixture.Operation{Commit: tip})
	}
}

func (r *cliRun) compareSelections(
	choices *selectionLayout,
	comparison comparisonInput,
	snapshots [2][]map[string]any,
) {
	cmd, apps := &r.command, choices.Apps
	subject := &apps[choices.Subject]
	for i, root := range []string{baselineToken, repoToken} {
		cmd.root = root
		r.invoke(cmd.build(), &CLIProperty{Documents: snapshots[i]})
	}
	for _, scope := range []cliScope{{}, {Namespace: subject.Namespace}, {Name: subject.Name}} {
		cmd.Scope = scope
		caches := []string{cmp.Or(scope.Namespace, scope.Name, allTarget)}
		if scope.Name != "" {
			cmd.Target = choices.Target
			caches = append(caches, allTarget)
		}
		var projected [2][]map[string]any
		for i, app := range apps {
			if cmd.includes(&app) {
				for j := range snapshots {
					projected[j] = append(projected[j], snapshots[j][i])
				}
			}
		}
		for _, name := range caches {
			cmd.cache = name
			step := cmd.diff(comparison, jsonFormat)
			step.Invoke.Argv = append(step.Invoke.Argv, "--strip-attr=unused/"+subject.Name)
			r.invoke(step, &CLIProperty{Before: projected[0], Documents: projected[1]})
		}
		if scope.Name == "" {
			continue
		}
		for range 2 {
			list := cmd.get()
			list.Invoke.Argv = append(list.Invoke.Argv, comparison.flag)
			r.invoke(list, &CLIProperty{Documents: []map[string]any{subject.inventory(choices.Ref)}})
		}
	}
}
