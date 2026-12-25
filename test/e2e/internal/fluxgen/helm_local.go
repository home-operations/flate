package fluxgen

import (
	"fmt"
	"path"
	"testing"

	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	"helm.sh/helm/v4/pkg/ignore"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

type chartEdit struct {
	Directory                                                string
	Kind                                                     EditKind
	Hidden                                                   Side
	Policy, Excluded, Packaged, Remote, Invalid, ChangedOnly bool
}

func (r *releaseRun) chartEdit(seed uint64) chartEdit {
	const (
		template = iota
		added
		deleted
		invalid
		defaults
		packaged
		admitted
		excluded
		createPolicy
		removePolicy
		ignoredPayload
		unchanged
		remote
		modes
	)
	mode := seed % modes
	e := chartEdit{Directory: r.release.Spec.Chart.Spec.Chart, Kind: EditInput}
	switch mode {
	case template:
	case added:
		e.Kind = Add
	case deleted, invalid:
		e.Kind = Remove
		e.Invalid = mode == invalid
	case defaults:
		e.Kind = EditValues
	case packaged:
		e.Packaged = true
	case admitted, excluded, createPolicy, removePolicy:
		e.Hidden = Head
		if mode == admitted || mode == removePolicy {
			e.Hidden = Base
		}
		e.Policy = mode == createPolicy || mode == removePolicy
	case ignoredPayload:
		e.Excluded = true
	case unchanged:
		e.Kind = NoOp
	case remote:
		e.Remote = true
	}
	e.ChangedOnly = e.Kind == Remove && (e.Invalid || seed/modes&1 != 0)
	if seed/modes&1 != 0 && !e.ChangedOnly {
		e.Directory = "."
	}
	source := manifest.BootstrapSourceID
	if e.Remote {
		source = manifest.NamedResource{Kind: manifest.KindOCIRepository, Name: r.source.Name}
	}
	r.release = testutil.HelmRelease(r.release.Name, r.release.Namespace, e.Directory, source)
	r.release.Spec.Suspend = e.Remote
	return e
}

func (r *releaseRun) chartTree(tb testing.TB, e chartEdit, side Side) packageState {
	tb.Helper()
	id, peer := r.id(), r.peer
	peer.Namespace = r.source.Namespace
	other := fluxKustomization(&peer, manifest.BootstrapSourceID)
	if e.ChangedOnly {
		peer.Namespace = "control-" + peer.Namespace
		other = manifesttest.Kustomization(peer.Namespace, peer.Name, "./"+peer.Path)
	}
	unrelated := manifesttest.ConfigMap("", peer.Name, map[string]string{providerValue: r.source.Name})
	entries := []string{id.Name + ".yaml", peer.Name + ".yaml"}
	root := r.command.Entry
	files := map[string]string{
		path.Join(root, entries[0]):      manifesttest.YAML(r.release),
		path.Join(root, entries[1]):      manifesttest.YAML(other),
		path.Join(peer.Path, kustFile):   manifesttest.Resources(entries[1]),
		path.Join(peer.Path, entries[1]): manifesttest.YAML(unrelated),
	}
	unrelated.Labels = ownerLabels(peer.identity())
	state := packageState{files: files, docs: []map[string]any{modeledObject(unrelated)}}
	if e.ChangedOnly {
		control := valueChart(r.source.Name, id.Namespace, r.chart.Metadata.Version, false)
		control.Values = map[string]any{providerValue: peer.Name}
		dir := path.Join(r.source.Name, control.Name())
		writeChart(files, dir, control)
		release := testutil.HelmRelease(control.Name(), peer.Namespace, dir, manifest.BootstrapSourceID)
		entries = append(entries, release.Name+".yaml")
		files[path.Join(root, release.Name+".yaml")] = manifesttest.YAML(release)
	}
	files[path.Join(root, kustFile)] = manifesttest.Resources(entries...)
	r.chartFiles(tb, &state, e, side)
	state.docs = append(state.docs, modeledObject(r.release), modeledObject(other))
	return state
}

func (r *releaseRun) chartFiles(tb testing.TB, state *packageState, e chartEdit, side Side) {
	tb.Helper()
	id := r.id()
	chart := valueChart(r.chart.Name(), id.Namespace, r.chart.Metadata.Version, false)
	value, unused := r.value, r.value
	if side == Head {
		switch {
		case e.Excluded:
			unused = id.Name
		case e.Kind == EditInput && e.Hidden == 0 || e.Kind == EditValues:
			value = id.Name
		}
	}
	chart.Values = map[string]any{providerValue: r.value}
	template := chart.Templates[0]
	files := state.files
	policy := ".git/\n" + r.command.Entry + "/\n" + r.peer.Path + "/\n" + r.source.Name + "/\n" + ignore.HelmIgnore + "\n"
	if side == e.Hidden {
		policy += template.Name + "\n"
	}
	if !e.Policy || side == e.Hidden {
		files[path.Join(e.Directory, ignore.HelmIgnore)] = policy
	}
	files[path.Join(e.Directory, r.source.Name, id.Name)] = unused
	member := e.Kind == Add || e.Kind == Remove
	switch {
	case e.Invalid:
		template.Data = fmt.Appendf(nil, "{{ fail %q }}", r.value)
	case e.Kind == EditValues:
		chart.Values[providerValue] = value
	case side == Head && e.Kind == EditInput && e.Hidden == 0 && !e.Excluded || e.Packaged:
		template.Data = []byte(
			manifesttest.YAML(
				manifesttest.ConfigMap(id.Namespace, chart.Name(), map[string]string{providerValue: value}),
			),
		)
	}
	if e.Packaged {
		child := testutil.ArchiveChart(tb, chart)
		chart.Templates = nil
		files[path.Join(e.Directory, chartutil.ChartsDir, child.Name)] = string(child.Data)
	}
	writeChart(files, e.Directory, chart)
	if side == e.Hidden || e.Remote {
		return
	}
	state.resource = configMapModel(id, chart.Name(), map[string]string{providerValue: value})
	state.docs = append(state.docs, state.resource)
	if member {
		state.resource = nil
		if (side == Head) == (e.Kind == Add) {
			name := chart.Name() + "-" + r.source.Name
			files[path.Join(e.Directory, chartutil.TemplatesDir, name+".yaml")] = manifesttest.YAML(
				manifesttest.ConfigMap(id.Namespace, name, map[string]string{providerValue: valueExpression}),
			)
			state.resource = configMapModel(id, name, map[string]string{providerValue: value})
			state.docs = append(state.docs, state.resource)
		}
	}
}

func (r *releaseRun) changedChart(tb testing.TB, route comparisonInput, invalid bool) {
	tb.Helper()
	id := r.id()
	want := &CLIProperty{}
	report := passedTests(id)
	if invalid {
		problem := fmt.Sprintf(
			"helm template: execution error at (%s/%s:1:3): %s",
			r.chart.Name(),
			r.chart.Templates[0].Name,
			r.value,
		)
		report = new(fmt.Sprintf(
			"\n  ✗  %s  %s  %s\n\n  ✗ 0 passed · 1 failed   <DUR>\n",
			id.Kind,
			id.NamespacedName(),
			problem,
		))
		want.Code = 1
	} else {
		docs := []map[string]any{configMapModel(id, r.chart.Name(), map[string]string{providerValue: r.value})}
		build := r.build(nil, "", &CLIProperty{Stdout: jsonOutput(tb, docs)})
		build.Argv = append(build.Argv, route.flag)
		cmd := r.command
		cmd.Target, cmd.Format = "hr", "name"
		listing := r.invoke(cmd.get(), &CLIProperty{Stdout: new(id.Name + "\n")})
		listing.Argv = append(listing.Argv, route.flag)
	}
	want.Stdout = report
	test := r.invoke(r.command.step(testVerb, cliScope{}), want)
	test.Argv = append(test.Argv, route.flag)
}

// GenerateLocalChart varies template and policy membership independently of the release declaration.
func GenerateLocalChart(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newReleaseRun(seed)
	edit := r.chartEdit(seed)
	r.command.Target, r.command.Format = allTarget, jsonFormat
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{r.release, edit, r.peer}).Raw
	r.plan.Schema.Commits = nil
	r.plan.Schema.Case.Setup = nil
	before, after := r.chartTree(tb, edit, Base), r.chartTree(tb, edit, Head)
	routes := r.snapshotRoutes(
		before.files,
		after.files,
		edit.Kind == Add || edit.Kind == Remove ||
			edit.Kind == EditInput && edit.Hidden == 0 && !edit.Excluded && !edit.Remote,
	)
	if !edit.ChangedOnly {
		for i, state := range []*packageState{&before, &after} {
			r.command.root = []string{baselineToken, repoToken}[i]
			r.build(nil, "", &CLIProperty{Stdout: jsonOutput(tb, state.docs)})
		}
	}
	for _, route := range routes {
		if edit.ChangedOnly {
			r.changedChart(tb, route, edit.Invalid)
			continue
		}
		body := ""
		if !edit.Remote {
			body = testutil.UnifiedResource(tb, "", before.resource, after.resource)
		}
		want := &CLIProperty{Stdout: &body}
		if edit.Kind == NoOp {
			want.Stderr = persistenceNotice(unchangedWarnings()...)
		}
		r.invoke(r.command.diff(route, diffVerb), want)
	}
	return r.plan, r.want
}
