package fluxgen

import (
	"fmt"
	"path"
	"testing"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
)

func linkOperation(file, target string) testfixture.Operation {
	return testfixture.Operation{Symlink: &testfixture.Symlink{Path: file, Target: target}}
}

func (r *entryScope) compareLinks(tb testing.TB, role uint64) {
	tb.Helper()
	cmd, app := &r.command, &r.app
	cmd.Target, cmd.Format = "ks", yamlFormat
	s := &r.plan.Schema
	source := repositorySource(*s.Source.Seed)
	owner := fluxKustomization(app, source)
	member, input, stored := app.Name+".yaml", r.peer.Name+".yaml", r.value
	files := map[string]string{
		path.Join(cmd.Entry, member):  manifesttest.Manifests(localGitRepository(source), owner),
		path.Join(app.Path, kustFile): manifesttest.Resources(member),
		path.Join(app.Path, member):   manifesttest.Manifests(manifesttest.ConfigMap("", app.Name, nil)),
	}
	route := comparisonInput{flag: baseFlag + "=@@commit:base@@"}
	if role == linkedDirectory {
		r.linkedPackage(tb, files, route)
		return
	}
	key := path.Join(app.Path, input)
	link := path.Join(repository, key)
	body := manifesttest.Manifests(manifesttest.ConfigMap("", r.peer.Name, nil))
	files[path.Join(app.Path, stored)] = body
	if role != unusedLink {
		files[path.Join(app.Path, kustFile)] = manifesttest.Resources(member, input)
	}
	if role == currentLink {
		files[key] = body
	} else {
		target := stored
		if role == unusedLink {
			target = app.Name
			dirs := directoryComparison(r.plan, cmd.Entry, files, files)
			s.Case.Setup = append(s.Case.Setup, linkOperation(path.Join(baseline, key), target))
			r.invoke(
				cmd.diff(dirs, diffVerb),
				&CLIProperty{Stdout: new(""), Stderr: persistenceNotice(unchangedWarnings()...)},
			)
		}
		s.Overlays = append(
			s.Overlays,
			testfixture.Overlay{Name: r.value, Operations: []testfixture.Operation{linkOperation(link, target)}},
		)
		s.Commits[0].Overlay = r.value
	}
	if role != unusedLink {
		copyFiles(r.plan.Files, repository, files)
	}
	s.Case.Setup = append(s.Case.Setup, testfixture.Operation{Delete: link})
	if role == previousLink {
		r.edit(key, body)
	} else {
		s.Case.Setup = append(s.Case.Setup, linkOperation(link, stored))
	}
	if role == unusedLink {
		r.invoke(
			cmd.diff(route, diffVerb),
			&CLIProperty{Stdout: new(""), Stderr: persistenceNotice(unchangedWarnings()...)},
		)
		return
	}
	reason := missingEntryResource(owner.Spec.Path, input, false)
	if role == currentLink {
		row := fmt.Sprintf(
			"\n  ✗  %s  %s  %s\n",
			app.identity().Kind,
			app.identity().NamespacedName(),
			indentFailure(reason),
		)
		r.invoke(
			cmd.build(),
			&CLIProperty{Code: 1, Stdout: new(""), Stderr: row + persistenceNotice() + "\n  ✗ 1 failed\n"},
		)
	}
	r.linkRejection(route, reason, role, "")
}

func (r *entryScope) linkedPackage(tb testing.TB, files map[string]string, route comparisonInput) {
	tb.Helper()
	source := repositorySource(*r.plan.Schema.Source.Seed)
	peer, app := &r.peer, &r.app
	file := peer.Name + ".yaml"
	files[path.Join(r.command.Entry, file)] = manifesttest.Manifests(fluxKustomization(peer, source))
	files[path.Join(peer.Path, kustFile)] = manifesttest.Resources(file)
	input := path.Join(peer.Path, file)
	before := manifesttest.ConfigMap("", peer.Name, map[string]string{providerValue: app.Name})
	after := before.DeepCopy()
	after.Data[providerValue] = r.value
	files[input] = manifesttest.Manifests(before)
	copyFiles(r.plan.Files, repository, files)
	current := path.Join(repository, app.Path)
	destination := path.Join(path.Dir(current), r.value)
	r.plan.Schema.Case.Setup = []testfixture.Operation{
		{Rename: &testfixture.Rename{From: current, To: destination}},
		linkOperation(current, r.value),
	}
	r.edit(input, manifesttest.Manifests(after))
	delta := testutil.UnifiedResource(tb, peer.Path, peer.ownedDocument(tb, before), peer.ownedDocument(tb, after))
	reason := fmt.Sprintf(
		"kustomization path is not a directory: ./%[1]s: resolve ./%[1]s: stat %[1]s: file does not exist",
		app.Path,
	)
	r.linkRejection(route, reason, linkedDirectory, delta)
}

func (r *entryScope) linkRejection(route comparisonInput, reason string, role uint64, delta string) {
	const members = 2
	note := diff.Suppression{
		Parent: diff.Parent{NamedResource: r.app.identity(), Path: r.app.Path},
		Reason: reason, Side: sideCurrent, Count: members,
	}
	exits := [2]int{0, 1}
	switch role {
	case previousLink:
		note.Side, exits = sideOrig, [2]int{1, 0}
	case linkedDirectory:
		note.Count = 1
	}
	row := fmt.Sprintf(
		"\n  ✗  %s snapshot: %s  %s  %s\n",
		note.Side,
		note.Parent.Kind,
		note.Parent.NamespacedName(),
		indentFailure(reason),
	)
	want := CLIProperty{
		Code:   1,
		Stdout: &delta,
		Stderr: row + persistenceNotice(suppressionMessage(&note)) + "\n  ✗ 1 failed\n",
	}
	r.invoke(r.command.diff(route, diffVerb), &want).ProbeExits = exits
}

func (r *entryScope) entryIgnore(tb testing.TB) {
	tb.Helper()
	cmd, app, peer := &r.command, &r.app, &r.peer
	cmd.Target, cmd.Format = "ks", cliNameKey
	source := repositorySource(*r.plan.Schema.Source.Seed)
	filename := path.Join(app.Path, app.Name+".yaml")
	peer.Path = app.Path
	body := manifesttest.ConfigMap("", app.Name, map[string]string{providerValue: r.value})
	ignore := path.Join(cmd.Entry, ".krmignore")
	declared := path.Join(cmd.Entry, app.Name+".yaml")
	extra := path.Join(cmd.Entry, peer.Name+".yaml")
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(cmd.Entry, kustFile): manifesttest.Resources(path.Base(declared)),
		declared: manifesttest.Manifests(
			localGitRepository(source),
			fluxKustomization(app, source),
		),
		extra:                         manifesttest.Manifests(fluxKustomization(peer, source)),
		ignore:                        path.Base(extra) + "\n",
		filename:                      manifesttest.Manifests(body),
		path.Join(app.Path, kustFile): manifesttest.Resources(path.Base(filename)),
	})

	names := inventoryOutput(
		tb,
		cliNameKey,
		false,
		output.DocumentGroup{Documents: []map[string]any{app.inventory(source)}},
	)
	r.invoke(cmd.get(), &CLIProperty{Stdout: names})

	r.plan.Schema.Case.Setup = []testfixture.Operation{linkOperation(path.Join(repository, r.value), cmd.Entry)}
	cmd.Format = jsonFormat
	step := cmd.build()
	step.Invoke.Argv = append(step.Invoke.Argv, "--path-orig", path.Join(repoToken, r.value))
	warning := sameRootWarning(repoToken, "")
	docs := []map[string]any{modeledObject(fluxKustomization(app, source)), app.ownedDocument(tb, body)}
	r.invoke(step, &CLIProperty{Documents: docs, Stderr: persistenceNotice(warning)})
	file := path.Join(repository, ignore)
	s := &r.plan.Schema
	s.Overlays = append(
		s.Overlays,
		testfixture.Overlay{
			Name:       r.value,
			Operations: []testfixture.Operation{{Delete: file}, linkOperation(file, path.Base(declared))},
		},
	)
	s.Case.Steps = append(s.Case.Steps, overlayStep(r.value, r.value))
	failure := fmt.Sprintf(
		"flate error: loader: read krmignore %q: stat %s: permission denied\n",
		path.Join(repoToken, ignore),
		ignore,
	)
	r.invoke(cmd.build(), &CLIProperty{Code: 1, Stdout: new(""), Stderr: failure + persistenceNotice()})
}
