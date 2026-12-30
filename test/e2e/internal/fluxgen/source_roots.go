package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// GenerateRootPin puts the source and its owner inside the package selected by the source itself.
func GenerateRootPin(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newTaggedRun(seed)
	app := r.app
	if seed&1 == 0 {
		app.Path = ""
	}
	ks := fluxKustomization(&app, r.remote)
	r.git.Spec.Ignore = new("/" + r.source.Name + ".txt")
	src := path.Join(r.command.Entry, r.git.Name+".yaml")
	owner := path.Join(r.command.Entry, app.Name+".yaml")
	data := path.Join(r.app.Path, r.source.Name+".yaml")
	value := manifesttest.ConfigMap(app.Namespace, r.source.Name, map[string]string{providerValue: r.value})
	first := map[string]string{
		kustFile: manifesttest.Resources(r.app.Path, owner, src),
		src:      manifesttest.YAML(r.git), owner: manifesttest.YAML(ks),
		path.Join(r.app.Path, kustFile): manifesttest.Resources(path.Base(data)), data: manifesttest.YAML(value),
	}
	bare := []map[string]any{modeledObject(r.git), modeledObject(ks)}
	if app.Path != "" {
		r.pinImports(tb, first, bare, app.ownedDocument(tb, value))
		r.plan.Schema.Source.Choices = manifesttest.JSON([]any{app, r.git, r.peer}).Raw
		return r.plan, r.want
	}

	docs := [2][]map[string]any{}
	for i := range docs {
		if i != 0 {
			value.Data[providerValue] = r.peer.Name
			ks.Spec.Path = "./" + r.app.Path

			next := maps.Clone(first)
			next[data], next[owner] = manifesttest.YAML(value), manifesttest.YAML(ks)
			r.tagHistory(first, next, r.app.Name, r.peer.Name)
		}
		docs[i] = []map[string]any{
			app.ownedDocument(tb, value),
			app.ownedDocument(tb, r.git),
			app.ownedDocument(tb, ks),
		}
	}
	directoryComparison(r.plan, r.command.Entry, first, first)
	s := &r.plan.Schema
	r.baselineTag(r.app.Name)
	value.Data[providerValue] = app.Name
	dirty := manifesttest.YAML(value)
	r.checkout(nil, map[string]string{data: dirty, owner: first[owner]})
	value.Data[providerValue] = r.source.Name
	copyFiles(
		r.plan.Files,
		path.Join(s.Overlays[1].Directory, baseline),
		map[string]string{data: manifesttest.YAML(value)},
	)
	r.pinProjection(tb, docs, bare, src)
	s.Source.Choices = manifesttest.JSON([]any{app, r.git, r.remote}).Raw
	return r.plan, r.want
}

func (r *sourceRun) pinProjection(tb testing.TB, docs [2][]map[string]any, bare []map[string]any, src string) {
	tb.Helper()
	conflict := func(prefix string, extra bool) []string {
		rows := []string{entryConflict(r.app.identity(), ".", prefix, manifest.DocIdentity(docs[0][0]))}
		if extra {
			rows = append(rows, entryConflict(r.app.identity(), ".", prefix, manifest.DocIdentity(docs[0][1])))
		}
		return rows
	}
	folders := [2]string{baselineToken, repoToken}
	for _, folder := range folders {
		cmd := r.command
		cmd.Entry, cmd.root = ".", folder
		r.invoke(
			cmd.build(),
			&CLIProperty{Documents: append(docs[0], bare[1]), Stderr: warningNotice(conflict("", false)...)},
		)
	}
	for _, switched := range []bool{false, true} {
		if switched {
			r.git.Spec.Reference.Tag = r.peer.Name
			r.edit(src, manifesttest.YAML(r.git))
		}
		for i, folder := range folders {
			change := ""
			if switched {
				change = testutil.UnifiedResource(
					tb,
					"",
					docs[1-i][0],
					docs[i][0],
				) + "\n" + testutil.UnifiedResource(
					tb,
					"",
					docs[1-i][2],
					docs[i][2],
				)
			}
			for _, entry := range []string{r.command.Entry, "."} {
				cmd := r.command
				cmd.root, cmd.Entry = folder, entry
				route := comparisonInput{flag: "--path-orig=" + path.Join(folders[1-i], entry)}
				rows, delta := &CLIProperty{}, &CLIProperty{Stdout: &change}
				switch {
				case switched && entry == ".":
					rows.Documents = append(slices.Clone(docs[i]), bare[1])
					rows.Stderr = warningNotice(conflict("", i > 0)...)
					messages := append(conflict(origSnapshot, i == 0), conflict(currentSnapshot, i > 0)...)
					delta.Stderr = warningNotice(messages...)
				case switched:
					rows.Documents = docs[i]
				case entry == ".":

					rows.Documents = bare
					r.invoke(
						cmd.diff(route, jsonFormat),
						&CLIProperty{
							Stdout: jsonOutput(
								tb,
								diffReport{Changes: []diff.Change{}, Suppressed: []diff.Suppression{}},
							),
						},
					)
				}
				r.invoke(cmd.diff(route, diffVerb), delta)
				build := r.invoke(cmd.build(), rows)
				build.Argv = append(build.Argv, route.flag)
			}
		}
	}
}

func entryConflict(root manifest.NamedResource, dir, prefix string, id manifest.NamedResource) string {
	return fmt.Sprintf(
		"[%s] %s%s %s: conflicting producers; using %[5]s\n      entry path %q, %[5]s",
		manifest.WarnConflictingProducers,
		prefix,
		id.Kind,
		id.NamespacedName(),
		root, dir,
	)
}

func (r *sourceRun) pinImports(tb testing.TB, files map[string]string, bare []map[string]any, held map[string]any) {
	tb.Helper()
	app, peer := r.app, r.peer
	peer.Path = path.Join(app.Path, peer.Name)
	pinned := manifest.DocIdentity(held)
	child := fluxKustomization(&peer, r.source)
	git := localGitRepository(r.source)
	git.Spec.Reference = nil
	rs := operatorSetObject(app.Name, peer.Namespace)
	cm := manifesttest.ConfigMap(peer.Namespace, app.Name, map[string]string{providerValue: r.value})
	rs.Spec.ResourcesTemplate = manifesttest.YAML(cm)
	resourceSet := modeledObject(rs)
	cm.Labels = map[string]string{
		fluxopv1.OwnerLabelResourceSetName:      rs.Name,
		fluxopv1.OwnerLabelResourceSetNamespace: rs.Namespace,
	}
	emitted := modeledObject(cm)
	output := manifesttest.ConfigMap(peer.Namespace, peer.Name, map[string]string{providerValue: r.value})
	visible := []map[string]any{held, bare[0], bare[1]}
	extra := append(
		[]map[string]any{
			peer.ownedDocument(tb, output),
			modeledObject(child),
			modeledObject(git),
			resourceSet,
			emitted,
		},
		visible...)
	entry, roots := r.command.Entry, []string{baselineToken, repoToken}
	directoryComparison(r.plan, entry, files, files)
	r.plan.Schema.Case.Setup = nil
	r.plan.Schema.Commits = nil
	data := r.source.Name + ".yaml"
	r.pinDirectories(
		r.git.Spec.Reference.Tag,
		map[string]string{
			path.Join(app.Path, data): manifesttest.YAML(manifesttest.ConfigMap(pinned.Namespace, pinned.Name, nil)),
		},
	)
	file := app.Name + ".yaml"
	r.checkout(nil, map[string]string{
		path.Join(app.Path, kustFile):  manifesttest.Resources(data, file),
		path.Join(app.Path, file):      manifesttest.Manifests(rs, git, child),
		path.Join(peer.Path, kustFile): manifesttest.Resources(file),
		path.Join(peer.Path, file):     manifesttest.YAML(output),
	})
	r.build(nil, "", &CLIProperty{Documents: []map[string]any{held}})
	command := r.command
	command.Entry = "."
	r.invoke(
		command.build(),
		&CLIProperty{Documents: extra, Stderr: warningNotice(entryConflict(r.app.identity(), ".", "", pinned))},
	)
	snapshots := [2][]map[string]any{visible, extra}
	for i, root := range roots {
		cmd := r.command
		cmd.root = root
		comparison := comparisonInput{flag: "--path-orig=" + roots[1-i]}
		r.invoke(
			cmd.diff(comparisonInput{flag: comparison.flag + "/" + entry}, diffVerb),
			&CLIProperty{Stdout: new("")},
		)
		cmd.Entry = "."
		rows := []string{
			entryConflict(r.app.identity(), ".", origSnapshot, pinned),
			entryConflict(r.app.identity(), ".", currentSnapshot, pinned),
		}
		r.invoke(
			cmd.diff(comparison, jsonFormat),
			&CLIProperty{
				Before:    snapshots[1-i],
				Documents: snapshots[i],
				Parents:   map[manifest.NamedResource]manifest.NamedResource{manifest.DocIdentity(emitted): {}},
				Stderr:    warningNotice(rows...),
			},
		)
	}
}

func (r *sourceRun) baselineTag(tag string) {
	s := &r.plan.Schema
	other := syncCommit(baseline, "", "", 0)
	other.Repository, other.Refs = baseline, []string{plumbing.NewTagReferenceName(tag).String()}
	s.Commits = append(s.Commits, other)
	s.Case.Setup = append(s.Case.Setup, testfixture.Operation{Commit: other.Name})
}
