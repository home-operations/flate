package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"testing"

	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/kustomize/api/resource"
	"sigs.k8s.io/kustomize/api/types"
	kyaml "sigs.k8s.io/kustomize/kyaml/yaml"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	includeSparse = iota
	includeAdded
	includeRemoved
	includeMoved
	includeReordered
	includePinned
	includeNested
	includeIgnored
	includeBranch
	includeMissing
	includeOutside
	includeEntry
	includeConflict
	includeEncrypted
	includeRequired
	// IncludeLayouts spans the Git reference, copy and consumer changes.
	IncludeLayouts
)

type includeRun struct {
	*sourceRun

	mode                      uint64
	component, input, outside string
}

// SparseRead records the commits and file contents a filtered fetch must request.
type SparseRead struct {
	Endpoint  string
	Witnesses map[string]string
}

// GenerateGitInclude edits a source input, include placement or caller independently of the reader.
func GenerateGitInclude(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty, SparseRead) {
	tb.Helper()
	r := includeRun{sourceRun: newSourceRun(seed, sourcev1.GitRepositoryKind), mode: seed % IncludeLayouts}
	r.app.Path = path.Join(r.source.Name, r.app.Name)
	r.peer.Namespace = r.app.Namespace
	r.component = path.Join(r.source.Name, r.peer.Name)
	r.input = path.Join(r.component, r.peer.Name+".yaml")
	r.outside = r.source.Name + ".txt"
	r.command.Skip.Argument = new("")
	r.command.Only.Argument = new(manifest.KindConfigMap + "," + manifest.KindSecret)
	r.command.Format = yamlFormat
	before, after := r.checkoutFiles(false), r.checkoutFiles(true)
	var routes []comparisonInput
	s := &r.plan.Schema
	if r.mode == includeEntry || r.mode == includeConflict || r.mode == includeRequired {
		copyFiles(r.plan.Files, repository, after)
		s.Commits = []testfixture.Commit{syncCommit(baseCommit, "", "", 0)}
		s.Case.Setup = []testfixture.Operation{{Commit: baseCommit}}
	} else {
		routes = r.snapshotRoutes(before, after, true)
		if r.mode == includePinned || r.mode == includeEncrypted {
			s.Commits[0].Refs = append(s.Commits[0].Refs, plumbing.NewTagReferenceName(r.source.Name).String())
			r.baselineTag(r.source.Name)
			s.Case.Setup = append(
				s.Case.Setup,
				testfixture.Operation{Shallow: baseCommit},
				testfixture.Operation{Shallow: baseline},
			)
		}
	}
	if r.mode == includeEncrypted {
		s.Case.Setup[0].Commit = baseCommit
	}
	witness := r.publishInput()
	r.checkInclude(tb, routes)
	s.Source.Choices = manifesttest.JSON([]any{r.app, r.git, r.mode}).Raw
	return r.plan, r.want, witness
}

func (r *includeRun) payload(value string) *unstructured.Unstructured {
	if r.mode == includeRequired {
		return encryptedInput(r.app.Namespace, r.source.Name, value, r.source.Name)
	}
	if r.mode == includeEncrypted {
		return encryptedInput(r.app.Namespace, r.peer.Name, value, r.source.Name)
	}
	return &unstructured.Unstructured{
		Object: manifesttest.Document(
			manifesttest.ConfigMap(r.app.Namespace, r.peer.Name, map[string]string{providerValue: value}),
		),
	}
}

func (r *includeRun) publishInput() SparseRead {
	publishGit(r.plan, r.git, plumbing.NewTagReferenceName(r.app.Name), nil)
	remote := r.git.Name
	other := path.Join(r.component, r.app.Name+".yaml")
	copyFiles(r.plan.Files, remote, map[string]string{
		r.input: manifesttest.YAML(r.payload(r.app.Name)),
		other:   manifesttest.YAML(r.payload(r.source.Name)), r.outside: r.value,
	})
	changed := map[string]string{r.outside: r.peer.Name}
	if r.mode != includeOutside {
		changed[r.input] = manifesttest.YAML(r.payload(r.peer.Name))
	}
	r.advanceTag(remote, r.app.Name, r.peer.Name, changed)
	if r.mode == includeSparse {
		return SparseRead{r.git.Spec.URL, map[string]string{r.app.Name: r.input, r.peer.Name: r.input}}
	}
	return SparseRead{}
}

func (r *includeRun) checkoutFiles(current bool) map[string]string {
	files := make(map[string]string)
	entry := r.command.Entry
	root := localGitRepository(r.source)
	root.Spec.Reference = nil
	input := r.git.DeepCopy()
	ref := sourcev1.GitRepositoryRef{Tag: r.app.Name}
	if current && r.mode != includeAdded && r.mode != includeReordered && r.mode != includeMoved {
		ref.Tag = r.peer.Name
	}
	input.Spec.Reference = &ref
	copyPath := sourcev1.GitRepositoryInclude{
		GitRepositoryRef: meta.LocalObjectReference{Name: input.Name},
		FromPath:         r.input,
		ToPath:           r.input,
	}
	root.Spec.Include = []sourcev1.GitRepositoryInclude{copyPath}
	selected := &root.Spec.Include[0]
	switch r.mode {
	case includeSparse:
		input.Spec.SparseCheckout = []string{r.component, r.outside}
	case includeAdded, includeRemoved:
		if current == (r.mode == includeRemoved) {
			root.Spec.Include = nil
		}
	case includeMoved:
		if current {
			selected.ToPath = path.Join(r.component, root.Name+".yaml")
		}
	case includeReordered:
		copyPath.FromPath = path.Join(r.component, r.app.Name+".yaml")
		root.Spec.Include = append(root.Spec.Include, copyPath)
		if current {
			slices.Reverse(root.Spec.Include)
		}
	case includePinned, includeEncrypted:
		root.Spec.Reference = &sourcev1.GitRepositoryRef{Tag: r.source.Name}
	case includeNested:
		leaf := input.DeepCopy()
		leaf.Name = r.app.Name
		input.Spec.Reference = &sourcev1.GitRepositoryRef{Tag: r.app.Name}
		copyPath.GitRepositoryRef.Name = leaf.Name
		input.Spec.Include = []sourcev1.GitRepositoryInclude{copyPath}
		files[path.Join(entry, leaf.Name+".yaml")] = manifesttest.YAML(leaf)
	case includeIgnored:
		selected.FromPath, selected.ToPath = r.outside, r.outside
		root.Spec.Ignore = new(r.outside)
	case includeBranch:
		input.Spec.Reference = &sourcev1.GitRepositoryRef{Branch: plumbing.Main.Short()}
	case includeConflict:
		selected.FromPath, selected.ToPath = r.component, r.component
	}
	files[path.Join(entry, root.Name+".yaml")] = manifesttest.YAML(root)
	if current || r.mode != includeMissing {
		files[path.Join(entry, input.Name+".yaml")] = manifesttest.YAML(input)
	}
	r.readerFiles(files, root)
	return files
}

func (r *includeRun) readerFiles(files map[string]string, root *sourcev1.GitRepository) {
	reader := fluxKustomization(&r.app, r.source)
	peer := fluxKustomization(&r.peer, manifest.BootstrapSourceID)
	peerFile := r.peer.Name + ".yaml"
	if r.mode == includeRequired {
		peer.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindSecret, r.peer.Name)
	}
	stable := r.source.Name + "-" + r.app.Name + ".yaml"
	body := types.Kustomization{
		APIVersion: types.ComponentVersion,
		Kind:       types.ComponentKind,
		Resources:  []string{stable},
	}
	if len(root.Spec.Include) > 0 && r.mode != includeIgnored {
		body.Resources = append(body.Resources, path.Base(root.Spec.Include[0].ToPath))
	}
	files[path.Join(r.component, kustFile)] = manifesttest.YAML(body)
	files[path.Join(r.component, stable)] = manifesttest.YAML(
		manifesttest.ConfigMap(r.app.Namespace, r.app.Name, map[string]string{providerValue: r.value}),
	)
	app := nativeKustomization(nil)
	app.Components = []string{"../" + r.peer.Name}
	decl := path.Join(r.command.Entry, r.app.Name+"-"+peerFile)
	if r.mode == includeEntry {
		app.Resources = []string{peerFile}
		files[path.Join(r.app.Path, peerFile)] = manifesttest.YAML(reader)
	} else {
		files[decl] = manifesttest.Manifests(reader, peer)
		files[path.Join(r.peer.Path, kustFile)] = manifesttest.Resources(peerFile)
		files[path.Join(r.peer.Path, peerFile)] = manifesttest.YAML(
			manifesttest.ConfigMap(r.peer.Namespace, r.source.Name, nil),
		)
	}
	files[path.Join(r.app.Path, kustFile)] = manifesttest.YAML(app)
}

func componentOrigin(tb testing.TB, file string) map[string]string {
	tb.Helper()
	model := resource.Resource{RNode: *kyaml.NewMapRNode(nil)}
	assert.NoError(tb, model.SetOrigin(&resource.Origin{Path: file}))
	return model.GetAnnotations()
}

func (r *includeRun) includeOutput(tb testing.TB, side Side, full bool) []map[string]any {
	tb.Helper()
	origin := func(name string) map[string]string {
		if r.mode == includeEntry {
			return nil
		}
		return componentOrigin(tb, path.Join("..", r.peer.Name, name+".yaml"))
	}
	stable := manifesttest.ConfigMap(r.app.Namespace, r.app.Name, map[string]string{providerValue: r.value})
	stable.Annotations = origin(r.source.Name + "-" + r.app.Name)
	docs := []map[string]any{r.app.ownedDocument(tb, stable)}
	if r.mode != includeRemoved && r.mode != includeIgnored {
		value, name := r.peer.Name, r.peer.Name
		if side == Base || r.mode == includeOutside || r.mode == includeReordered || r.mode == includeAdded ||
			r.mode == includeMoved {
			value = r.app.Name
		}
		if r.mode == includeMoved {
			name = r.source.Name
		}
		object := r.payload(value)
		delete(object.Object, "sops")
		object.SetAnnotations(origin(name))
		docs = append(docs, r.app.ownedDocument(tb, object))
	}
	if full {
		docs = append(docs, r.peer.ownedDocument(tb, manifesttest.ConfigMap(r.peer.Namespace, r.source.Name, nil)))
	}
	return docs
}

func (r *includeRun) checkInclude(tb testing.TB, routes []comparisonInput) {
	tb.Helper()
	want := &CLIProperty{Documents: r.includeOutput(tb, Head, false)}
	switch r.mode {
	case includeSparse, includeOutside:
		r.build(nil, "", &CLIProperty{Documents: r.includeOutput(tb, Head, true)})
	case includeConflict:
		r.build(
			&r.app,
			"",
			&CLIProperty{
				Code:   1,
				Stdout: new(""),
				Stderr: fmt.Sprintf("flate error: destination %q: file already exists\n", r.component),
			},
		)
		return
	case includeEntry:
		folder := path.Join(repoToken, r.command.Entry)
		r.command.Entry = r.app.Path
		step := r.build(&r.app, "", want)
		for _, name := range []string{r.source.Name, r.git.Name} {
			step.Argv = append(step.Argv, supplyFlag, path.Join(folder, name+".yaml"))
		}
		return
	case includeRequired:
		r.requireSecret(tb)
		return
	case includeEncrypted:
		initial := &CLIProperty{Documents: r.includeOutput(tb, Base, false)}
		allowed := r.build(&r.app, "", initial)
		allowed.Argv = append(allowed.Argv, "--allow-missing-kinds", manifest.KindSecret)
		r.build(&r.app, "", initial)
		steps := &r.plan.Schema.Case.Steps
		*steps = append(*steps, overlayStep(headCommit, "edit"))
	case includeBranch:
		for _, root := range []string{baselineToken, repoToken} {
			r.command.root = root
			r.build(&r.app, "", want)
		}
	case includeMissing:
		want = &CLIProperty{
			Code:   1,
			Stdout: new(""),
			Stderr: fmt.Sprintf(
				"flate error: cluster . orig snapshot: dependencies failed: %s: dependency not found\n",
				r.remote,
			),
		}
	}
	for _, route := range routes {
		r.compareInclude(route, want)
	}

	if r.mode == includeEncrypted {
		removed := *r
		removed.mode = includeRemoved
		name := r.source.Name
		s := &r.plan.Schema
		s.Overlays = append(
			s.Overlays,
			writeOverlay(r.plan.Files, name, r.checkoutFiles(true), removed.checkoutFiles(true)),
		)
		steps := &s.Case.Steps
		*steps = append(*steps, overlayStep(name, name))
		r.build(&r.app, "", &CLIProperty{Documents: want.Documents[:1]})
	}
}

func (r *includeRun) requireSecret(tb testing.TB) {
	tb.Helper()
	warning := substituteWarning(manifest.KindSecret, r.peer.Name, "")
	allowed := r.build(
		nil,
		"",
		&CLIProperty{Documents: r.includeOutput(tb, Head, true), Stderr: warningNotice(warning)},
	)
	allowed.Argv = append(allowed.Argv, "--allow-missing-kinds", manifest.KindSecret)
	failure := fmt.Sprintf(
		"\n  ✗  Secret  %[1]s  not found\n         required by %[1]s\n\n  ✗ 1 failed · 1 blocked\n",
		r.peer.identity().NamespacedName(),
	)
	r.build(nil, "", &CLIProperty{Code: 1, Stderr: failure, Documents: r.includeOutput(tb, Head, false)})
}

func (r *includeRun) compareInclude(route comparisonInput, want *CLIProperty) {
	if r.mode == includeIgnored || r.mode == includeBranch {
		r.command.Target, r.command.Scope = "ks", cliScope{Name: r.app.Name, Namespace: r.app.Namespace}
		change := &CLIProperty{Stdout: new("")}
		if r.mode == includeBranch {
			empty, external := unchangedWarnings(), externalSnapshotWarnings(r.app.identity(), r.source)
			change.Stderr = warningNotice(empty[0], external[0], empty[1], external[1])
		}
		r.invoke(r.command.diff(route, diffVerb), change)
		return
	}
	step := r.build(nil, "", want)
	step.Argv = append(step.Argv, route.flag)
	if r.mode == includeEncrypted {
		step.Argv = append(step.Argv, "--allow-missing-kinds", manifest.KindSecret)
	}
}

func (r *cliRun) advanceTag(remote, parent, tag string, changed map[string]string) {
	second := syncCommit(tag, parent, tag, 1)
	second.Repository = remote
	second.Refs = []string{plumbing.NewTagReferenceName(tag).String(), plumbing.Main.String()}
	s := &r.plan.Schema
	s.Commits = append(s.Commits, second)
	dir := path.Join("overlays", second.Overlay)
	s.Overlays = append(s.Overlays, testfixture.Overlay{Name: second.Overlay, Directory: dir})
	copyFiles(r.plan.Files, path.Join(dir, remote), changed)
	s.Case.Setup = append(s.Case.Setup, testfixture.Operation{Commit: second.Name})
}
