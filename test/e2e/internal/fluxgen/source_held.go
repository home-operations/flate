package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func newTaggedRun(seed uint64) *sourceRun {
	r := newSourceRun(seed, sourcev1.GitRepositoryKind)
	s := &r.plan.Schema
	r.git.Spec.URL = s.Repositories[0].Remotes[0].URL
	r.git.Spec.Reference = &sourcev1.GitRepositoryRef{Tag: r.app.Name}
	s.Commits = []testfixture.Commit{syncCommit(baseCommit, "", "", 0)}
	s.Commits[0].Refs = append(s.Commits[0].Refs, plumbing.NewTagReferenceName(r.app.Name).String())
	s.Case = syncCase()
	return r
}

func (r *sourceRun) checkout(files, dirty map[string]string) {
	s := &r.plan.Schema
	copyFiles(r.plan.Files, repository, files)
	if len(dirty) > 0 {
		s.Overlays = append(s.Overlays, writeOverlay(r.plan.Files, r.source.Name, nil, dirty))
		s.Case.Setup = append(s.Case.Setup, testfixture.Operation{Overlay: r.source.Name})
	}
}

func (r *sourceRun) publishLater(files map[string]string, body, target string, nested bool) *kustomizev1.Kustomization {
	publisher := Owner{Namespace: r.source.Namespace, Name: r.source.Name, Path: r.source.Name}
	bootstrap := r.source
	bootstrap.Name, bootstrap.Namespace = system, system
	decl := fluxKustomization(&publisher, bootstrap)
	decl.Spec.TargetNamespace = target
	file := publisher.Name + ".yaml"
	files[path.Join(publisher.Path, file)] = body
	files[path.Join(publisher.Path, kustFile)] = manifesttest.Resources(file)
	folder := r.command.Entry
	if nested {
		stage := Owner{Namespace: publisher.Namespace, Name: r.source.Name + "-" + r.peer.Name, Path: r.remote.Name}
		files[path.Join(folder, stage.Name+".yaml")] = manifesttest.YAML(fluxKustomization(&stage, bootstrap))
		folder = stage.Path
		files[path.Join(folder, kustFile)] = manifesttest.Resources(file)
	}
	files[path.Join(folder, file)] = manifesttest.YAML(decl)
	return decl
}

func aliasNotice(first, second manifest.NamedResource) string {
	sources := []manifest.NamedResource{first, second}
	slices.SortFunc(sources, func(a, b manifest.NamedResource) int { return strings.Compare(a.String(), b.String()) })
	return "\n  ⚠ warnings (1)\n    " + aliasMessage(sources, "", repoToken) + "\n"
}

const (
	heldWorking = iota
	heldExternal
	heldEmpty
	heldExplicit
	heldImplicit
	heldTagged
	heldRelocated
	heldForeign
	heldModes
)

// GenerateHeldSource varies which reader retains a malformed file when a later publisher changes the source.
func GenerateHeldSource(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	mode := seed % heldModes
	r := newTaggedRun(seed)
	owner, reader := r.app, r.peer
	ref := r.remote
	ref.Namespace = ""
	ns := reader.Namespace + "-" + owner.Name
	current := manifesttest.ConfigMap(r.app.Namespace, r.source.Name, map[string]string{providerValue: r.value})
	data := r.source.Name + ".yaml"
	broken := path.Join(owner.Path, data)
	bootstrap := r.source
	bootstrap.Name, bootstrap.Namespace = system, system
	files := map[string]string{
		broken:                          manifesttest.YAML(current),
		path.Join(owner.Path, kustFile): manifesttest.Resources(data),
	}
	want := &CLIProperty{Documents: []map[string]any{owner.ownedDocument(tb, current)}}
	consumer := fluxKustomization(&owner, ref)
	key := path.Join(r.command.Entry, owner.Name+".yaml")
	switch mode {
	case heldWorking, heldExternal:
		alternate := r.git.DeepCopy()
		alternate.Namespace, alternate.Spec.Reference = ns, nil
		if mode == heldExternal {
			alternate.Spec.URL = gitURL(ref, "git")
		}
		other := consumer.DeepCopy()
		other.Namespace, other.Spec.Suspend = ns, true
		files[key] = manifesttest.Manifests(consumer, other, alternate)
		r.publishLater(files, manifesttest.YAML(r.git), "", false)
	case heldEmpty:
		consumer.Spec.Path = "./"
		reader.Path = ""
		probe := fluxKustomization(&reader, bootstrap)
		probe.Spec.Path = ""
		files[key] = manifesttest.Manifests(consumer, probe)
		delete(files, path.Join(owner.Path, kustFile))
		r.publishLater(files, manifesttest.YAML(r.git), "", false)
		id := reader.identity()
		want = &CLIProperty{
			Code: 1,
			Stderr: fmt.Sprintf(
				"\n  ✗  %s  %s  flux kustomize generator: failed to decode Kubernetes YAML from %s: %s\n\n  ✗ 1 failed\n",
				id.Kind,
				id.NamespacedName(),
				path.Join(repoToken, broken),
				decodeError,
			),
		}
		owner = reader
	default:
		want.Stderr = r.inheritSource(files, consumer, mode)
		files[path.Join(reader.Path, data)] = manifesttest.YAML(current)
		files[path.Join(reader.Path, kustFile)] = manifesttest.Resources(data)
		want.Documents = []map[string]any{reader.ownedDocument(tb, current)}
		owner = reader
	}
	r.checkout(files, map[string]string{broken: manifesttest.Truncated(current)})
	r.build(&owner, "", want)
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{consumer, owner, r.git, mode}).Raw
	return r.plan, r.want
}

const decodeError = "MalformedYAMLError: yaml: line 1: did not find expected ',' or '}'"

// GenerateHeldPair distinguishes per-source acquisition failures from independent Kustomize decode errors.
func GenerateHeldPair(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty, bool) {
	tb.Helper()
	const (
		related = iota
		reverse
		bootstrap
		credentials
		unknown
		missing
		modes
	)
	r, mode := newTaggedRun(seed), seed%modes
	r.orderReaders(mode == reverse)
	app, peer := r.app, r.peer
	local := gitRepository(r.source, r.git.Spec.URL, nil)
	published := manifesttest.YAML(local)
	publisher := Owner{Name: r.source.Name, Namespace: r.source.Namespace}
	docs := []map[string]any{publisher.ownedDocument(tb, local)}
	files, dirty := map[string]string{}, map[string]string{}
	errors := []string{r.malformed(&app, files, dirty)}
	second, key := r.remote, path.Join(r.command.Entry, r.remote.Name+".yaml")
	var warning, block, reason string
	switch mode {
	case related, reverse:
		r.git.Spec.Reference = nil
		published = manifesttest.Manifests(local, r.git)
		docs = append(docs, publisher.ownedDocument(tb, r.git))
		warning = aliasNotice(r.source, second)
	case bootstrap:
		second.Name, second.Namespace = system, system
	case credentials:
		second.Kind = sourcev1.OCIRepositoryKind
		origin := ChartOrigin{Source: second, Name: r.source.Name, Versions: []string{r.app.Name}}
		registryCredentials(tb, r.plan, origin.host())
		oci := origin.ociRepository()
		oci.Spec.SecretRef = &meta.LocalObjectReference{Name: r.source.Name}
		files[key] = manifesttest.Manifests(
			oci,
			manifesttest.ExternalSecret(second.Namespace, r.source.Name, r.source.Name),
		)
		reason = "secret " + path.Join(second.Namespace, r.source.Name) + " not found"
	case unknown:
		r.git.Spec.Reference, r.git.Spec.URL = nil, gitURL(second, "git")
		files[key] = manifesttest.YAML(r.git)
		reason = "clone git repository: repository not found"
	case missing:
		r.git.Spec.Reference.Tag = second.Name
		files[key] = manifesttest.YAML(r.git)
		reason = "fetch revision: couldn't find remote ref: " + plumbing.NewTagReferenceName(second.Name).String()
		warning = "\n  ⚠ warnings (1)" + missingTag(second, second.Name) + "\n"
	}
	if reason != "" {
		block = " · 1 blocked"
		errors = append(
			errors,
			fmt.Sprintf(
				"  ✗  %s  %s  %s\n         blocks %s\n",
				second.Kind,
				second.NamespacedName(),
				reason,
				peer.identity().NamespacedName(),
			),
		)
	} else {
		errors = append(errors, r.malformed(&peer, files, dirty))
	}
	slices.Sort(errors)
	files[path.Join(r.command.Entry, app.Name+".yaml")] = manifesttest.Manifests(
		fluxKustomization(&app, r.source),
		fluxKustomization(&peer, second),
	)
	r.publishLater(files, published, "", false)
	r.checkout(files, dirty)
	r.build(
		nil,
		"",
		&CLIProperty{
			Code:      1,
			Documents: docs,
			Stderr:    "\n" + strings.Join(errors, "") + warning + "\n  ✗ 2 failed" + block + "\n",
		},
	)
	if mode == credentials {
		r.configureRegistry()
	}
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{app, peer, second, mode}).Raw
	return r.plan, r.want, mode == missing || mode == unknown
}

func (r *sourceRun) inheritSource(files map[string]string, consumer *kustomizev1.Kustomization, mode uint64) string {
	owner, reader := r.app, r.peer
	bootstrap, ref := r.source, r.remote
	bootstrap.Name, bootstrap.Namespace = system, system
	key := path.Join(r.command.Entry, owner.Name+".yaml")
	data := r.source.Name + ".yaml"
	ns := reader.Namespace + "-" + owner.Name
	warning := ""
	entry := Owner{Name: r.source.Name + "-" + owner.Name, Namespace: owner.Namespace, Path: owner.Name}
	claim := Owner{
		Name:      owner.Name + "-" + r.source.Name,
		Namespace: owner.Namespace,
		Path:      path.Join(entry.Path, reader.Name),
	}
	publisher := fluxKustomization(&claim, bootstrap)
	publisher.Spec.TargetNamespace = ns
	files[key] = manifesttest.Manifests(fluxKustomization(&entry, bootstrap), fluxKustomization(&reader, bootstrap))
	files[path.Join(entry.Path, kustFile)] = manifesttest.Resources(path.Join(reader.Name, data))
	files[path.Join(claim.Path, kustFile)] = manifesttest.Resources(data)
	consumer.Namespace, consumer.Spec.Suspend = "", true
	target := ""
	switch mode {
	case heldTagged:
		r.git.Namespace = ns
	case heldExplicit, heldImplicit:
		if mode == heldExplicit {
			consumer.Spec.SourceRef.Namespace = owner.Namespace
			ns = owner.Namespace
		}
		ref.Namespace = ns
		r.git.Name, r.git.Namespace, r.git.Spec.Reference = r.source.Name, r.source.Namespace, nil
		warning = aliasNotice(r.source, ref)
	case heldRelocated:
		r.git.Namespace, target = "", ns
	case heldForeign:
		r.git.Namespace, target = "", owner.Namespace
		r.git.Spec.URL = gitURL(ref, "git")
		r.git.Spec.Reference = nil
	}
	files[path.Join(claim.Path, data)] = manifesttest.YAML(consumer)

	r.publishLater(files, manifesttest.Manifests(publisher, r.git), target, true)
	return warning
}

func (r *sourceRun) malformed(owner *Owner, files, dirty map[string]string) string {
	current := manifesttest.ConfigMap(owner.Namespace, r.source.Name, nil)
	data := r.source.Name + ".yaml"
	file := path.Join(owner.Path, data)
	files[file] = manifesttest.YAML(current)
	files[path.Join(owner.Path, kustFile)] = manifesttest.Resources(data)
	dirty[file] = manifesttest.Truncated(current)
	id := owner.identity()
	return fmt.Sprintf(
		"  ✗  %s  %s  kustomize build ./%s: accumulating resources: accumulating resources from '%s': %s in File: %s\n",
		id.Kind,
		id.NamespacedName(),
		owner.Path,
		data,
		decodeError,
		data,
	)
}

func (r *sourceRun) orderReaders(reverse bool) {
	app, peer := &r.app, &r.peer
	reversed := (app.Path < peer.Path) != (app.Name < peer.Name)
	if reversed != reverse {
		app.Path, peer.Path = peer.Path, app.Path
	}
}
