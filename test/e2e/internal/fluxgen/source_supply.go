package fluxgen

import (
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"maps"
	"net/url"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	revisionSupply = iota
	externalReader
	copiedCheckout
	copiedEdit
	externalTree
	noOrigin
	foreignOrigin
	sameOrigin
	distinctOrigins
	linkedOrigin
	nestedOrigin
	// SourceSupplyLayouts varies the origin and availability of each directory.
	SourceSupplyLayouts
)

// GenerateSourceSupply checks scope and precedence across a pair of local source revisions.
func GenerateSourceSupply(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty, bool) {
	tb.Helper()
	r := newSourceRun(seed, sourcev1.GitRepositoryKind)
	r.command.cache = repository
	r.git.Spec.URL = gitURL(r.remote, "https")
	switch mode := seed % SourceSupplyLayouts; mode {
	case externalReader:
		r.externalSelection(tb)
	case revisionSupply:
		r.suppliedRevision(tb)
	default:
		r.directoryOrigins(tb, mode)
	}
	return r.plan, r.want, true
}

// GenerateSourceCredential fetches a repository that publishes its own supplied SSH Secret.
func GenerateSourceCredential(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty, bool) {
	tb.Helper()
	r := newSourceRun(seed, sourcev1.GitRepositoryKind)
	r.command.cache = repository
	git := r.git
	git.Spec.URL = sshAddress(tb, git.Spec.URL)
	git.Spec.SecretRef = &meta.LocalObjectReference{Name: r.peer.Name}
	publishGit(r.plan, git, plumbing.NewBranchReferenceName(r.app.Name), nil)

	// SSH inputs must parse before the file-backed transport can load the fixture.
	endpoint, err := url.Parse(git.Spec.URL)
	assert.NoError(tb, err)
	keySeed := sha256.Sum256([]byte(git.Spec.URL))
	key := ed25519.NewKeyFromSeed(keySeed[:])
	der, err := x509.MarshalPKCS8PrivateKey(key)
	assert.NoError(tb, err)
	public, err := ssh.NewPublicKey(key.Public())
	assert.NoError(tb, err)
	auth := &corev1.Secret{
		Name: git.Spec.SecretRef.Name, Namespace: git.Namespace,
		StringData: map[string]string{
			"identity":    string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
			"known_hosts": knownhosts.Line([]string{endpoint.Host}, public),
		},
	}
	file := auth.Name + ".yaml"
	entry := path.Join(repository, r.pinnedEntry(r.app.Name))
	s := &r.plan.Schema
	s.Inputs = inputsDir
	s.Commits = append(s.Commits, syncCommit(baseCommit, "", "", 0))
	r.plan.Files[entry] = manifesttest.Manifests(
		localGitRepository(r.source), git, fluxKustomization(&r.peer, r.remote), fluxKustomization(&r.app, r.remote),
	)
	secret := manifesttest.YAML(auth)
	r.plan.Files[path.Join(inputsDir, file)] = secret
	workload := manifesttest.ConfigMap(r.app.Namespace, r.app.Name, map[string]string{providerValue: r.value})
	copyFiles(r.plan.Files, git.Name, map[string]string{
		path.Join(r.peer.Path, kustFile): manifesttest.Resources(file),
		path.Join(r.peer.Path, file):     secret,
		path.Join(r.app.Path, kustFile):  manifesttest.Resources(file),
		path.Join(r.app.Path, file):      manifesttest.YAML(workload),
	})
	input := path.Join(inputsToken, file)
	overrides := slices.Sorted(maps.Keys(auth.StringData))
	for i, field := range overrides {
		overrides[i] = fmt.Sprintf("%s/%s/%s: %s (%s)", manifest.KindSecret, auth.Namespace, auth.Name, field, input)
	}
	stdout := cliModelYAML(tb, r.app.ownedDocuments(tb, workload))
	r.invokeSupplied(r.command.step(buildVerb, cliScope{}), stdout, input, overrides...)
	return r.plan, r.want, true
}

func (r *sourceRun) suppliedRevision(tb testing.TB) {
	tb.Helper()
	publishGit(r.plan, r.git, plumbing.NewBranchReferenceName(r.app.Name), nil)
	s := &r.plan.Schema
	s.Inputs = inputsDir
	file := r.source.Name + ".yaml"
	input := path.Join(inputsToken, file)
	config := manifesttest.ConfigMap(r.source.Namespace, r.source.Name, map[string]string{substitutionKey: r.peer.Name})
	r.plan.Files[path.Join(inputsDir, file)] = manifesttest.YAML(config)
	config.Data[substitutionKey] = r.value
	reader := fluxKustomization(&r.app, r.remote)
	reader.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, r.source.Name)
	var docs [2]map[string]any
	for i, revision := range []string{r.app.Name, r.peer.Name} {
		data := map[string]string{providerValue: revision, substitutionKey: "${" + substitutionKey + "}"}
		cm := manifesttest.ConfigMap(r.app.Namespace, r.app.Name, data)
		remote := map[string]string{
			path.Join(r.app.Path, kustFile): manifesttest.Resources(file),
			path.Join(r.app.Path, file):     manifesttest.YAML(cm),
		}
		if i == 0 {
			copyFiles(r.plan.Files, r.git.Name, remote)
		} else {
			r.remoteRevision(revision, remote)
		}
		data[substitutionKey] = r.value
		docs[i] = r.app.ownedDocument(tb, cm)
	}
	route := writeComparison(r.plan, Committed, r.command.Entry, func(side Side) map[string]string {
		revision := r.app.Name
		if side == Head {
			revision = r.peer.Name
		}
		entry := r.pinnedEntry(revision)
		return map[string]string{entry: manifesttest.Manifests(localGitRepository(r.source), r.git, reader, config)}
	})
	s.Case.Setup = []testfixture.Operation{*route.prepare}
	delta := testutil.UnifiedResource(tb, r.app.Path, docs[0], docs[1])
	collision := fmt.Sprintf(
		"%s/%s/%s: %s (%s)",
		manifest.KindConfigMap,
		config.Namespace,
		config.Name,
		substitutionKey,
		input,
	)
	r.invokeSupplied(r.command.diff(route, diffVerb), delta, input, collision)
}

func (r *sourceRun) pinnedEntry(revision string) string {
	hash := "@@commit:" + revision + "@@"
	r.git.Spec.Reference = &sourcev1.GitRepositoryRef{Commit: hash}
	entry := path.Join(r.command.Entry, revision+".yaml")
	token := testfixture.Token{File: path.Join(repository, entry), Sentinel: hash, Value: hash}
	r.plan.Schema.Tokens = append(r.plan.Schema.Tokens, token)
	return entry
}

func (r *sourceRun) invokeSupplied(step testfixture.Step, stdout, input string, collisions ...string) {
	want := &CLIProperty{Stdout: &stdout, Stderr: persistenceNotice(precedenceWarning(collisions))}
	inv := r.invoke(step, want)
	inv.Argv = append(inv.Argv, supplyFlag, input, "--git-depth", "0")
}

func (r *sourceRun) externalSelection(tb testing.TB) {
	tb.Helper()
	r.peer.Namespace = r.peer.Name
	r.remote.Namespace = r.peer.Namespace
	r.git.Namespace = r.remote.Namespace
	file := r.peer.Name + ".yaml"
	files := map[string]string{
		path.Join(r.command.Entry, kustFile): manifesttest.Resources(file),
		path.Join(r.command.Entry, file): manifesttest.Manifests(
			localGitRepository(r.source),
			r.git,
			fluxKustomization(&r.app, r.source),
			fluxKustomization(&r.peer, r.remote),
		),
		path.Join(r.app.Path, kustFile): manifesttest.Resources(file),
	}
	var docs [2]map[string]any
	makeTree := func(side int, value string) map[string]string {
		current := maps.Clone(files)
		cm := manifesttest.ConfigMap(r.app.Namespace, r.app.Name, map[string]string{providerValue: value})
		current[path.Join(r.app.Path, file)] = manifesttest.YAML(cm)
		docs[side] = r.app.ownedDocument(tb, cm)
		return current
	}
	route := directoryComparison(r.plan, r.command.Entry, makeTree(0, r.app.Name), makeTree(1, r.value))
	delta := testutil.UnifiedResource(tb, r.app.Path, docs[0], docs[1])
	warnings := externalSnapshotWarnings(r.peer.identity(), r.remote)
	notice := persistenceNotice(warnings...)
	cmd := r.command
	cmd.Target = "ks"
	remote := cliScope{Name: r.peer.Name}
	absent := selectionMiss(manifest.KindKustomization, r.peer.Name, true, warnings...)
	emit := func(scope cliScope, want *CLIProperty, extra ...string) {
		cmd.Scope = scope
		inv := r.invoke(cmd.diff(route, diffVerb), want)
		if scope.Name == "" || scope.Name == r.peer.Name && scope.Namespace != r.app.Namespace {
			inv.ProbeExits = [2]int{1, 1}
			if want.Code != 0 {
				failure := fmt.Sprintf(
					"\n  ✗  %s  %s  fetch revision: repository not found\n         blocks %s\n%s\n  ✗ 1 failed · 1 blocked\n",
					r.remote.Kind,
					r.remote.NamespacedName(),
					r.peer.identity().NamespacedName(),
					persistenceNotice(),
				)
				report := testfixture.BuildReport{Stdout: "[]\n", Stderr: failure}
				inv.RejectionBuilds = [2]testfixture.BuildReport{report, report}
			}
		}
		inv.Argv = append(inv.Argv, extra...)
	}
	emit(remote, absent)
	emit(remote, absent, "--log-level", "error")
	emit(cliScope{}, &CLIProperty{Stdout: &delta, Stderr: notice})
	remote.Namespace = r.peer.Namespace
	emit(remote, &CLIProperty{Stdout: new(""), Stderr: notice})
	remote.Namespace = r.app.Namespace
	emit(remote, selectionMiss(manifest.KindKustomization, r.peer.Name, true))
	emit(cliScope{Name: r.app.Name}, &CLIProperty{Stdout: &delta})
	emit(cliScope{Name: r.value}, selectionMiss(manifest.KindKustomization, r.value, true))
}

func (r *sourceRun) directoryOrigins(tb testing.TB, mode uint64) {
	tb.Helper()
	dir := &r.command
	dir.Target = "ks"
	if mode != nestedOrigin {
		dir.Entry = "."
	}
	r.peer.Namespace = r.app.Namespace
	if r.peer.Name < r.app.Name {
		r.peer, r.app = r.app, r.peer
	}
	fork := r.source
	fork.Name = r.value
	delta, comparison := r.originEdits(tb, mode, dir.Entry, fork)
	s := &r.plan.Schema
	base := &s.Repositories[1]
	switch mode {
	case copiedCheckout, copiedEdit:
		s.Case.Setup = []testfixture.Operation{{NoGit: baseline}}
	case externalTree:
		s.Repositories[0] = fixtureRepository(fork)
		base.Remotes = s.Repositories[0].Remotes
	case noOrigin:
		base.Remotes = nil
	case foreignOrigin, distinctOrigins, linkedOrigin, nestedOrigin:
		base.Remotes = fixtureRepository(fork).Remotes
		base.Linked = mode == linkedOrigin
	}
	app := externalSnapshotWarnings(r.app.identity(), r.source)
	peer := externalSnapshotWarnings(r.peer.identity(), r.source)
	var warnings []string
	switch {
	case mode == copiedCheckout:
		warnings = unchangedWarnings()
	case mode == externalTree:
		warnings = []string{app[0], peer[0], app[1], peer[1]}
	case mode == noOrigin || mode == foreignOrigin:
		warnings = []string{app[0], peer[0]}
	case mode >= sameOrigin:
		warnings = externalSnapshotWarnings(r.externalOwner().identity(), r.remote)
	}
	want := &CLIProperty{Stdout: &delta, Stderr: persistenceNotice(warnings...)}
	inv := r.invoke(dir.diff(comparison, diffVerb), want)
	if mode >= sameOrigin || mode == externalTree {
		inv.ProbeExits = [2]int{1, 1}
	} else if mode == noOrigin || mode == foreignOrigin {
		inv.ProbeExits = [2]int{1, 0}
		inv.OutOfScope = []testfixture.OutOfScopeDocument{
			{
				Side:       headCommit,
				APIVersion: corev1.SchemeGroupVersion.String(),
				Kind:       manifest.KindConfigMap,
				Namespace:  r.peer.Namespace,
				Name:       r.peer.Name,
				Reason:     "the unchanged sibling is available only on the current checkout",
			},
		}
	}
	if mode == externalTree {
		another := r.invoke(dir.diff(comparison, diffVerb), want)
		another.ProbeExits = inv.ProbeExits
		another.Argv = append(another.Argv, "--log-level", "error")
		dir.Scope.Namespace = r.value
		r.invoke(dir.diff(comparison, diffVerb), &CLIProperty{Stdout: new("")})
	}
}

func (r *sourceRun) externalOwner() *Owner {
	return &Owner{Name: r.value, Namespace: r.remote.Namespace, Path: path.Join(r.remote.Namespace, r.value)}
}

func (r *sourceRun) originEdits(
	tb testing.TB,
	mode uint64,
	scan string,
	fork manifest.NamedResource,
) (string, comparisonInput) {
	tb.Helper()
	entry := r.command.Entry
	source := localGitRepository(r.source)
	file := source.Name + ".yaml"
	docs := []runtime.Object{source, fluxKustomization(&r.app, r.source), fluxKustomization(&r.peer, r.source)}
	base := map[string]string{
		kustFile:                   manifesttest.Resources(entry),
		path.Join(entry, kustFile): manifesttest.Resources(file),
		path.Join(entry, file):     manifesttest.Manifests(docs...),
	}
	separate := mode >= sameOrigin
	if separate {
		r.remote.Namespace = r.peer.Name
		r.git.Namespace = r.remote.Namespace
		external := r.externalOwner()
		extra := external.Name + ".yaml"
		base[path.Join(entry, extra)] = manifesttest.Manifests(r.git, fluxKustomization(external, r.remote))
		base[path.Join(entry, kustFile)] = manifesttest.Resources(file, extra)
		base[path.Join(external.Path, kustFile)] = manifesttest.Resources(file)
		base[path.Join(external.Path, file)] = manifesttest.YAML(
			manifesttest.ConfigMap(external.Namespace, external.Name, nil),
		)
	}
	head := maps.Clone(base)
	var changes []string
	if mode >= distinctOrigins {
		current := manifesttest.Document(source)
		source.Spec.URL = localGitRepository(fork).Spec.URL
		base[path.Join(entry, file)] = manifesttest.Manifests(docs...)
		changes = append(changes, testutil.UnifiedResource(tb, r.command.Entry, manifesttest.Document(source), current))
	}
	for _, owner := range []*Owner{&r.app, &r.peer} {
		item, index := path.Join(owner.Path, file), path.Join(owner.Path, kustFile)
		cm := manifesttest.ConfigMap(owner.Namespace, owner.Name, map[string]string{providerValue: owner.Name})
		base[index], base[item] = manifesttest.Resources(file), manifesttest.YAML(cm)
		head[index], head[item] = base[index], base[item]
		if mode == copiedCheckout || !separate && owner == &r.peer {
			continue
		}
		old := owner.ownedDocument(tb, cm)
		if mode == noOrigin || mode == foreignOrigin {
			old = nil
		}
		cm.Data[providerValue] = r.value
		head[item] = manifesttest.YAML(cm)
		if mode != externalTree {
			changes = append(changes, testutil.UnifiedResource(tb, owner.Path, old, owner.ownedDocument(tb, cm)))
		}
	}
	return strings.Join(changes, "\n"), directoryComparison(r.plan, scan, base, head)
}
