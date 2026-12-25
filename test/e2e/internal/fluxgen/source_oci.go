package fluxgen

import (
	"compress/gzip"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	"github.com/fluxcd/pkg/apis/meta"
	"helm.sh/helm/v4/pkg/registry"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	orasregistry "oras.land/oras-go/v2/registry"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// GenerateRegistryEntry places a remote reader beside a second local cluster that must remain unreachable.
func GenerateRegistryEntry(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	const (
		local = iota
		root
		_
		neighbor
		shared
		fetched
		fetchedRoot
		both
		added
		removed
		missing
		reset
		switched
		selfApplied
		modes
	)
	r := newSourceRun(seed, sourcev1.OCIRepositoryKind)
	mode := seed % modes
	r.command.cache = repository
	if mode < missing {
		r.plan.Schema.Case.ReuseCache = true
	}
	adjacent := r.peer.Path
	switch mode {
	case root, shared, fetchedRoot, both, added, removed, selfApplied:
		r.peer.Path = ""
	case neighbor:
		r.peer.Path = r.source.Name
	}
	origin := ChartOrigin{Source: r.remote, Name: r.source.Name, Versions: []string{r.app.Name}}
	status := http.StatusForbidden
	switch mode {
	case fetched, fetchedRoot, selfApplied:
		status = http.StatusOK
	case missing, switched:
		status = http.StatusNotFound
	case reset:
		status = 0
	}
	oci := origin.ociRepository()
	reason := ""
	if mode == local {
		oci = nil
	} else {
		reason = r.publishSource(tb, &origin, status)
	}
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{r.app, r.peer, oci, mode}).Raw
	switch mode {
	case selfApplied:
		r.selfAppliedRegistry(oci)
	case added, removed, both:
		r.compareClusters(tb, oci, adjacent, [2]bool{mode != added, mode != removed})
	case switched:
		r.switchRemote(oci, adjacent, reason)
	default:
		r.plan.Schema.Commits = []testfixture.Commit{syncCommit(baseCommit, "", "", 0)}
		r.plan.Schema.Case.Setup = []testfixture.Operation{{Commit: baseCommit}}
		files, doc := r.clusterFiles(oci, adjacent, mode == shared, r.app.Name)
		copyFiles(r.plan.Files, repository, files)
		r.listSource(modeledObject(doc), reason, mode != local, mode == missing)
	}
	if mode != local {
		r.configureRegistry()
	}
	return r.plan, r.want
}

func (r *sourceRun) selfAppliedRegistry(oci *sourcev1.OCIRepository) {
	r.command.Entry, r.command.cache = ".", ""
	r.plan.Schema.Commits = []testfixture.Commit{syncCommit(baseCommit, "", "", 0)}
	r.plan.Schema.Case = syncCase()
	self := r.app
	self.Path, self.Namespace = self.Name, r.source.Namespace
	local, remote := self.Name+".yaml", r.peer.Name+".yaml"
	declaration := r.source.Name + ".yaml"
	dir := path.Join(r.source.Name, self.Name)
	files := map[string]string{
		path.Join(self.Path, kustFile):     manifesttest.Resources(local, remote),
		path.Join(self.Path, local):        manifesttest.YAML(fluxKustomization(&self, r.source)),
		path.Join(self.Path, remote):       manifesttest.YAML(fluxKustomization(&r.peer, r.remote)),
		path.Join(r.source.Name, kustFile): manifesttest.Resources(self.Name),
		path.Join(dir, kustFile):           manifesttest.Resources(declaration),
		path.Join(dir, declaration):        manifesttest.Manifests(localGitRepository(r.source), oci),
		"." + r.value + ".yaml":            manifesttest.YAML(map[string][]string{r.value: {}}),
	}
	copyFiles(r.plan.Files, repository, files)
	doc := configMapModel(r.peer.identity(), r.peer.Name, map[string]string{providerValue: r.value})
	r.build(nil, manifest.KindConfigMap, &CLIProperty{Documents: []map[string]any{doc}})
	peer := fluxKustomization(&r.peer, r.remote)
	r.intervalChange(path.Join(self.Path, remote), peer, r.peer.identity())
}

func (r *cliRun) configureRegistry() {
	for _, step := range r.plan.Schema.Case.Steps {
		if step.Invoke != nil {
			step.Invoke.Argv = append(step.Invoke.Argv, "--registry-config", syncRegistryConfig)
		}
	}
}

func (r *sourceRun) publishSource(tb testing.TB, origin *ChartOrigin, status int) string {
	tb.Helper()
	ref := orasregistry.Reference{Registry: origin.host(), Repository: origin.Name, Reference: origin.Versions[0]}
	if status == http.StatusOK {
		const mode = 0o644
		file := r.peer.Name + ".yaml"
		data := manifesttest.ConfigMap(r.peer.Namespace, r.peer.Name, map[string]string{providerValue: r.value})
		files := map[string]string{
			path.Join(r.peer.Path, kustFile): manifesttest.Resources(file),
			path.Join(r.peer.Path, file):     manifesttest.YAML(data),
		}
		image := testutil.PackImage(tb, nil, testutil.TarGz(tb, files, mode, gzip.BestSpeed))
		serveImage(tb, r.plan, ref, image)
		return ""
	}
	registryCredentials(tb, r.plan, ref.Host())
	key := path.Join(distributionRoot, ref.Repository, manifestRoute, ref.Reference)
	response := testfixture.Response{Host: ref.Host(), Method: http.MethodHead, Path: key, Status: status}
	if status == 0 {
		response.Error = "connection-reset"
	} else {
		response.Body = path.Join(inputsDir, origin.Name)
		r.plan.Files[response.Body] = http.StatusText(status)
	}
	r.plan.Schema.Transport = []testfixture.Response{response}
	switch status {
	case http.StatusNotFound:
		return fmt.Sprintf("resolve %s: %s: not found", ref.Reference, ref.String())
	case http.StatusForbidden:
		response.Method = http.MethodGet
		r.plan.Schema.Transport = append(r.plan.Schema.Transport, response)
		return "machine credential acquisition failed"
	default:
		endpoint := url.URL{Scheme: "https", Host: ref.Host(), Path: key}
		return fmt.Sprintf("resolve %s: Head %q: connection reset by peer", ref.Reference, endpoint.String())
	}
}

func (r *sourceRun) clusterFiles(
	oci *sourcev1.OCIRepository,
	adjacent string,
	shared bool,
	value string,
) (map[string]string, *corev1.ConfigMap) {
	owner := Owner{Name: r.source.Name, Namespace: r.source.Namespace, Path: r.command.Entry}
	hidden := Owner{Name: r.peer.Name + "-" + r.app.Name, Namespace: r.source.Namespace, Path: adjacent}
	file := r.app.Name + ".yaml"
	visible := manifesttest.ConfigMap(r.app.Namespace, r.app.Name, map[string]string{providerValue: value})
	other := manifesttest.ConfigMap(
		r.peer.Namespace,
		r.peer.Name,
		map[string]string{providerValue: r.peer.Name + "-" + value},
	)
	if shared {
		other.Name = visible.Name
	}
	files := map[string]string{
		path.Join(owner.Path, file): manifesttest.Manifests(
			localGitRepository(r.source),
			fluxKustomization(&owner, r.source),
			fluxKustomization(&r.app, r.source),
		),
		path.Join(path.Dir(owner.Path), hidden.Name, file): manifesttest.YAML(fluxKustomization(&hidden, r.source)),
		path.Join(r.app.Path, file):                        manifesttest.YAML(visible),
		path.Join(hidden.Path, kustFile):                   manifesttest.Resources(file),
		path.Join(hidden.Path, file):                       manifesttest.YAML(other),
	}
	entries := []string{file}
	if oci != nil {
		imported := r.peer.Name + ".yaml"
		entries = append(entries, imported)
		files[path.Join(r.app.Path, imported)] = manifesttest.Manifests(oci, fluxKustomization(&r.peer, r.remote))
	}
	files[path.Join(r.app.Path, kustFile)] = manifesttest.Resources(entries...)
	visible.Labels = ownerLabels(r.app.identity())
	return files, visible
}

func (r *sourceRun) listSource(doc map[string]any, reason string, external, repeat bool) {
	names := []string{r.source.Name, r.app.Name}
	want := CLIProperty{}
	if external {
		names = append(names, r.peer.Name)
	}
	if reason != "" {
		want.Code, want.Stderr = 1, r.blockedSource("", reason)
	}
	slices.Sort(names)
	want.Stdout = new(strings.Join(names, "\n") + "\n")
	r.command.Target, r.command.cache = "ks", getVerb
	reads := 1
	if repeat {
		reads++
	}
	for range reads {
		step := r.command.step(getVerb, cliScope{})
		step.Invoke.Argv = append(step.Invoke.Argv, "--output", cliNameKey)
		r.invoke(step, &want)
	}
	want.Stdout = nil
	want.Documents = []map[string]any{doc}
	if external && reason == "" {
		want.Documents = append(
			want.Documents,
			configMapModel(r.peer.identity(), r.peer.Name, map[string]string{providerValue: r.value}),
		)
	}
	r.command.Target, r.command.cache = "", buildVerb
	r.build(nil, manifest.KindConfigMap, &want)
}

func (r *sourceRun) blockedSource(side, reason string, warnings ...string) string {
	notice := ""
	if r.command.cache != "" {
		notice = persistenceNotice(warnings...)
	}
	if side != "" {
		side += " snapshot: "
	}
	return blockedRow(side, reason, r.remote, r.peer.identity()) + notice + blockedSummary
}

func blockedRow(prefix, reason string, source, owner manifest.NamedResource) string {
	return fmt.Sprintf(
		"\n  ✗  %[1]s%[2]s  %[3]s  %[4]s\n         %[1]sblocks %[5]s\n",
		prefix,
		source.Kind,
		source.NamespacedName(),
		reason,
		owner.NamespacedName(),
	)
}

func (r *sourceRun) compareClusters(tb testing.TB, oci *sourcev1.OCIRepository, adjacent string, present [2]bool) {
	tb.Helper()
	var docs [2]map[string]any
	var exits [2]int
	comparison := writeComparison(r.plan, Committed, r.command.Entry, func(side Side) map[string]string {
		i := int(side - Base)
		source := oci
		if !present[i] {
			source = nil
		} else {
			exits[i] = 1
		}
		files, doc := r.clusterFiles(source, adjacent, false, []string{r.app.Name, r.value}[i])
		docs[i] = modeledObject(doc)
		return files
	})
	r.plan.Schema.Case.Setup = []testfixture.Operation{*comparison.prepare}
	delta := testutil.UnifiedResource(tb, r.app.Path, docs[0], docs[1])
	want := &CLIProperty{Stdout: &delta}
	switch {
	case !present[0]:
		want.Code, want.Stderr = 1, r.blockedSource(sideCurrent, "machine credential acquisition failed")
	case !present[1]:
		want.Code, want.Stderr = 1, r.blockedSource(sideOrig, "machine credential acquisition failed")
	default:
		want.Stderr = persistenceNotice(externalSnapshotWarnings(r.peer.identity(), r.remote)...)
	}
	for _, target := range []string{allTarget, ""} {
		r.command.Target = target
		step := r.command.diff(comparison, diffVerb)
		step.Invoke.ProbeExits = exits
		step.Invoke.Argv = append(
			step.Invoke.Argv,
			"--"+skipKindsFlag,
			strings.Join([]string{r.source.Kind, r.remote.Kind, manifest.KindKustomization}, ","),
		)
		r.invoke(step, want)
	}
}

func (r *sourceRun) switchRemote(oci *sourcev1.OCIRepository, adjacent, reason string) {
	remote, _ := r.clusterFiles(oci, adjacent, false, r.app.Name)
	local, _ := r.clusterFiles(oci, adjacent, false, r.app.Name)
	local[path.Join(r.app.Path, r.peer.Name+".yaml")] = manifesttest.Manifests(
		oci,
		fluxKustomization(&r.peer, r.source),
	)
	comparison := directoryComparison(r.plan, r.command.Entry, remote, local)
	r.command.Target = "ks"
	consumer := r.peer.identity()
	from, to := r.remote, r.source
	for i, side := range []string{sideOrig, sideCurrent} {
		field := func(key, old, value string) string {
			return fmt.Sprintf(
				"\nspec.sourceRef.%s  (%s/%s/%s)\n  ± value change\n    - %s\n    + %s\n",
				key,
				kustomizev1.GroupVersion.String(),
				consumer.Kind,
				consumer.NamespacedName(),
				old,
				value,
			)
		}
		delta := field("kind", from.Kind, to.Kind) + field(cliNameKey, from.Name, to.Name) + "\n"
		warning := fmt.Sprintf(
			"[%s] %s %s: 1 object not rendered on the %s side; diff suppressed (dependencies failed: %s: %s)",
			manifest.WarnDiffSuppressed,
			consumer.Kind,
			consumer.NamespacedName(),
			side,
			r.remote,
			reason,
		)
		want := &CLIProperty{Code: 1, Stdout: &delta, Stderr: r.blockedSource(side, reason, warning)}
		step := r.command.diff(comparison, "")
		step.Invoke.ProbeExits = [2]int{1 - i, i}
		r.invoke(step, want)
		from, to = to, from
		r.command.root = baselineToken
		comparison.flag = "--path-orig=" + path.Join(repoToken, r.command.Entry)
	}
}

// GenerateMissingChartInput checks diagnostics on the release that owns an inline chart source.
func GenerateMissingChartInput(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newSourceRun(seed, sourcev1.OCIRepositoryKind)
	r.plan.Schema.Commits = []testfixture.Commit{syncCommit(baseCommit, "", "", 0)}
	r.plan.Schema.Case = syncCase()
	id := testutil.HelmReleaseID(r.app.Namespace, r.app.Name)
	hr := &helmv2.HelmRelease{Name: id.Name, Namespace: id.Namespace}
	hr.Spec.Interval.Duration = time.Minute
	// An absent transport reference stops acquisition before the registry client is configured.
	spec := sourcev1.OCIRepositorySpec{
		URL:            (&url.URL{Scheme: registry.OCIScheme, Host: r.remote.Name + ".invalid", Path: id.Name}).String(),
		Reference:      &sourcev1.OCIRepositoryRef{Tag: r.peer.Name},
		ProxySecretRef: &meta.LocalObjectReference{Name: r.source.Name},
	}
	hr.Spec.Chart = &helmv2.HelmChartTemplate{
		Kind: sourcev1.OCIRepositoryKind,
		Spec: helmv2.HelmChartTemplateSpec{OCIRepositorySpec: spec},
	}
	cmd := &r.command
	cmd.Format, cmd.cache = jsonFormat, repository
	list := path.Join(cmd.Entry, kustFile)
	name := id.Name + ".yaml"
	base := map[string]string{list: manifesttest.Resources()}
	head := map[string]string{list: manifesttest.Resources(name), path.Join(cmd.Entry, name): manifesttest.YAML(hr)}
	route := directoryComparison(r.plan, cmd.Entry, base, head)
	generated := hr.GetHelmChartTemplateReference()
	inventory := chartInventory(
		id,
		manifest.NamedResource{Kind: generated.Kind, Name: generated.Name, Namespace: generated.Namespace},
		"",
		spec.Reference.Tag,
	)
	inventory["releaseName"] = id.Name
	missing := r.source.NamespacedName()
	warning := func(prefix string) string {
		return persistenceNotice(
			fmt.Sprintf(
				"[%s] %s%s %s: secret %s not found",
				manifest.WarnSourceCredentialsUnavailable,
				prefix,
				id.Kind,
				id.NamespacedName(),
				missing,
			),
		)
	}
	msg := warning("")
	declaration := modeledObject(hr)
	r.build(nil, "", &CLIProperty{Documents: []map[string]any{declaration}, Stderr: msg})
	r.invoke(cmd.get(), &CLIProperty{Documents: []map[string]any{inventory}, Stderr: msg})
	reason := fmt.Sprintf("chart source %s skipped: secret %s not found", id, missing)
	report := fmt.Sprintf(
		"\n  ‒  %s  %s  %s\n\n  ✓ 0 passed · 1 skipped   <DUR>\n",
		id.Kind,
		id.NamespacedName(),
		reason,
	)
	r.invoke(cmd.step(testVerb, cmd.Scope), &CLIProperty{Stdout: &report, Stderr: msg})
	delta := testutil.UnifiedResource(tb, cmd.Entry, nil, declaration)
	r.invoke(cmd.diff(route, diffVerb), &CLIProperty{Stdout: &delta, Stderr: warning(sideCurrent + " snapshot: ")})
	for _, s := range r.plan.Schema.Case.Steps {
		s.Invoke.Argv = append(s.Invoke.Argv, "--allow-missing-kinds", manifest.KindSecret)
	}
	return r.plan, r.want
}
