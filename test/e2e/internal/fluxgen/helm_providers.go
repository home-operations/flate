package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func dataDocuments(kind, namespace string, inputs map[string]map[string]string) string {
	docs := make([]runtime.Object, 0, len(inputs))
	for _, name := range slices.Sorted(maps.Keys(inputs)) {
		data := inputs[name]
		if kind == manifest.KindSecret {
			docs = append(docs, &corev1.Secret{Name: name, Namespace: namespace, StringData: data})
		} else {
			docs = append(docs, manifesttest.ConfigMap(namespace, name, data))
		}
	}
	return manifesttest.Manifests(docs...)
}

const (
	mixedKeys = iota
	missingKey
	allKeysRequired
	oneKeyRequested
	producedKey
	onlyMissing
	unreadableFirst
	unreadableLast
	multipleMissing
	readable
)

const cachedValues = readable + 1 + allKeysRequired + 1

// ValueInputLayouts includes both kinds for independently readable and missing keys.
const ValueInputLayouts = cachedValues + 1

// GenerateValueInputs varies individual keys while holding the provider and chart fixed.
func GenerateValueInputs(overlap bool) func(testing.TB, uint64) (*testfixture.Generated, []CLIProperty) {
	return func(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
		tb.Helper()
		r := newReleaseRun(seed)
		mode := seed % ValueInputLayouts
		kind := manifest.KindSecret
		if mode > readable && mode != cachedValues {
			mode -= readable + 1
			kind = manifest.KindConfigMap
		}
		if overlap || mode == readable {
			mode, kind = readable, manifest.KindConfigMap
		}
		output := r.source.Name
		if overlap {
			output = r.peer.Name
		}
		r.valueInputs(kind, mode, output)
		return r.plan, r.want
	}
}

func (r *releaseRun) keyChart(output string, keys []string) map[string]string {
	expected := map[string]string{}
	expressions := map[string]string{}
	r.chart.Values = map[string]any{}
	for _, key := range keys {
		expected[key] = r.source.Name
		r.chart.Values[key] = r.source.Name
		expressions[key] = fmt.Sprintf("{{ index .Values %q }}", key)
	}
	cm := manifesttest.ConfigMap(r.release.Namespace, output, expressions)
	r.chart.Templates[0].Data = []byte(manifesttest.YAML(cm))
	return expected
}

func (r *releaseRun) valueInputs(kind string, mode uint64, output string) {
	id, name := r.id(), r.peer.Name
	locked, plain, empty, other := id.Name, r.peer.Name, r.source.Name, id.Namespace
	keys := []string{locked, plain, empty, other}
	expected := r.keyChart(output, keys)
	r.release.Spec.Values = nil
	ref := func(name, key string) helmv2.ValuesReference {
		return helmv2.ValuesReference{Kind: kind, Name: name, ValuesKey: key, TargetPath: key}
	}
	refs := []helmv2.ValuesReference{ref(name, locked)}
	data := map[string]string{locked: encryptedValue([]byte(r.value), id.Namespace, name)}
	reason := fmt.Sprintf("key %q is SOPS-encrypted and unreadable", locked)
	var missing []string
	switch mode {
	case cachedValues:
		r.chart.Values[other], expected[other] = r.value, r.value
	case readable:
		data[locked], expected[locked] = r.value, r.value
	case mixedKeys, allKeysRequired:
		data[plain], data[empty] = r.peer.Name, ""
		expected[plain], expected[empty] = data[plain], ""
		refs = append(refs, ref(name, plain), ref(name, empty))
		if mode == allKeysRequired {
			refs = append(refs, ref(id.Name, other))
		}
	case oneKeyRequested:
		data[plain], data[empty] = r.peer.Name, data[locked]
		r.command.cache = ""
	case producedKey:
		reason = fmt.Sprintf(
			"cannot read key %q offline because the input is produced in the cluster with unknown data",
			locked,
		)
	case missingKey:
		delete(data, locked)
	case onlyMissing, multipleMissing, unreadableFirst, unreadableLast:
		missing = []string{id.Name}
		if mode == multipleMissing {
			missing = append(missing, r.source.Name)
		}
		if mode == onlyMissing || mode == multipleMissing {
			refs = nil
		}
		for i, absent := range missing {
			refs = append(refs, ref(absent, keys[i+1]))
		}
		if mode == unreadableLast {
			slices.Reverse(refs)
		}
	}
	r.release.Spec.ValuesFrom = refs
	r.writeProvider(kind, mode, data)
	if mode == readable {
		notice := persistenceNotice()
		if output == name {
			const conflict = "[%s] %s %s: conflicting producers; using %[4]s\n      %[5]s, %[4]s"
			notice = persistenceNotice(
				fmt.Sprintf(
					conflict,
					manifest.WarnConflictingProducers,
					kind,
					id.Namespace+"/"+name,
					r.peer.identity(),
					id,
				),
			)
		}
		r.build(
			nil,
			"",
			&CLIProperty{Stderr: notice, Documents: []map[string]any{configMapModel(id, output, expected)}},
		)
		return
	}
	r.valueChecks(mode, missing, expected, reason)
}

func (r *releaseRun) writeProvider(kind string, mode uint64, data map[string]string) {
	id, name := r.id(), r.peer.Name
	r.plan.Schema.Source.Choices = manifesttest.JSON(r.release).Raw
	input := dataDocuments(kind, id.Namespace, map[string]map[string]string{name: data})
	if mode == producedKey {
		input = manifesttest.YAML(manifesttest.ExternalSecret(id.Namespace, r.source.Name, name))
	}
	parent := fluxKustomization(&r.peer, r.source)
	decl, file := id.Name+".yaml", name+".yaml"
	files := r.files()
	if mode == cachedValues {
		sibling := valueChart(id.Name, id.Namespace, r.chart.Metadata.Version, false)
		sibling.Values = map[string]any{providerValue: r.value}
		folder := path.Join(chartutil.ChartsDir, sibling.Name())
		release := testutil.HelmRelease(r.source.Name, id.Namespace, folder, r.source)
		files[path.Join(r.command.Entry, file)] = input
		files[path.Join(r.command.Entry, release.Name+".yaml")] = manifesttest.YAML(release)
		writeChart(files, folder, sibling)
		r.plan.Schema.Commits = nil
		base := writeComparison(r.plan, Committed, r.command.Entry, func(side Side) map[string]string {
			if side == Head {
				return files
			}
			original := maps.Clone(files)
			values := maps.Clone(r.chart.Values)
			values[id.Namespace] = r.source.Name
			original[path.Join(r.release.Spec.Chart.Spec.Chart, chartutil.ValuesfileName)] = manifesttest.YAML(values)
			return original
		})
		scenario := &r.plan.Schema.Case
		scenario.Setup = []testfixture.Operation{*base.prepare}
		scenario.ReuseCache = true
		return
	}
	files[path.Join(r.command.Entry, decl)] = manifesttest.Manifests(localGitRepository(r.source), parent)
	files[path.Join(r.peer.Path, kustFile)] = manifesttest.Resources(decl, file)
	files[path.Join(r.peer.Path, decl)] = manifesttest.YAML(r.release)
	files[path.Join(r.peer.Path, file)] = input
	copyFiles(r.plan.Files, repository, files)
}

func (r *releaseRun) valueChecks(mode uint64, missing []string, expected map[string]string, reason string) {
	id, ref := r.id(), r.release.Spec.ValuesFrom[0]
	kind, name, locked := ref.Kind, r.peer.Name, id.Name
	warning := omittedValue(id, kind, name, reason)
	if len(missing) > 0 {
		var warnings []string
		if mode == unreadableFirst || mode == unreadableLast {
			warnings = append(warnings, warning)
		}
		r.blockedValues(missing, warnings)
		return
	}
	build := func(warnings ...string) *CLIProperty {
		notice := persistenceNotice(warnings...)
		if r.command.cache == "" {
			notice = warningNotice(warnings...)
		}
		return &CLIProperty{Stderr: notice, Documents: []map[string]any{configMapModel(id, r.source.Name, expected)}}
	}
	want := build(warning)
	switch mode {
	case cachedValues:
		inv := r.build(nil, "", want)
		inv.Argv = append(inv.Argv, baseFlag+"=@@commit:"+baseCommit+"@@")
		return
	case allKeysRequired:
		want = build(requiredOmission("", id, kind, id.Name), warning)
	case missingKey:
		want = r.failure(fmt.Sprintf("valuesFrom %s %s/%s key %q not found", kind, id.Namespace, name, locked))
	}
	if mode != allKeysRequired {
		r.build(nil, "", want)
	}
	if mode != mixedKeys || kind == manifest.KindConfigMap {
		allowed := kind
		if mode == mixedKeys {
			allowed = manifest.KindSecret
		}
		inv := r.build(nil, "", want)
		inv.Argv = append(inv.Argv, "--allow-missing-kinds", allowed)
	}
	if mode != producedKey && mode != mixedKeys {
		file := name + ".yaml"
		supplied := map[string]map[string]string{name: {locked: id.Name}}
		expected[locked] = id.Name
		var notices []string
		if mode == allKeysRequired {
			supplied[id.Name] = map[string]string{id.Namespace: id.Name}
			expected[id.Namespace] = id.Name
			var collisions []string
			for _, key := range []string{r.peer.Name, r.source.Name} {
				supplied[name][key] = id.Name
				collisions = append(
					collisions,
					fmt.Sprintf("%s/%s/%s: %s (%s)", kind, id.Namespace, name, key, path.Join(repoToken, file)),
				)
			}
			slices.Sort(collisions)
			notices = append(
				notices,
				precedenceWarning(collisions),
			)
		}
		r.plan.Files[path.Join(repository, file)] = dataDocuments(kind, id.Namespace, supplied)
		inv := r.build(nil, "", build(notices...))
		inv.Argv = append(inv.Argv, supplyFlag, path.Join(repoToken, file))
	}
}

func (r *releaseRun) blockedValues(missing, warnings []string) {
	id := r.id()
	var rows strings.Builder
	slices.Sort(missing)
	reasons := make([]string, 0, len(missing))
	for _, name := range missing {
		input := id.Namespace + "/" + name
		fmt.Fprintf(
			&rows,
			"\n  ✗  %s  %s  not found\n         required by %s",
			manifest.KindSecret,
			input,
			id.NamespacedName(),
		)
		reasons = append(reasons, input+" (not found)")
	}
	notice := persistenceNotice(warnings...)
	summary := fmt.Sprintf("\n  ✗ %d failed · 1 blocked\n", len(missing))
	r.build(nil, "", &CLIProperty{Code: 1, Stderr: rows.String() + "\n" + notice + summary})
	result := fmt.Sprintf(
		"\n  ⊘  %s  %s  blocked by %s\n\n  ✗ 0 passed · 1 blocked   <DUR>\n",
		id.Kind,
		id.NamespacedName(),
		strings.Join(reasons, ", "),
	)
	r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Code: 1, Stdout: &result, Stderr: notice})
}

func precedenceWarning(collisions []string) string {
	return fmt.Sprintf(
		"[%s] repository data takes precedence over supplied data\n      %s",
		manifest.WarnSuppliedPrecedence,
		strings.Join(collisions, ", "),
	)
}

func requiredOmission(prefix string, id manifest.NamedResource, kind, name string) string {
	return fmt.Sprintf(
		"[%s] %s%s %s: required valuesFrom %s/%s/%s omitted from offline render",
		manifest.WarnOmittedValues, prefix, id.Kind, id.NamespacedName(), kind, id.Namespace, name,
	)
}

func omittedValue(id manifest.NamedResource, kind, name, reason string) string {
	return fmt.Sprintf(
		"[%s] %s %s: valuesFrom %s/%s/%s omitted from offline render: %s; supply a readable document",
		manifest.WarnOmittedValues,
		id.Kind,
		id.NamespacedName(),
		kind,
		id.Namespace,
		name,
		reason,
	)
}
