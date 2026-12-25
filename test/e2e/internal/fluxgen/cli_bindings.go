package fluxgen

import (
	"cmp"
	"fmt"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"testing"
	"text/tabwriter"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const tableFormat = "table"

// BindingLayouts exercises each flag source with and without a later replacement object.
const BindingLayouts = 2 * uint64(optionBindings)

func (r *sourceRun) suppliedFiles(duplicate bool) []string {
	ns := r.app.Namespace
	r.plan.Schema.Inputs = inputsDir
	r.plan.Schema.Case.Directory = inputsToken
	inputs := []string{r.peer.Name + "," + r.app.Name + ".yaml", r.app.Name + ".yaml"}
	config := manifesttest.ConfigMap(ns, r.peer.Name, map[string]string{substitutionKey: r.peer.Name, "OTHER": r.value})
	secret := &corev1.Secret{
		Name:       r.app.Name,
		Namespace:  ns,
		StringData: map[string]string{substitutionKey: r.app.Name},
	}
	r.plan.Files[path.Join(inputsDir, inputs[0])] = manifesttest.Manifests(config)
	r.plan.Files[path.Join(inputsDir, inputs[1])] = manifesttest.Manifests(secret)
	if duplicate {
		inputs = append(inputs, r.peer.Name+".yaml")
		delete(config.Data, "OTHER")
		last := secret.DeepCopy()
		last.StringData[substitutionKey] = r.value
		r.plan.Files[path.Join(inputsDir, inputs[2])] = manifesttest.Manifests(nil, config, secret, last)
	}
	return inputs
}

func (r *sourceRun) boundPackage(side Side, strip string) packageState {
	files := make(map[string]string)
	a := &r.app
	file := r.peer.Name + ".yaml"
	reader := a.substitutionReader(
		files,
		a.Workload.Name,
		kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: r.peer.Name}, file,
	)
	reader.Labels = map[string]string{cliRoleLabel: r.peer.Name}
	reader.Spec.PostBuild.SubstituteFrom = append(
		reader.Spec.PostBuild.SubstituteFrom,
		kustomizev1.SubstituteReference{Kind: manifest.KindSecret, Name: a.Name},
	)
	files[path.Join(r.command.Entry, a.Name+".yaml")] = manifesttest.Manifests(reader)
	object := deployment(a.Workload, a.Namespace, r.value)
	if side == Head {
		object.Spec.Template.Spec.Containers[0].Image = r.peer.Workload.Image
		object.Annotations["generated"] = r.peer.Name
	}
	object.Spec.Replicas = new(int32(side))
	files[path.Join(a.Path, file)] = manifesttest.Manifests(object)
	object.Labels = ownerLabels(a.identity())
	state := packageState{files: files, resource: modeledObject(object)}
	if strip == "--strip-attr" {
		object.Annotations = nil
	} else {
		object.Spec.Replicas = nil
	}
	state.docs = []map[string]any{modeledObject(object)}
	return state
}

func localFileURL(name string) string {
	location := url.URL{Scheme: "file", Path: "/" + name}
	return location.String()
}

func (r *sourceRun) restrictLocal(binding optionBinding) {
	r.git.Spec.URL = localFileURL(r.remote.Name)
	r.command.Entry = path.Join(r.peer.Name, r.command.Entry)
	body := manifesttest.Manifests(r.git, fluxKustomization(&r.peer, r.remote))
	for _, root := range []string{repository, baseline} {
		r.plan.Files[path.Join(root, r.command.Entry, r.remote.Name+".yaml")] = body
	}
	reason := fmt.Sprintf(
		"url %q uses a scheme not allowed under egress restriction (only https:// and ssh:// remotes are permitted)",
		r.git.Spec.URL,
	)
	inv := r.build(&r.peer, "", &CLIProperty{Code: 1, Documents: nil, Stderr: r.blockedSource("", reason)})
	binding.set(inv, "--restrict-egress", flagTrue)
}

func groupedDocuments(tb testing.TB, format string, groups []output.DocumentGroup) *string {
	tb.Helper()
	if format == jsonFormat {
		if len(groups) == 1 {
			return jsonOutput(tb, groups[0].Documents)
		}
		return jsonOutput(tb, groups)
	}
	var out strings.Builder
	for i := range groups {
		if len(groups) > 1 {
			fmt.Fprintln(&out, "# Cluster:", groups[i].Cluster)
		}
		out.WriteString(documentStream(tb, groups[i].Documents))
	}
	return new(out.String())
}

func inventoryTable(tb testing.TB, header string, rows []string) string {
	tb.Helper()
	if len(rows) == 0 {
		return ""
	}
	if header == "" {
		return strings.Join(rows, "\n") + "\n"
	}
	const columnGap = 4
	var out strings.Builder
	columns := tabwriter.NewWriter(&out, 0, 0, columnGap, ' ', 0)
	fmt.Fprintln(columns, header)
	fmt.Fprintln(columns, strings.Join(rows, "\n"))
	assert.NoError(tb, columns.Flush())
	return out.String()
}

func inventoryOutput(tb testing.TB, format string, combined bool, groups ...output.DocumentGroup) *string {
	tb.Helper()
	if format == jsonFormat || format == yamlFormat {
		return groupedDocuments(tb, format, groups)
	}
	names := format == cliNameKey
	prefix, separator := "", "\t"
	if names {
		separator = ":"
	}
	if len(groups) > 1 {
		prefix = "CLUSTER\t"
	}
	sections := map[string][]string{}
	for i := range groups {
		group := &groups[i]
		for _, row := range group.Documents {
			kind := manifest.DocKind(row)
			name := fmt.Sprint(row[cliNameKey])
			if combined {
				name = kind + "/" + name
			}
			line := name
			switch {
			case names:
			case kind == manifest.KindKustomization:
				location, _ := row[cliPathKey].(string)
				line = fmt.Sprintf("%s\t%s\t%s", row[cliNamespaceKey], name, cmp.Or(location, "./"))
			default:
				line = fmt.Sprintf(
					"%s\t%s\t%s\t%s\t%s",
					row[cliNamespaceKey],
					name,
					row["chart"],
					row[chartVersionKey],
					row["source"],
				)
			}
			if prefix != "" {
				line = group.Cluster + separator + line
			}
			sections[kind] = append(sections[kind], line)
		}
	}
	owners, releases := sections[manifest.KindKustomization], sections[manifest.KindHelmRelease]
	if names {
		return new(inventoryTable(tb, "", owners) + inventoryTable(tb, "", releases))
	}
	lhs := inventoryTable(tb, prefix+"NAMESPACE\tNAME\tPATH", owners)
	rhs := inventoryTable(tb, prefix+"NAMESPACE\tNAME\tCHART\tVERSION\tSOURCE", releases)
	if lhs != "" && rhs != "" {
		lhs += "\n"
	}
	return new(lhs + rhs)
}

func (r *sourceRun) pathInventory(tb testing.TB, seed uint64) {
	tb.Helper()
	cmd := r.command
	cmd.Entry, cmd.Scope, cmd.root = path.Join(r.source.Name, cmd.Entry), cliScope{}, inputsToken
	root := path.Join(inputsDir, cmd.Entry)
	paths := [...]string{"", "./", "./" + r.app.Path}
	location := paths[seed%uint64(len(paths))]
	app := r.app.declaration(manifest.BootstrapSourceID)
	app.Spec.Path, app.Spec.Suspend = location, seed/uint64(len(paths))&1 != 0
	row := r.app.inventory(manifest.BootstrapSourceID)
	row[cliPathKey] = location
	if app.Spec.Suspend {
		row["suspend"] = true
		if location != "" {
			app.Spec.SourceRef = kustomizev1.CrossNamespaceSourceReference{}
			row[cliSourceRefKey] = cliSourceRef(manifest.NamedResource{Namespace: app.Namespace})
		}
	}
	file := app.Name + ".yaml"
	files := r.plan.Files
	files[path.Join(root, file)] = manifesttest.Manifests(app)
	files[path.Join(root, kustFile)] = manifesttest.Resources(file)
	if location != "" && location != "./" {
		files[path.Join(root, location, file)] = manifesttest.Manifests(
			manifesttest.ConfigMap(app.Namespace, app.Name, nil),
		)
		files[path.Join(root, location, kustFile)] = manifesttest.Resources(file)
	}
	combined := allTarget
	if app.Spec.Suspend {
		combined = ""
	}
	for _, cmd.Target = range []string{"ks", combined} {
		if cmd.Target == "ks" && app.Spec.SourceRef.Kind == "" {
			cmd.Scope.Name = app.Name
		} else {
			cmd.Scope.Name = ""
		}
		for _, cmd.Format = range []string{tableFormat, jsonFormat, yamlFormat, cliNameKey} {
			if cmd.Target != "ks" && cmd.Format == cliNameKey {
				continue
			}
			r.invoke(
				cmd.get(),
				&CLIProperty{
					Stdout: inventoryOutput(
						tb,
						cmd.Format,
						cmd.Target != "ks",
						output.DocumentGroup{Documents: []map[string]any{row}},
					),
				},
			)
		}
	}
}

func (r *sourceRun) selectedInput(binding optionBinding, match bool) *testfixture.Invocation {
	cmd := r.command
	cmd.Sweep.Binding = binding
	cmd.Selector = r.app.Name
	var rows []map[string]any
	if match {
		cmd.Selector = r.peer.Name
		rows = append(rows, r.app.inventory(manifest.BootstrapSourceID))
	}
	return r.invoke(cmd.get(), &CLIProperty{Documents: rows})
}

// GenerateCLIBindings varies supply order and option precedence over the same two snapshots.
func GenerateCLIBindings(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newSourceRun(seed, manifest.KindGitRepository)
	binding := optionBinding(seed) % optionBindings
	duplicate := seed/uint64(optionBindings)&1 != 0
	inputs := r.suppliedFiles(duplicate)
	value, other := r.app.Name, r.value
	strip, key := "--strip-attr", "generated"
	if duplicate {
		strip, key = "--strip-field", "spec.replicas"
		value, other = r.value, "unused"
	}
	before, after := r.boundPackage(Base, strip), r.boundPackage(Head, strip)
	directory := directoryComparison(r.plan, r.command.Entry, after.files, after.files)
	commit := writeComparison(r.plan, Committed, r.command.Entry, func(side Side) map[string]string {
		if side == Head {
			return after.files
		}
		return before.files
	})
	r.plan.Schema.Case.Setup = []testfixture.Operation{*commit.prepare}
	bind := func(inv *testfixture.Invocation) {
		binding.set(inv, supplyFlag, inputs...)
		binding.set(inv, "--strict-substitutions", strconv.FormatBool(binding != overrideEnvironment))
		if binding == overrideEnvironment {
			inv.Env["FLATE_SUPPLY"] = string(os.PathListSeparator)
			if duplicate {
				inv.Env["FLATE_STRICT_SUBSTITUTIONS"] = flagTrue
			}
		}
	}
	config := r.app.substitutedOutput(r.app.Workload.Name, value, other)
	bind(r.build(&r.app, "", &CLIProperty{Documents: []map[string]any{config, after.resource}}))
	bind(r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: passedTests(r.app.identity())}))
	r.command.Target = "ks"
	r.command.Scope = cliScope{Name: r.app.Name, Namespace: r.app.Namespace}
	bind(r.selectedInput(binding, duplicate))
	for _, route := range []comparisonInput{directory, commit} {
		flag, value, _ := strings.Cut(route.flag, "=")
		var expected CLIProperty
		var format string
		if flag == baseFlag {
			format = jsonFormat
			expected = CLIProperty{Before: before.docs, Documents: after.docs}
		} else {
			expected = CLIProperty{Stdout: new(""), Stderr: warningNotice(unchangedWarnings()...)}
		}
		inv := r.invoke(r.command.diff(comparisonInput{}, format), &expected)
		bind(inv)
		binding.set(inv, flag, value)
		if flag == baseFlag {
			binding.set(inv, strip, key)
		}
	}
	r.pathInventory(tb, seed)
	r.restrictLocal(binding)
	return r.plan, r.want
}
