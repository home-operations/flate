package fluxgen

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const statusChanged diff.ChangeStatus = "changed"

type diffReport struct {
	Changes    []diff.Change      `json:"changes"`
	Suppressed []diff.Suppression `json:"suppressed"`
}

func documentChange(parent *diff.Parent, before, after map[string]any) diff.Change {
	doc := after
	if doc == nil {
		doc = before
	}
	id := manifest.DocIdentity(doc)
	row := diff.Change{
		Parent:     *parent,
		APIVersion: manifest.DocAPIVersion(doc),
		Kind:       id.Kind,
		Namespace:  id.Namespace,
		Name:       id.Name,
		Status:     statusChanged,
	}
	if before == nil {
		row.Status = "added"
	} else {
		row.Old = manifesttest.JSON(before).Raw
	}
	if after == nil {
		row.Status = diff.StatusRemoved
	} else {
		row.New = manifesttest.JSON(after).Raw
	}
	return row
}

func jsonOutput(tb testing.TB, value any) *string {
	tb.Helper()
	data, err := json.MarshalIndent(value, "", "  ")
	assert.NoError(tb, err)
	return new(string(data) + "\n")
}

func missingInputRow(prefix string, input manifest.NamedResource, required ...string) string {
	return fmt.Sprintf(
		"  ✗  %[1]s%[2]s  %[3]s  not found\n         %[1]srequired by %[4]s\n",
		prefix,
		input.Kind,
		input.NamespacedName(),
		strings.Join(required, ", "),
	)
}

func unavailableReason(inputs ...manifest.NamedResource) string {
	reasons := make([]string, len(inputs))
	for i, id := range inputs {
		reasons[i] = id.String() + ": not found; supply a readable document"
	}
	return "dependencies failed: " + strings.Join(reasons, "; ")
}

func failedSnapshots(id manifest.NamedResource, reason string) diff.Suppression {
	return diff.Suppression{
		Parent: diff.Parent{NamedResource: id},
		Side:   sideBoth,
		Reason: fmt.Sprintf("failed on both sides: orig: %[1]s; current: %[1]s", reason),
	}
}

func suspendedSnapshots(id manifest.NamedResource) diff.Suppression {
	return diff.Suppression{
		Parent: diff.Parent{NamedResource: id},
		Side:   sideBoth,
		Reason: "suspended on orig; suspended on current",
	}
}

func suppressionMessage(note *diff.Suppression) string {
	subject := note.Parent.Kind + " " + note.Parent.NamespacedName()
	if note.Parent.Kind == "" {
		subject = fmt.Sprintf("entry path %q", note.Parent.Path)
	}
	noun := "objects"
	if note.Count == 1 {
		noun = "object"
	}
	withheld := fmt.Sprintf("%d %s not rendered on the %s side", note.Count, noun, note.Side)
	if note.Side == sideBoth {
		withheld = fmt.Sprintf("%d %s withheld", note.Count, noun)
	}
	reason := strings.Join(strings.Fields(note.Reason), " ")
	return fmt.Sprintf("[%s] %s: %s; diff suppressed (%s)", manifest.WarnDiffSuppressed, subject, withheld, reason)
}

func withheld(tb testing.TB, failures, summary string, notes ...diff.Suppression) *CLIProperty {
	tb.Helper()
	report := diffReport{Changes: []diff.Change{}, Suppressed: notes}
	return report.rejected(tb, failures, summary)
}

func (d *diffReport) rejected(tb testing.TB, failures, summary string) *CLIProperty {
	tb.Helper()
	warnings := make([]string, 0, len(d.Suppressed))
	for i := range d.Suppressed {
		warnings = append(warnings, suppressionMessage(&d.Suppressed[i]))
	}
	return &CLIProperty{
		Code:   1,
		Stdout: jsonOutput(tb, d),
		Stderr: failures + persistenceNotice(warnings...) + summary,
	}
}

type cliRun struct {
	plan    *testfixture.Generated
	command cliChoice
	want    []CLIProperty
}

func newCLIRun(plan *testfixture.Generated, choices any, command *cliChoice) cliRun {
	plan.Schema.Source.Choices = manifesttest.JSON(choices).Raw
	return cliRun{plan: plan, command: *command}
}

func (r *cliRun) invoke(step testfixture.Step, expected *CLIProperty) *testfixture.Invocation {
	scenario := &r.plan.Schema.Case
	step.ID += "-" + strconv.Itoa(len(scenario.Steps))
	step.Invoke.Code = new(expected.Code)
	if len(expected.Debug) > 0 {
		step.Invoke.Argv = append(step.Invoke.Argv, "--log-level", "error")
	}
	for i := range expected.Moves {
		move := expected.Moves[i]
		move.Steps = []string{step.ID}
		scenario.ProducerMoves = append(scenario.ProducerMoves, move)
	}
	scenario.Steps = append(scenario.Steps, step)
	property := *expected
	property.Step = step.ID
	if property.Format == "" {
		property.Format = r.command.Format
	}
	if property.Stderr == "" && (step.Invoke.Cache.Name != "" || r.command.cachePath != "") {
		property.Stderr = persistenceNotice()
	}
	r.want = append(r.want, property)
	return step.Invoke
}

func (r *cliRun) cached(step testfixture.Step, want *CLIProperty) {
	// Each operation must see both an empty and a populated cache.
	step.Invoke.Cache.Name = strconv.Itoa(len(r.want))
	for range 2 {
		r.invoke(step, want)
	}
}

func (r *cliRun) edit(file, body string) {
	r.editFiles(nil, map[string]string{file: body})
}

func (r *cliRun) editFiles(before, after map[string]string) {
	scenario := &r.plan.Schema.Case
	name := "edit-" + strconv.Itoa(len(scenario.Steps))
	r.plan.Schema.Overlays = append(
		r.plan.Schema.Overlays,
		writeOverlay(r.plan.Files, name, before, after),
	)
	scenario.Steps = append(scenario.Steps, overlayStep(name, name))
}

func (r *cliRun) build(owner *Owner, kinds string, want *CLIProperty) *testfixture.Invocation {
	command := r.command
	if owner != nil {
		command.Target = "ks"
		command.Scope = cliScope{Namespace: owner.Namespace, Name: owner.Name}
	}
	if kinds != "" {
		command.Only.Argument = &kinds
	}
	return r.invoke(command.build(), want)
}

func (r *cliRun) snapshotRoutes(before, after map[string]string, both bool) []comparisonInput {
	if !both {
		return []comparisonInput{directoryComparison(r.plan, r.command.Entry, before, after)}
	}
	directory := directoryComparison(r.plan, r.command.Entry, before, before)
	plan := r.plan
	commit := writeComparison(plan, Committed, r.command.Entry, func(side Side) map[string]string {
		if side == Base {
			return before
		}
		return after
	})
	plan.Schema.Case.Setup = []testfixture.Operation{{Commit: headCommit}}
	return []comparisonInput{directory, commit}
}

func passedRows(ids ...manifest.NamedResource) string {
	width := 0
	for _, id := range ids {
		width = max(width, len(id.Kind))
	}

	var body strings.Builder
	writeTestRows(&body, width, ids)
	return body.String()
}

// The report preserves kind groups, then orders names inside each group.
func writeTestRows(
	body *strings.Builder,
	width int,
	ids []manifest.NamedResource,
	suspended ...manifest.NamedResource,
) {
	for len(ids) > 0 {
		end := 1
		for end < len(ids) && ids[end].Kind == ids[0].Kind {
			end++
		}
		group := ids[:end]
		slices.SortFunc(group, manifest.NamedResource.Compare)
		for _, id := range group {
			if slices.Contains(suspended, id) {
				fmt.Fprintf(body, "  ‒  %-*s  %s  suspended\n", width, id.Kind, id.NamespacedName())
				continue
			}
			fmt.Fprintf(body, "  ✓  %-*s  %s\n", width, id.Kind, id.NamespacedName())
		}
		ids = ids[end:]
	}
}

func blockedRoster(id, gate manifest.NamedResource, passed ...manifest.NamedResource) *string {
	return new(
		fmt.Sprintf(
			"\n%s  ⊘  %s  %s  blocked by %s (not found)\n\n  ✗ %d passed · 1 blocked   <DUR>\n",
			passedRows(passed...),
			id.Kind,
			id.NamespacedName(),
			gate.NamespacedName(),
			len(passed),
		),
	)
}

func failedTests(failed manifest.NamedResource, reason string, ids ...manifest.NamedResource) *string {
	width := 0
	for _, id := range ids {
		width = max(width, len(id.Kind))
	}
	var rows strings.Builder
	for _, id := range ids {
		if id == failed {
			fmt.Fprintf(&rows, "  ✗  %-*s  %s  %s\n", width, id.Kind, id.NamespacedName(), reason)
		} else {
			writeTestRows(&rows, width, []manifest.NamedResource{id})
		}
	}
	return new(fmt.Sprintf("\n%s\n  ✗ %d passed · 1 failed   <DUR>\n", rows.String(), len(ids)-1))
}

func passedTests(ids ...manifest.NamedResource) *string {
	count := len(ids)
	body := passedRows(ids...)
	if count != 0 {
		body += "\n"
	}
	return new(fmt.Sprintf("\n%s  ✓ %d passed   <DUR>\n", body, count))
}

func baseRoute() comparisonInput {
	return comparisonInput{flag: baseFlag + "=@@commit:" + baseCommit + "@@"}
}

func (r *cliRun) committedChange(delta string, owners ...manifest.NamedResource) {
	plan := r.plan
	scenario := &plan.Schema.Case
	edit := &scenario.Steps[1]
	overlay := edit.Edit.Overlay
	plan.Schema.Commits = append(plan.Schema.Commits, syncCommit(headCommit, baseCommit, overlay, 1))
	edit.Edit = &testfixture.Operation{Commit: headCommit}
	cmd := r.command
	roster := passedTests(owners...)
	r.invoke(cmd.step(testVerb, cliScope{}), &CLIProperty{Stdout: roster})
	r.invoke(
		cmd.diff(baseRoute(), diffVerb),
		&CLIProperty{Stdout: &delta},
	)
	scenario.Steps = append(scenario.Steps,
		testfixture.Step{ID: baseCommit, Edit: &testfixture.Operation{Commit: baseCommit}},
		overlayStep(headCommit, overlay))
}
