package diff

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"

	"github.com/homeport/dyff/pkg/dyff"

	"github.com/home-operations/flate/internal/engine/image/imageutil"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// Snapshot contains selected document batches and their render availability.
// Manifests and status entries remain immutable during comparison.
type Snapshot struct {
	Subjects         map[manifest.NamedResource]manifest.DiagnosticIdentity
	Manifests        []manifest.DocumentBatch
	DocumentMetadata map[int]map[int]selection.DocumentMetadata
	Unavailable      map[manifest.NamedResource]store.StatusInfo
	Bindings         store.ProducerBindings
}

// Group retains selected errors so partial output stays available.
type Group struct {
	Cluster        string
	Orig, Current  Snapshot
	SelectedErr    error
	Added, Removed bool
}

// GroupResult keeps raw warnings separate from structured suppression disclosures.
type GroupResult struct {
	Warnings   []manifest.Warning
	Suppressed []Suppression
	Subjects   []manifest.NamedResource
}

// Comparison retains prepared output so repeated writes never normalize inputs again.
type Comparison struct {
	Groups []GroupResult
	format Format
	output []preparedGroup
}

type resourceTransition struct {
	resource manifest.NamedResource
	change   *producerTransition
}

type preparedGroup struct {
	cluster        string
	added, removed bool
	lines          []lineChange
	moves          []resourceTransition
	native         dyff.Report
	changes        []Change
	subjects       [2]map[manifest.NamedResource]manifest.DiagnosticIdentity
}

// Compare preserves group order and returns usable output alongside preparation and selected errors.
//
//nolint:gocritic // Comparison takes a value snapshot of caller options.
func Compare(groups []Group, opts Options) (*Comparison, error) {
	c := &Comparison{
		Groups: make([]GroupResult, len(groups)),
		output: make([]preparedGroup, len(groups)),
		format: cmp.Or(opts.Format, FormatHuman),
	}
	var resultErr error
	for i := range groups {
		group := &groups[i]
		p, notes, preparationErr := prepareSnapshots(group.Orig, group.Current, &opts)
		c.Groups[i].Warnings = p.Warnings
		c.Groups[i].Suppressed = append(slices.Clone(opts.Suppressed), notes...)
		var err error
		var inventory GroupResult
		c.output[i], inventory, err = prepareOutput(&p, c.format)
		c.Groups[i].Subjects = inventory.Subjects
		c.output[i].cluster, c.output[i].added, c.output[i].removed = group.Cluster, group.Added, group.Removed
		resultErr = errors.Join(resultErr, preparationErr, err, group.SelectedErr)
	}
	c.nativeInventory()
	return c, resultErr
}

func prepareOutput(p *prepared, format Format) (preparedGroup, GroupResult, error) {
	type outputKind uint8
	const (
		lineOutput outputKind = iota
		jsonOutput
		nativeOutput
	)

	out := preparedGroup{subjects: p.Subjects}
	var kind outputKind
	switch format {
	case FormatDiff, FormatHTML:
		kind = lineOutput
	case FormatJSON:
		kind = jsonOutput
	case FormatHuman, FormatGitHub, FormatBrief, FormatGitLab, FormatGitea:
		kind = nativeOutput
		for i := range p.Pairs {
			pair := &p.Pairs[i]
			if pair.ProducerChange != nil {
				out.moves = append(out.moves, resourceTransition{resource: pair.Resource, change: pair.ProducerChange})
			}
		}
	default:
		return out, GroupResult{}, fmt.Errorf("unsupported diff format %q", format)
	}
	if side, err := p.classify(kind == jsonOutput); err != nil {
		op := "marshal"
		if kind == nativeOutput {
			op += " " + [2]string{nativeFrom, nativeTo}[side]
		}
		return out, GroupResult{}, fmt.Errorf("%s: %w", op, err)
	}

	if kind == lineOutput {
		out.lines = prepareLines(p)
		return out, lineInventory(out.lines, format), nil
	}
	if kind == jsonOutput {
		out.changes = make([]Change, 0, len(p.Pairs))
		for pair := range p.changes() {
			out.changes = append(out.changes, pair.jsonChange())
		}
		return out, GroupResult{}, nil
	}
	var err error
	out.native, err = p.native()
	if err != nil {
		return out, GroupResult{}, err
	}
	return out, nativeDiffInventory(p, &out.native), nil
}

func (c *Comparison) nativeInventory() {
	if c.format == FormatDiff || c.format == FormatHTML || c.format == FormatJSON {
		return
	}
	count := 0
	for i := range c.output {
		count += len(c.output[i].native.From.Documents)
	}
	for i := range c.Groups {
		inventory := &c.Groups[i].Subjects
		if c.format == FormatBrief || count <= 1 {
			*inventory = nil
		}
		for _, move := range c.output[i].moves {
			*inventory = append(*inventory, move.resource)
			*inventory = move.change.appendSubjects(*inventory)
		}
	}
}

func (c *Comparison) Write(w io.Writer, names []Names) error {
	if names == nil {
		names = c.names()
	}
	e := encoder{Writer: w, Format: c.format}
	switch c.format {
	case FormatJSON:
		groups := make([]diffGroup, len(c.Groups))
		for i := range groups {
			out := &c.output[i]
			body, err := renderJSON(slices.Clone(out.changes), c.Groups[i].Suppressed, out.subjects)
			if err != nil {
				return err
			}
			groups[i] = diffGroup{Cluster: out.cluster, Added: out.added, Removed: out.removed, Body: body}
		}
		return e.diffGroups(groups)
	case FormatDiff, FormatHTML:
		var lines []lineChange
		for i := range c.output {
			group := slices.Clone(c.output[i].lines)
			nameLines(group, names[i])
			lines = append(lines, group...)
		}
		return e.lines(lines)
	case FormatHuman, FormatGitHub, FormatBrief, FormatGitLab, FormatGitea:
		return c.writeNative(e, names)
	default:
		return nil
	}
}

func (c *Comparison) writeNative(e encoder, names []Names) error {
	groups := make([]dyff.Report, len(c.output))
	for i := range groups {
		groups[i] = c.output[i].native
		for _, move := range c.output[i].moves {
			label := names[i].resourceLabel(move.resource)
			if err := e.writeMove(label, move.change.description(names[i])); err != nil {
				return err
			}
		}
	}
	report := aggregateNative(groups)
	from, to := 0, 0
	for i := range groups {
		for j, name := range groups[i].From.Names {
			report.From.Names[from+j] = names[i].Prefix + name
		}
		for j, name := range groups[i].To.Names {
			report.To.Names[to+j] = names[i].Prefix + name
		}
		from += len(groups[i].From.Names)
		to += len(groups[i].To.Names)
	}
	return e.native(report)
}

func (c *Comparison) names() []Names {
	clusters := make([]string, len(c.Groups))
	inventory := make([][]manifest.NamedResource, len(c.Groups))
	subjects := make([]map[manifest.NamedResource]manifest.DiagnosticIdentity, len(c.Groups))
	for i := range c.Groups {
		clusters[i], inventory[i] = c.output[i].cluster, c.Groups[i].Subjects
		subjects[i] = c.output[i].subjects[0]
		if subjects[i] == nil {
			subjects[i] = c.output[i].subjects[1]
		} else if c.output[i].subjects[1] != nil {
			subjects[i] = maps.Clone(subjects[i])
			maps.Copy(subjects[i], c.output[i].subjects[1])
		}
	}
	return PrepareNames(clusters, inventory, subjects).Groups
}

// MergeWarnings preserves duplicate disclosures and never mutates caller-owned slices.
func MergeWarnings(warnings []manifest.Warning, notes []Suppression) []manifest.Warning {
	out := slices.Clone(warnings)
	for i := range notes {
		note := &notes[i]
		out = append(out, manifest.Warning{
			Resource: note.Parent.NamedResource, Subject: note.Subject,
			Category: manifest.WarnDiffSuppressed, Message: note.String(),
		})
	}
	slices.SortFunc(out, manifest.CompareWarning)
	return out
}

// CompareImages returns the sorted images added between selected orig/current
// snapshots, plus removals when requested. Unavailable producer batches are
// withheld before extraction and disclosed as structured suppressions with document counts.
func CompareImages(orig, current Snapshot, selectedErr error, includeRemoved bool) ([]string, []Suppression, error) {
	projection := suppress(orig, current)
	left, right, suppressed := projection.Orig, projection.Current, projection.Suppressed
	origImages := imageutil.Collect(left.Manifests)
	currentImages := imageutil.Collect(right.Manifests)
	out := make([]string, 0, len(currentImages))
	for img := range currentImages {
		if _, ok := origImages[img]; !ok {
			out = append(out, img)
		}
	}
	if includeRemoved {
		for img := range origImages {
			if _, ok := currentImages[img]; !ok {
				out = append(out, img)
			}
		}
	}
	slices.Sort(out)
	return out, suppressed, selectedErr
}

func aggregateNative(groups []dyff.Report) *dyff.Report {
	report := &dyff.Report{}
	report.From.Location, report.To.Location = nativeFrom, nativeTo
	for groupIndex := range groups {
		group := groups[groupIndex]
		from, to := len(report.From.Documents), len(report.To.Documents)
		report.From.Documents = append(report.From.Documents, group.From.Documents...)
		report.From.Names = append(report.From.Names, group.From.Names...)
		report.To.Documents = append(report.To.Documents, group.To.Documents...)
		report.To.Names = append(report.To.Names, group.To.Names...)
		for _, delta := range group.Diffs {
			path := *delta.Path
			if path.Root.Location == "to" {
				path.Root, path.DocumentIdx = &report.To, path.DocumentIdx+to
			} else {
				path.Root, path.DocumentIdx = &report.From, path.DocumentIdx+from
			}
			delta.Path = &path
			report.Diffs = append(report.Diffs, delta)
		}
	}
	return report
}

func nativeDiffInventory(prepared *prepared, report *dyff.Report) GroupResult {
	inventory := GroupResult{Subjects: slices.Grow([]manifest.NamedResource(nil), len(report.Diffs))}
	pairs := [2][]*pair{
		make([]*pair, len(report.From.Documents)),
		make([]*pair, len(report.To.Documents)),
	}
	for pairIndex := range prepared.Pairs {
		pair := &prepared.Pairs[pairIndex]
		if pair.Old != nil {
			pairs[0][pair.OldPos] = pair
		}
		if pair.New != nil {
			pairs[1][pair.NewPos] = pair
		}
	}
	for _, delta := range report.Diffs {
		side := 0
		if delta.Path.Root.Location == nativeTo {
			side = 1
		}
		pair := pairs[side][delta.Path.DocumentIdx]
		inventory.Subjects = append(inventory.Subjects, pair.Resource)
	}
	return inventory
}
