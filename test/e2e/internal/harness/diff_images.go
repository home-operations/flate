package harness

import (
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/engine/image"
)

func (d *diffInvocation) compareImages(
	t *testing.T,
	full *[2]Result,
	report Result,
	stderr string,
) error {
	t.Helper()
	groups, err := imageSnapshots(full, report, d.step.Invoke.ProbeExits)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(groups[2], func(group renderGroup[string]) bool { return group.Cluster != "" }) {
		if labelErr := labelSingletons(groups[:2], d.step.Invoke.ProbeClusters); labelErr != nil {
			return labelErr
		}
	}
	var problems []string
	var images [3]map[string]bool
	for i, groups := range groups {
		images[i] = imageIndex(groups, &problems)
	}
	if err := d.projectSuppressedImages(t, stderr, report.Stderr, &images); err != nil {
		return err
	}
	want := maps.Clone(images[1])
	maps.DeleteFunc(want, func(key string, _ bool) bool { return images[0][key] })
	if d.removed {
		for key := range images[0] {
			if !images[1][key] {
				want[key] = true
			}
		}
	}
	for key := range want {
		if !images[2][key] {
			problems = append(problems, "missing image "+key)
		}
	}
	for key := range images[2] {
		if !want[key] {
			problems = append(problems, "extra image "+key)
		}
	}
	return comparisonError(problems)
}

func imageSnapshots(full *[2]Result, report Result, expected [2]int) ([3][]renderGroup[string], error) {
	var groups [3][]renderGroup[string]
	for side, result := range full {
		if err := requireProbeExit(result, side, expected[side]); err != nil {
			return groups, err
		}
	}
	for i, result := range [3]Result{full[0], full[1], report} {
		var err error
		groups[i], err = renderedImages(result.Stdout, i < len(full))
		if err != nil {
			return groups, fmt.Errorf("image render (snapshot %d, exit %d): %w\n%s", i, result.Code, err, result.Stderr)
		}
	}
	return groups, nil
}

func imageIndex(groups []renderGroup[string], problems *[]string) map[string]bool {
	index := map[string]bool{}
	for _, group := range groups {
		for _, reference := range group.Payload {
			key := group.Cluster + " " + reference
			if index[key] {
				*problems = append(*problems, "repeated image "+key)
			}
			index[key] = true
		}
	}
	return index
}

func (d *diffInvocation) projectSuppressedImages(
	t *testing.T, stderr, reportStderr string, images *[3]map[string]bool,
) error {
	t.Helper()
	want, got := suppressionClaims(t, stderr), suppressionClaims(t, reportStderr)
	if !slices.Equal(got, want) {
		return fmt.Errorf("image suppression differs from the expected producer, side and count")
	}
	if !slices.ContainsFunc(want, func(claim suppressionClaim) bool { return claim.count > 0 }) {
		return nil
	}
	var renders [2][]renderGroup[document]
	command := append([]string{buildVerb, allTarget}, d.renderFlags...)
	for side, path := range d.paths {
		result := d.render(t, command, path, "")
		if err := requireProbeExit(result, side, d.step.Invoke.ProbeExits[side]); err != nil {
			return err
		}
		groups, err := renderedDocuments(result.Stdout)
		if err != nil {
			return fmt.Errorf("image producer evidence: %w", err)
		}
		renders[side] = groups
	}
	if slices.ContainsFunc(want, func(claim suppressionClaim) bool { return claim.key.cluster != "" }) {
		if err := labelSingletons(renders[:], d.step.Invoke.ProbeClusters); err != nil {
			return err
		}
	}
	notes, err := d.suppressionEvidence(t, stderr, renders)
	if err != nil {
		return err
	}
	for _, note := range notes {
		for side, suppressed := range note.sides {
			for _, doc := range suppressed {
				removeOwnedDocument(renders[side], doc.id.Cluster, doc.doc)
			}
		}
	}
	for side, groups := range renders {
		filterImageEvidence(images[side], groups)
	}
	return nil
}

func filterImageEvidence(refs map[string]bool, groups []renderGroup[document]) {
	available := map[string]bool{}
	for _, group := range groups {
		for _, doc := range group.Payload {
			for _, reference := range image.Extract(doc) {
				available[group.Cluster+" "+reference] = true
			}
		}
	}
	maps.DeleteFunc(refs, func(key string, _ bool) bool { return !available[key] })
}
