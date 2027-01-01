package loader

import (
	"context"
	"io/fs"
	"path"
	"slices"

	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/pkg/manifest"
)

type inputEvidence struct {
	projection *inputPayload
	digest     string
	coverage   manifest.DocumentRole
}

// Aliases may share observations within one restore or one publication, never across the two.
type inputPass map[*gittree.FS]inputRead

type inputRead struct {
	lookup    any
	frame     *inputFrame
	requested []string
	current   gittree.InputObservations
}

func newInputPass(sources int) inputPass {
	if sources <= 1 {
		return nil
	}
	return make(inputPass)
}

// The pass owns the request slices. Nil reads all bodies. An empty slice reads only membership.
func (p inputPass) observe(
	ctx context.Context, view *gittree.FS, requested []string,
) (gittree.InputObservations, error) {
	if err := ctx.Err(); err != nil {
		return gittree.InputObservations{}, err
	}
	if prior, ok := p[view]; ok && (requested == nil) == (prior.requested == nil) &&
		len(requested) == len(prior.requested) {
		slices.Sort(requested)
		slices.Sort(prior.requested)
		if slices.Equal(requested, prior.requested) {
			return prior.current, nil
		}
	}
	var current gittree.InputObservations
	var err error
	if requested == nil {
		current, err = view.AdmittedInputs(ctx)
	} else {
		current, err = view.FreshInputs(ctx, requested)
	}
	if err == nil && p != nil {
		p[view] = inputRead{requested: requested, current: current}
	}
	return current, err
}

func (s *inputCache) certify(ctx context.Context, frame *inputFrame, pass inputPass) error {
	requested := make([]string, 0, len(frame.Digests)+len(frame.Files))
	for name := range frame.Digests {
		requested = append(requested, name)
	}
	for i := range frame.Files {
		name := frame.Files[i].Name
		if _, included := frame.Digests[name]; !included {
			requested = append(requested, name)
		}
	}
	//nolint:errcheck // Only native source owners create input cache state.
	current, err := pass.observe(ctx, s.input.FS.(*gittree.FS), requested)
	if err != nil {
		return err
	}
	changed := frame.changes(current.Files, current.Types)
	for loadIndex := range frame.Loads {
		load := &frame.Loads[loadIndex]
		if !load.matches(changed) {
			return manifest.NewError(manifest.ErrInput, nil, "discovery inputs changed during construction")
		}
	}
	for walkIndex := range frame.Walks {
		walk := &frame.Walks[walkIndex]
		if !walk.matches(changed) {
			return manifest.NewError(manifest.ErrInput, nil, "discovery walk inputs changed during construction")
		}
	}
	for i := range frame.Files {
		file := &frame.Files[i]
		if !frame.matchesFile(file, current.Files, current.Types) {
			return manifest.NewError(manifest.ErrInput, nil, "discovery inputs changed during construction")
		}
	}
	return nil
}

func (f *inputFrame) matchesFile(file *cachedInput, digests map[string]string, current map[string]fs.FileMode) bool {
	mode, observed := current[file.Name]
	if !observed || !mode.IsRegular() || digests[file.Name] != file.Digest {
		return false
	}
	if file.Builder == "" {
		return true
	}
	dir := path.Dir(file.Name)
	for _, name := range manifest.KustomizeBuilderFilenames {
		candidate := path.Join(dir, name)
		before, saved := f.Types[candidate]
		after, present := current[candidate]
		if saved != present || before != after {
			return false
		}
	}
	return true
}

type inputChanges struct {
	paths       map[string]bool
	directories map[string]bool
}

func (f *inputFrame) changes(files map[string]string, nodeTypes map[string]fs.FileMode) inputChanges {
	changed := make(map[string]bool, max(0, len(nodeTypes)-len(f.Types)))
	for name, digest := range f.Digests {
		if files[name] != digest {
			changed[name] = true
		}
	}
	for name, digest := range files {
		if f.Digests[name] != digest {
			changed[name] = true
		}
	}
	for name, mode := range f.Types {
		if current, present := nodeTypes[name]; !present || current != mode {
			changed[name] = true
		}
	}
	for name, mode := range nodeTypes {
		if previous, present := f.Types[name]; !present || previous != mode {
			changed[name] = true
		}
	}
	directories := map[string]bool{}
	for name := range changed {
		directories[path.Dir(name)] = true
	}
	return inputChanges{paths: changed, directories: directories}
}

func (e *inputEvidence) matches(doc *document, digest string) bool {
	return e.digest == digest && covers(e.coverage, doc.coverage) && e.matchesProjection(doc.projection)
}

func (e *inputEvidence) matchesProjection(projection *projectionInputs) bool {
	if projection == nil {
		return e.projection == nil
	}
	return e.projection == projection.payload
}
