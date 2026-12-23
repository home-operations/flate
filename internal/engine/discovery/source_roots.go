package discovery

import (
	"errors"
	"fmt"
	"iter"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source/gitrepo"
	"github.com/home-operations/flate/pkg/manifest"
)

type sourceRootStatement struct {
	namespace string
	name      string
	directory string
}

// SourceRootStatements holds parsed selectors and their original directories.
type SourceRootStatements struct {
	statements []sourceRootStatement
	references []string
}

// PreparedSourceRoots holds immutable coordinates relative to the admitted input.
type PreparedSourceRoots struct {
	statements []sourceRootStatement
	byName     map[string][]int
	references []string
}

// ParseSourceRoots preserves directory text after the first equals sign.
func ParseSourceRoots(input []string) (SourceRootStatements, error) {
	var references []string
	statements := make([]sourceRootStatement, 0, len(input))
	seen := make(map[sourceRootStatement]struct{}, len(input))
	for _, statement := range input {
		selector, directory, named := strings.Cut(statement, "=")
		if !named && statement != "" {
			root, err := gitrepo.Canonical(statement)
			if err != nil {
				return SourceRootStatements{}, manifest.NewError(manifest.ErrInput, err, "")
			}
			info, err := os.Stat(root)
			if err != nil || !info.IsDir() {
				return SourceRootStatements{}, manifest.NewError(
					manifest.ErrInput, err, fmt.Sprintf("source root %q must be a directory", statement),
				)
			}
			references = append(references, root)
			continue
		}
		namespace, name, qualified := strings.Cut(selector, "/")
		if !qualified {
			namespace, name = "", selector
		}
		invalidSelector := name == "" || strings.HasPrefix(selector, "/") || strings.Contains(name, "/")
		if invalidSelector || directory == "" {
			return SourceRootStatements{}, manifest.NewError(
				manifest.ErrInput, nil,
				fmt.Sprintf("invalid source root %q: expected dir or [namespace/]name=dir", statement),
			)
		}
		parsed := sourceRootStatement{namespace: namespace, name: name, directory: directory}
		if _, duplicate := seen[parsed]; !duplicate {
			seen[parsed] = struct{}{}
			statements = append(statements, parsed)
		}
	}
	slices.Sort(references)
	return SourceRootStatements{statements: statements, references: slices.Compact(references)}, nil
}

// Prepare maps absolute directories once against the invocation checkout.
func (s SourceRootStatements) Prepare(root string) (*PreparedSourceRoots, error) {
	statements := make([]sourceRootStatement, 0, len(s.statements))
	for _, statement := range s.statements {
		directory := statement.directory
		var err error
		if filepath.IsAbs(directory) {
			directory, err = filepath.Rel(root, directory)
		}
		if err != nil || !filepath.IsLocal(directory) {
			return nil, manifest.NewError(
				manifest.ErrInput, err,
				fmt.Sprintf("source root directory %q is outside the admitted input at %q", statement.directory, root),
			)
		}
		statement.directory = filepath.ToSlash(filepath.Clean(directory))
		statements = append(statements, statement)
	}
	byName := make(map[string][]int, len(statements))
	for i, statement := range statements {
		byName[statement.name] = append(byName[statement.name], i)
	}
	return &PreparedSourceRoots{statements: statements, byName: byName, references: s.references}, nil
}

func (s *PreparedSourceRoots) matches(id manifest.NamedResource) iter.Seq[int] {
	return func(yield func(int) bool) {
		if s == nil || !id.KindInfo().IsSource() {
			return
		}
		for _, i := range s.byName[id.Name] {
			namespace := s.statements[i].namespace
			if (namespace == "" || namespace == id.Namespace) && !yield(i) {
				return
			}
		}
	}
}

func (s *PreparedSourceRoots) directory(id manifest.NamedResource) string {
	for i := range s.matches(id) {
		return s.statements[i].directory
	}
	return ""
}

func (s *sourceRootStatement) selector() string {
	if s.namespace == "" {
		return s.name
	}
	return s.namespace + "/" + s.name
}

func (r *entryResolution) selectSourceRoot(
	a *Admission, id manifest.NamedResource, request *sourceRequest, authored manifest.BaseManifest,
) {
	if a.sourceRoots == nil {
		return
	}
	evidence := authored != nil || r.object != nil || request.required || request.reference.BindsSource()
	if id != manifest.BootstrapSourceID || evidence {
		r.directory = a.sourceRoots.directory(id)
	}
}

// SourceRootEvidence retains only settled identities, independent of discovery lifetime.
type SourceRootEvidence struct {
	roots *PreparedSourceRoots
	ids   []manifest.NamedResource
}

// SourceRootEvidence captures accepted sources before the loader closes.
func (a *Admission) SourceRootEvidence() SourceRootEvidence {
	if a == nil || a.sourceRoots == nil || len(a.sourceRoots.statements) == 0 {
		return SourceRootEvidence{}
	}
	ids := make(map[manifest.NamedResource]struct{})
	add := func(id manifest.NamedResource) {
		if a.sourceRoots.directory(id) != "" {
			ids[id] = struct{}{}
		}
	}
	resolved := a.resolvedSources.snapshot()
	for _, object := range a.store.Objects() {
		id := object.Named()
		accepted := a.store.GetDeclaration(id)
		if a.sourceRoots.directory(id) != "" {
			previous := resolved[id]
			if a.authoredDeclaration(accepted, &previous) {
				add(id)
			}
		}
		if accepted != object {
			continue
		}
		addSourceRootReferences(manifest.References(object, manifest.ReferenceRelations), add)
	}
	a.addIndexedSourceRootEvidence(add)
	return SourceRootEvidence{
		roots: a.sourceRoots,
		ids:   slices.SortedFunc(maps.Keys(ids), manifest.NamedResource.Compare),
	}
}

func (a *Admission) addIndexedSourceRootEvidence(add func(manifest.NamedResource)) {
	index := a.loaderIndex()
	for id := range index.Files() {
		record := index.Records[id]
		indexed := a.sourceRoots.directory(id) != "" && record.Path != ""
		required := slices.ContainsFunc(record.Refs, func(ref manifest.NamedResource) bool {
			return a.sourceRoots.directory(ref) != ""
		})
		if (!indexed && !required) || a.store.GetDeclaration(id) != nil && id != manifest.BootstrapSourceID {
			continue
		}
		evidence := selection.CaptureRoot(a.loader.RootEvidence(id, nil), a.store, index)
		if evidence.Scope.Eligibility == selection.RootInactive ||
			evidence.Occurrence.RequiresBuild && evidence.Record.Builder == "" {
			continue
		}
		if indexed {
			add(id)
		}
		if !required || !selection.Root(evidence).Admitted {
			continue
		}
		addSourceRootReferences(a.loader.References(id), add)
	}
}

func addSourceRootReferences(refs iter.Seq[manifest.Reference], add func(manifest.NamedResource)) {
	for ref := range refs {
		if ref.BindsSource() {
			add(ref.NamedResource)
		}
	}
}

// ValidateSourceRoots reduces settled evidence from all comparison sides.
func ValidateSourceRoots(evidence []SourceRootEvidence) error {
	var roots *PreparedSourceRoots
	var matches []map[manifest.NamedResource]struct{}
	var failures []error
	for _, side := range evidence {
		if side.roots == nil {
			continue
		}
		if roots == nil {
			roots = side.roots
			matches = make([]map[manifest.NamedResource]struct{}, len(roots.statements))
		}
		failures = side.appendMatches(matches, failures)
	}
	if roots == nil {
		return nil
	}
	for i, found := range matches {
		if len(found) != 1 {
			failures = append(failures, roots.statements[i].matchError(found))
		}
	}
	return errors.Join(failures...)
}

func (e SourceRootEvidence) appendMatches(matches []map[manifest.NamedResource]struct{}, failures []error) []error {
	for _, id := range e.ids {
		directory := e.roots.directory(id)
		for i := range e.roots.matches(id) {
			if matches[i] == nil {
				matches[i] = make(map[manifest.NamedResource]struct{})
			}
			matches[i][id] = struct{}{}
			if observed := e.roots.statements[i].directory; observed != directory {
				failures = append(failures, manifest.NewError(manifest.ErrInput, nil,
					fmt.Sprintf("conflicting source root directories for %s: %q and %q", id, directory, observed)))
			}
		}
	}
	return failures
}

func (s *sourceRootStatement) matchError(found map[manifest.NamedResource]struct{}) error {
	if len(found) == 0 {
		return manifest.NewError(manifest.ErrInput, nil,
			fmt.Sprintf("source root selector %q did not match a source", s.selector()))
	}
	ids := slices.SortedFunc(maps.Keys(found), manifest.NamedResource.Compare)
	identities := make([]string, len(ids))
	qualify := false
	for i, id := range ids {
		identities[i] = id.String()
		qualify = qualify || id.Namespace != ids[0].Namespace
	}
	message := fmt.Sprintf("source root selector %q is ambiguous: %s", s.selector(), strings.Join(identities, ", "))
	if qualify && s.namespace == "" {
		message += "; use [namespace/]name"
	}
	return manifest.NewError(manifest.ErrInput, nil, message)
}
