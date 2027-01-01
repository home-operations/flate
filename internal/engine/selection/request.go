package selection

import (
	"slices"

	"github.com/home-operations/flate/pkg/manifest"
)

// Request containers MUST remain immutable for the invocation.
type Request struct {
	Roots   []manifest.NamedResource
	Changed bool
	Labels  map[string]string
}

// AllRoots reports whether all root identities are eligible before change filtering.
func (s Request) AllRoots() bool {
	return len(s.Roots) == 0 || s.Roots[0].Namespace == "" && s.includesRenderKinds(true)
}

// RestrictedPackageLookup reports whether a render request limits names or namespaces.
func (s Request) RestrictedPackageLookup() bool {
	return slices.ContainsFunc(s.Roots, func(root manifest.NamedResource) bool {
		return (root.Name != "" || !s.Changed && root.Namespace != "") && root.KindInfo().Render
	})
}

// RestrictedApplicationLookup includes named requests for non-rendered declarations.
func (s Request) RestrictedApplicationLookup() bool {
	return s.RestrictedPackageLookup() || slices.ContainsFunc(s.Roots, func(root manifest.NamedResource) bool {
		return root.Name != ""
	})
}

// Matches reports whether an identity is eligible under the requested roots.
// Namespace restrictions retain cluster-scoped output; complete render-kind requests include standalone output.
func (s Request) Matches(id manifest.NamedResource) bool {
	return s.matches(id, true)
}

// MatchesScope reports whether a kind and namespace belong to the requested output scope.
func (s Request) MatchesScope(id manifest.NamedResource) bool {
	return s.matches(id, false)
}

func (s Request) matches(id manifest.NamedResource, named bool) bool {
	if len(s.Roots) == 0 {
		return true
	}
	for _, root := range s.Roots {
		if rootMatchesIdentity(root, id, named) {
			return true
		}
	}
	if s.includesRenderKinds(named) {
		return s.Roots[0].Namespace == "" || id.Namespace == "" || id.Namespace == s.Roots[0].Namespace
	}

	return false
}

// RequestsNamedRoot requires an explicit name in the invocation request.
func (s *Session) RequestsNamedRoot(id manifest.NamedResource) bool {
	for _, root := range s.request.Roots {
		if root.Name != "" && rootMatchesIdentity(root, id, true) {
			return true
		}
	}
	return false
}

func rootMatchesIdentity(root, id manifest.NamedResource, named bool) bool {
	matchName := named && root.Name != ""
	if root.Group != id.Group || root.Kind != id.Kind || matchName && root.Name != id.Name {
		return false
	}
	return root.Namespace == "" || root.Namespace == id.Namespace ||
		id.Namespace == "" && (!matchName || !id.KindInfo().Namespaced())
}

func (s Request) includesRenderKinds(named bool) bool {
	all := !named || s.Roots[0].Name == ""
	for _, root := range s.Roots {
		all = all && (!named || root.Name == "") && root.Namespace == s.Roots[0].Namespace
	}
	if !all {
		return false
	}
	for kind := range manifest.Kinds() {
		if kind.Render &&
			!slices.ContainsFunc(
				s.Roots,
				func(root manifest.NamedResource) bool { return root.Group == kind.Group && root.Kind == kind.Kind },
			) {
			return false
		}
	}
	return true
}
