package fluxgen

import (
	"path"
	"testing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// GenerateSelfManagedEntry declares two owners in the directory applied by the first owner.
func GenerateSelfManagedEntry(overlap bool) func(testing.TB, uint64) (*testfixture.Generated, []CLIProperty) {
	return func(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
		tb.Helper()
		c := generateComposition(seed)
		edge := c.Graph.Placements[0]
		self, child := c.Graph.Owners[edge.Subject], c.Graph.Owners[edge.Peer]
		source := repositorySource(seed)
		self.Namespace, child.Namespace = source.Namespace, source.Namespace
		self.Path = self.Name
		if overlap || seed&2 != 0 {
			child.Path = child.Name
		}
		sibling := child.Path
		if overlap {
			child.Path = ""
		}
		parent := fluxKustomization(&self, source)
		peer := fluxKustomization(&child, source)
		data := map[string]string{source.Name: c.Graph.Value}
		payload := manifesttest.ConfigMap(child.Namespace, child.Name, data)
		dir := path.Join(source.Name, self.Name)
		files := map[string]string{
			path.Join(self.Name, kustFile):           manifesttest.Resources(self.Name+".yaml", child.Name+".yaml"),
			path.Join(self.Name, self.Name+".yaml"):  manifesttest.YAML(parent),
			path.Join(self.Name, child.Name+".yaml"): manifesttest.YAML(peer),
			path.Join(sibling, child.Name+".yaml"):   manifesttest.YAML(payload),
			path.Join(source.Name, kustFile):         manifesttest.Resources(self.Name),
			path.Join(dir, kustFile):                 manifesttest.Resources(source.Name + ".yaml"),
			path.Join(dir, source.Name+".yaml"):      manifesttest.YAML(localGitRepository(source)),
		}
		choices := manifesttest.JSON([]Owner{self, child}).Raw
		plan := generatedCheckout(seed, source)
		copyFiles(plan.Files, repository, files)
		plan.Schema.Source.Choices = choices
		invoke := cliChoice{Entry: ".", Target: allTarget, Format: c.Format}

		parent.Labels, peer.Labels = ownerLabels(self.identity()), ownerLabels(self.identity())

		docs := []map[string]any{configMapModel(child.identity(), child.Name, data)}
		if overlap {
			// The root includes both declarations. Isolate the workload from competing declaration owners.
			kind := manifest.KindConfigMap
			invoke.Only.Argument = &kind
		} else {
			docs = append(docs, modeledObject(parent), modeledObject(peer))
		}
		plan.Schema.Case = syncCase(invoke.build())
		return plan, []CLIProperty{{Step: buildVerb, Format: c.Format, Documents: docs}}
	}
}
