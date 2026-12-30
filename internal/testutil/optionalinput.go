package testutil

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"
)

// CrossSourceOptionalInputs creates identical bootstrap trees with distinct local selected-source histories.
func CrossSourceOptionalInputs(tb testing.TB) [2]string {
	tb.Helper()
	const origin = "https://example.test/cluster.git"
	var roots [2]string
	for side := range roots {
		root := tb.TempDir()
		roots[side] = root
		repo := GitInit(tb, root)
		if _, err := repo.CreateRemote(
			&config.RemoteConfig{Name: "origin", URLs: []string{origin}},
		); err != nil {
			tb.Fatal(err)
		}
		WriteFile(tb, root, "inputs/kustomization.yaml", manifesttest.Resources())
		if side == 0 {
			WriteFile(tb, root, "inputs/kustomization.yaml", manifesttest.Resources("optional.yaml"))
			WriteFile(
				tb,
				root,
				"inputs/optional.yaml",
				manifesttest.YAML(
					manifesttest.ConfigMap(fixtureSystem, "optional", map[string]string{"VALUE": "available"}),
				),
			)
		}
		options := &git.CommitOptions{
			Author: &object.Signature{Name: "test", Email: "test@example.test", When: time.Unix(0, 0)},
		}
		selected := GitCommitAll(tb, repo, "selected supplier", options)
		if err := repo.Storer.SetReference(
			plumbing.NewHashReference(plumbing.NewTagReferenceName("selected"), selected),
		); err != nil {
			tb.Fatal(err)
		}
		if err := os.RemoveAll(filepath.Join(root, "inputs")); err != nil {
			tb.Fatal(err)
		}
		bootstrap := manifesttest.GitRepository(fixtureSystem, "cluster", origin)
		supplier := manifesttest.GitRepository(fixtureSystem, "supplier", origin)
		supplier.Spec.Reference = &sourcev1.GitRepositoryRef{Tag: "selected"}
		WriteFile(tb, root, "flux/sources.yaml", manifesttest.Manifests(bootstrap, supplier))
		inputs := manifesttest.KustomizationFrom(
			fixtureSystem,
			"inputs",
			"./inputs",
			manifesttest.GitSource("", supplier.Name),
		)
		WriteFile(tb, root, "flux/inputs.yaml", manifesttest.YAML(inputs))
		WriteFile(
			tb,
			root,
			"flux/app.yaml",
			manifesttest.YAML(
				&kustomizev1.Kustomization{
					Name:      "app",
					Namespace: fixtureSystem,
					Spec: kustomizev1.KustomizationSpec{
						Path:      "./apps/app",
						SourceRef: manifesttest.GitSource("", bootstrap.Name),
						DependsOn: []kustomizev1.DependencyReference{{Name: inputs.Name}},
						PostBuild: &kustomizev1.PostBuild{
							Substitute: map[string]string{"SENTINEL": "active"},
							SubstituteFrom: []kustomizev1.SubstituteReference{
								{Kind: "ConfigMap", Name: "optional", Optional: true},
							},
						},
					},
				},
			),
		)
		WriteFile(tb, root, "apps/app/kustomization.yaml", manifesttest.Resources("output.yaml"))
		WriteFile(
			tb,
			root,
			"apps/app/output.yaml",
			manifesttest.YAML(
				manifesttest.ConfigMap(
					fixtureSystem,
					"rendered",
					map[string]string{"value": "${VALUE:-fallback}", "sentinel": "${SENTINEL}"},
				),
			),
		)
		GitCommitAll(tb, repo, "bootstrap", options)
	}
	return roots
}
