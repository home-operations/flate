package fluxgen

import (
	"fmt"
	"path"
	"strings"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/pkg/manifest"
)

// WorkBenchmark builds the file map used by the CLI work benchmarks.
func WorkBenchmark(count int) map[string]string {
	const entry, owner, namespace, renderPath, value = "flux", "app", "apps", "app", "old"
	const sourceName = "cluster"
	files := map[string]string{
		path.Join(entry, kustFile): "resources: [owner.yaml, release.yaml, set.yaml, vars.yaml]\n",
		path.Join(entry, "owner.yaml"): testutil.KustomizationYAML(
			owner, namespace,
			"  interval: 1h\n  path: ./"+renderPath+"\n  sourceRef: {kind: GitRepository, name: "+sourceName+"}\n"+
				"  postBuild:\n    substituteFrom: [{kind: ConfigMap, name: vars}]\n",
		),
		path.Join(entry, "set.yaml"): resourceSet(
			"set", namespace, " [{name: one, value: "+value+"}]", "'set-<< inputs.name >>'",
		),
		path.Join(entry, "vars.yaml"): configMap("vars", namespace, "VALUE: "+value),
		path.Join("shared", kustFile): component("commonAnnotations: {shared: " + value + "}\n"),
	}
	helm := localHelm{
		name: "release", namespace: namespace, interval: "1h", release: path.Join(entry, "release.yaml"),
		source: manifest.NamedResource{Kind: manifest.KindGitRepository, Name: sourceName},
		chart:  "charts/demo", template: "cm.yaml", output: "release-output",
		values: "  values: {value: " + value + "}\n",
	}
	helm.write(files)

	var resources strings.Builder
	resources.WriteString("components: [../shared]\nresources:\n")
	for i := range count {
		filename := fmt.Sprintf("cm-%04d.yaml", i)
		fmt.Fprintf(&resources, "- %s\n", filename)
		files[path.Join(renderPath, filename)] = configMap(
			fmt.Sprintf("output-%04d", i), namespace, "value: '${VALUE}', image: 'busybox:1'",
		)
	}
	files[path.Join(renderPath, kustFile)] = resources.String()
	return files
}
