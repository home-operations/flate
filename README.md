# flate

Preview the Kubernetes YAML from your Flux repository without a running cluster.

[![CI](https://github.com/home-operations/flate/actions/workflows/ci.yaml/badge.svg)](https://github.com/home-operations/flate/actions/workflows/ci.yaml) [![Release](https://img.shields.io/github/v/release/home-operations/flate)](https://github.com/home-operations/flate/releases) [![Discord](https://img.shields.io/discord/673534664354430999?label=discord&logo=discord&logoColor=white&color=blue)](https://discord.gg/home-operations)

Use flate to see what a pull request changes and catch render errors before deployment. It runs as one executable and fetches sources as needed.

## Install

| Method   | How to install                                                                                             |
| -------- | ---------------------------------------------------------------------------------------------------------- |
| Download | Get the archive for your system from [GitHub Releases](https://github.com/home-operations/flate/releases). |
| Homebrew | `brew install --cask home-operations/tap/flate`                                                            |
| Go       | `go install github.com/home-operations/flate/cmd/flate@latest`                                             |
| Docker   | `docker pull ghcr.io/home-operations/flate:latest`                                                         |

## Quick start

Run these commands from the root of your Flux repository.

```sh
flate build # Print the rendered YAML
flate diff  # Show what changed in the rendered YAML
flate test  # Report render errors and exit with status 1 if any occur
flate get   # List Flux resources
```

Use `-p` to choose a directory. Use `flate <command> --help` to see the flags, defaults, and output formats.

## Common tasks

| Task                                                         | Command                                      |
| ------------------------------------------------------------ | -------------------------------------------- |
| Compare with `main` and format the diff for a GitHub comment | `flate diff --base main -o github`           |
| Render one HelmRelease and its dependencies                  | `flate build hr demo -n apps`                |
| Render resources affected by changes from `main`             | `flate build --base main`                    |
| List container images                                        | `flate get images`                           |
| Supply values and other objects that a render needs          | `flate build --supply ./offline-inputs.yaml` |
| Reuse downloaded sources and rendered output across runs     | `flate build --cache-dir ~/.cache/flate`     |

Use `--base` to compare with a Git revision. Use `--path-orig` to compare with another directory. If you omit both flags, `flate diff` looks for a Git revision to compare against.

With `--cache-dir`, flate reuses exact HTTP chart versions across runs. Version ranges and
digest-tracked OCI tags still follow the repository interval. To remove unused entries between
runs, use `flate cache gc --cache-dir ~/.cache/flate --max-age 24h`. Add `--dry-run` to preview
the last published index.

## GitHub Actions and pre-commit

Add these steps to your GitHub Actions job after checkout. See the [action documentation](action/README.md) for version and cache configuration.

```yaml
- uses: home-operations/flate/action@v0.7.0
- run: flate test
```

To run the same test before each commit, add this hook to `.pre-commit-config.yaml`.

```yaml
repos:
  - repo: https://github.com/home-operations/flate
    rev: v0.7.0
    hooks:
      - id: flate
```

## What flate supports

- Renders Flux Kustomizations, HelmReleases, and ResourceSets.
- Fetches content from GitRepository, OCIRepository, HelmRepository, HelmChart, and Bucket sources.
- Builds artifacts with ArtifactGenerator and reads them through ExternalArtifact. ResourceSet input providers can select declared and generated ExternalArtifacts by name, namespace, and labels.

### Differences from a live cluster

- flate treats SOPS-encrypted keys as missing. Use `--supply` to provide dummy values or other missing inputs. Referenced values can appear in the rendered YAML.
- Some ResourceSet input providers need saved inputs when they run without a cluster.
- Flux uses an ArtifactGenerator's `spec.serviceAccountName` to select credentials in the cluster. flate renders offline without impersonating that account.
- flate renders the Namespaces that an ArtifactGenerator currently targets. Flux uses `spec.managedNamespaces.prune` to control live deletion.
- Private sources need credentials from your repository, supplied objects, or the machine that runs flate.
- Helm renders each release as a new install. Use `--kube-version` and `--api-versions` to match the target cluster.
- For a Kustomization or HelmRelease with `spec.kubeConfig`, flate shows the direct output. Build the remote cluster from its own path to follow its Flux resources.
- flate skips Git and OCI signature checks.
- By default, flate omits Secrets and CustomResourceDefinitions from the output.

### Source roots

Use `--source-root dir` to let local Kustomize builds read a directory outside the checkout.
For example, `flate build -p project/manifests --source-root ./shared` lets the entry reference
`../../shared` without scanning `shared` for additional entries. Relative directories are resolved
from the working directory. Repeat the flag to allow more directories.

If Flux publishes a source from a checkout subdirectory, use `--source-root [namespace/]name=dir`.
To preview checkout changes for a pinned GitRepository, use `--source-root [namespace/]name=.`.
This applies when the URL matches a checkout remote and the source does not recurse into submodules.
Repeat the flag to name more sources. On Linux and macOS, `FLATE_SOURCE_ROOT` separates entries with a colon (`:`).
If an entry contains a colon, pass it with `--source-root`. Explicit flags replace the environment list.

## Go library

Use [`pkg/orchestrator`](https://pkg.go.dev/github.com/home-operations/flate/pkg/orchestrator) to render and read results. Use [`pkg/manifest`](https://pkg.go.dev/github.com/home-operations/flate/pkg/manifest) for resource types and identities.

If a render returns a non-nil run, call `Close` after you finish using its results, even if the render returns an error.
Runs sharing a cache directory in one process see accepted entries immediately. The last
`Close` publishes the updated index to disk. Check its error before reusing the cache.

For a shared disk cache, call `orchestrator.SweepCache(ctx, cacheDir, 24*time.Hour)` periodically
to retire entries unused for a day. Choose a retention period that covers your offline needs.
The sweep requires exclusive access. Close all runs using that directory first.

## Help and license

Ask questions on [Discord](https://discord.gg/home-operations). Report bugs or request features in [GitHub Issues](https://github.com/home-operations/flate/issues).

flate uses the [AGPL-3.0 license](LICENSE). Its behavior and test fixtures draw on [flux-local](https://github.com/allenporter/flux-local), which uses the Apache-2.0 license.
