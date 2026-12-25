# Generated test coverage

Run the CLI suites offline with `go test -race -count=1 ./test/e2e/...`. They share the [repository generator](../test/e2e/internal/fluxgen), [checkout materializer](../internal/testutil/testfixture) and [CLI harness](../test/e2e/internal/harness). The [testing design and findings](seeded-fixture-testing-prd.md) describe independent assertions, controls and replay commands.

## Coverage index

The inventory at `b421e6918b5c` contained 228 repository roots, 987 cases, 2,218 CLI invocations, 447 expected nonzero exits, 270 edit steps and 2,912 reviewed streams. Each original root belongs to one row below. A trailing `*` matches every original root with that prefix. Counts describe the original cases and commands. Current checks generate multiple repositories and often share behavior across rows.

Add `TestE2E_` to each test name. For example, `env FLATE_TEST_SEED=11 go test -race -count=1 ./test/e2e/scope -run '^TestE2E_InputCoverage$/^11$'` checks changed generator names after substitution. Use the full replay command logged by a failure to preserve the package, seed and any exploratory subtest.

Run `env FLATE_TEST_SEED=147 go test -race -count=1 ./test/e2e/scope -run '^TestE2E_EntryPackages$/^147$'` to check that source filters preserve unrelated edits and remove only excluded objects.

| Behavior | Original roots | Cases | Commands | Current checks |
| --- | --- | ---: | ---: | --- |
| CLI grammar, flags and streams | `cli-flags`, `folded-scalar`, `cache-lifecycle`, `output-formats` | 59 | 235 | `GeneratedCLI`, `CLIBindings`, `GeneratedCLIFilters`, `OutputFormats`, `ComposedRepositories` |
| Dependency diagnostics and surviving output | `dependency-report-all-inputs`, `partial-snapshots`, `duplicate-producers` | 10 | 12 | `DependencyReport`, `EntryPackages` |
| Entry packages, ownership and discovery | `entry-packages-*`, `entry-membership`, `entry-membership-layout`, `component-reach-layout`, `namespace-scope-layout` | 75 | 168 | `EntryPackages`, `SelfManagedEntry` |
| Missing inputs, lexical scope and access checks | `scope-selection-auxiliary-*`, `scope-selection-bootstrap-*`, `scope-selection-external-*`, `scope-selection-missing-*`, `scope-selection-same-*`, `scope-selection-secret-*`, `scope-selection-ownership-*` | 13 | 31 | `EntryPackages`, `InputScope` |
| Invalid declarations, repairs and missing files | `scope-malformed*`, `scope-unreadable`, `manifest-failures`, `offline-render-failure` | 20 | 38 | `EntryPackages` |
| Applied child paths, sites and release names | `rendered-declaration-*`, `dependency-namespaces`, `nested-namespace-patches` | 14 | 33 | `EntryPackages`, `ReleaseIdentity` |
| Root admission, nested packages and alias handling | `admission-parity`, `entry-applicator`, `entry-unknown-projection`, `rootless-aggregate` | 17 | 47 | `EntryAssembly` |
| Declaration recovery and wait cycles | `declaration-readiness-*`, `shared-dependency-chain`, `issue-1680-advance-loop`, `absent-dependency-demand-transition` | 14 | 38 | `DeclarationFrontier`, `EntryAssembly`, `Ordering` |
| Dependency changes through generated objects | `dependency-readiness`, `readiness-parity`, `helm-ordering-prerequisite` | 63 | 138 | `Ordering` |
| CRD admission and scope | `crd-admission` | 21 | 55 | `DefinitionAdmission` |
| Namespaces, ownership, selectors and cluster boundaries | `cluster-partition`, `multi-cluster`, `scope-authority`, `scope-namespaces`, `scope-orphans`, `scope-unowned`, `orphan-membership`, `namespace-scope`, `selection-oracle`, `scope-selection-get-*`, `scope-selection-images-*` | 69 | 211 | `Selection`, `EntryPackages` |
| Revisions, cache location, suspended owners and root deletion | `default-diff-entry`, `diff-removed-kustomization`, `diff-root-runaway`, `entry-root`, `unclaimed-change`, `selection-revision-oracle`, `scope-selection-cache-*`, `scope-selection-baseline-*`, `scope-selection-committed-*` | 23 | 33 | `HistorySelection` |
| Local Helm templates, dependencies and chart filtering | `scope-inputs-chart-*` | 20 | 56 | `LocalChart`, `ChartInputs` |
| External files, patches, ignores and optional readers | `input-boundary`, `scope-inputs-escaped-*`, `scope-inputs-input-lifecycle-*`, `scope-inputs-selected-input-*`, `scope-inputs-optional-*`, `scope-inputs-ignored-*`, `scope-inputs-cross-*` | 26 | 83 | `KustomizeInputs`, `InputScope`, `InputCoverage` |
| Shared components, variables and generator identity | `component-reach`, `reach-precision-scope`, `diff-generator-pairing`, `diff-substituted-generator` | 9 | 19 | `InputCoverage` |
| Producer changes and namespace overrides | `producer-moves` | 7 | 18 | `OutputFormats`, `Selection` |
| Reference reach, private owner work and SDK reads | `reach-precision` | 8 | 0 | `test/reach` |
| Checkout roots, grants, local declarations and bootstrap aliases | `reference-roots*`, `custom-bootstrap-source`, `declared-entry-source`, `produced-entry-source`, `ready-entry-source`, `source-root`, `undeclared-entry-source`, `bootstrap-source-declaration`, `bootstrap-local-artifact` | 21 | 29 | `CheckoutSource`, `SourceBindings` |
| Sync patches, entry reuse, namespaces and role transitions | `bootstrap-namespace-patch`, `bootstrap-role`, `bootstrap-sibling-sources`, `discovery-entry-reuse-nil-source`, `namespace-patch-cross-namespace`, `offline-instance-generation`, `patched-self-sync-entry`, `self-ref-patched-duplicate` | 32 | 73 | `SyncProjection`, `GeneratedPatchedSelfSync` |
| Installed Flux controllers, ancestry and application reach | `flux-instance-*`, `self-synced-flux-instance` | 25 | 72 | `EntryReads` |
| Git and source membership | `flux-source-membership`, `source-membership`, `gitignored-working-tree` | 11 | 22 | `CheckoutMembership`, `Substitution` |
| Source filters, origins, local admission and policy | `source-bootstrap`, `source-ignore`, `source-warnings`, `oci-bootstrap-ignore`, `bootstrap-credentials`, `source-errors`, `machine-auth`, `offline-skip-sync-source` | 43 | 64 | `SourceFilter`, `SourceAuthority`, `SourceEntry`, `RegistryEntry`, `MachineSource`, `SyncSkip` |
| Remote reads, Git history, sparse inputs and caching | `discovery-remote-source-walk`, `discovery-sparse-git`, `remote-base-artifact-links`, `remote-inputs` | 20 | 36 | `SparseEntry`, `RemoteInputs`, `GitInclude` |
| Commit pinning and withheld emissions | `source-pins`, `source-diff-pins`, `withheld-source-emission` | 39 | 108 | `CheckoutPin`, `DelayedPin`, `InheritedPin`, `PinnedChild`, `RootPin`, `PinInputs`, `HeldSource`, `HeldPair` |
| Generated artifacts, provider reads, filters and redispatch | `artifact-convergence`, `artifact-copy`, `artifact-generator-fields`, `artifact-managed-namespaces`, `artifact-provider-inputs`, `artifact-redispatch` | 20 | 26 | `ArtifactCopies`, `ArtifactNamespace`, `ArtifactPaths`, `ArtifactProvider` |
| Artifact composition, history, consumers and chart reach | `artifact-composition`, `artifact-reach`, `external-artifact-reach`, `generated-artifact-helm-scope` | 57 | 117 | `ArtifactHistory`, `ArtifactReads`, `ChartReads`, `ReleaseScope`, `GeneratedArtifactValues` |
| Release names, chart inputs, documents and values | `chart-inputs`, `emitted-chart-switch`, `external-file-helmrelease`, `helm-documents`, `helm-identity`, `helm-oci`, `helm-render`, `helm-schema-failure`, `helm-values` | 45 | 80 | `HelmDocuments`, `HelmValues`, `ChartInputs`, `ReleaseHistory`, `RegistryRelease`, `ValueInputs`, `SuppliedChart`, `MissingChartInput` |
| Chart dependency resolution and archives | `helm-dependencies` | 17 | 36 | `ChartDependencies`, `HelmChildren`, `ChartArchive` |
| Substitution readers, producers, ownership and cache reuse | `substitution-membership`, `substitution-selection`, `substitute-producers`, `substitute-cycles`, `unavailable-values`, `substitution-cache-inputs` | 83 | 111 | `Substitution`, `ConfigMapMembership`, `DataPublication`, `ReaderCache`, `ProducerRead`, `SubstitutedMembers`, `SubstitutionCycle` |
| Secret producers, supplied values and placeholder handling | `component-secret-producer`, `sibling-secret-producer`, `substitute-sops`, `substitute-values`, `diff-supply-sops-hang`, `diff-env-generator-chain`, `supplied-inputs` | 71 | 158 | `ComponentProducer`, `VariableReads`, `DependencyInputs`, `SourceSupply` |
| ResourceSet expansion, copy and transitive reads | `resourceset`, `resourceset-*` | 35 | 71 | `ResourceSetPublication`, `ResourceSetProviderReach` |

Three checks combine behaviors across rows. `Generated` checks publication, scope and work for single features and feature pairs. `FreshRepository` checks full builds and named inventory when producers and consumers live in different packages. `ComposedChanges` checks the [changed workloads and their owners](seeded-fixture-testing-prd.md#changed-workloads-in-composed-repositories) after an input edit.

## Repository layout references

The layout inventory has 28 entrypoints in 13 repositories. These references describe the original layout choices. Tests generate their own inputs locally. A number after the test name selects a seed.

| Repository | Entrypoints | Example checks |
| --- | --- | --- |
| `buroa/home-ops` | `.` | `EntryReads/6`, `EntryReads/24`, `InputCoverage/3`, `RegistryRelease/0` |
| `buroa/home-ops` | `kubernetes/apps` | `SourceBindings`, `EntryReads/24`, `ArtifactReads/0`, `InputCoverage/3`, `RegistryRelease/0` |
| `tyzbit/fleet-infra` | `.` | `Selection/42`, `DependencyInputs/1`, `CheckoutSource/17`, `ComponentProducer/5`, `EntryPackages/89`, `ChartDependencies/0`, `RegistryRelease/4` |
| `tyzbit/fleet-infra` | `clusters/corpus/flux` | `Selection/37`, `DependencyInputs/1`, `CheckoutSource/17`, `ComponentProducer/5`, `EntryPackages/89`, `ChartDependencies/0` |
| `tyzbit/fleet-infra` | `clusters/dragon` | `Selection/37`, `CheckoutSource/17`, `ComponentProducer/5`, `EntryPackages/89` |
| `tyzbit/fleet-infra` | `clusters/workbench/flux` | `Selection/37`, `DependencyInputs/1`, `CheckoutSource/17`, `ComponentProducer/5`, `EntryPackages/89`, `ChartDependencies/0`, `RegistryRelease/4` |
| `angelnu/k8s-gitops` | `.` | `Selection/43`, `InputCoverage/3`, `ResourceSetPublication/36`, `ComponentProducer/5`, `EntryPackages/89`, `RegistryRelease/4` |
| `angelnu/k8s-gitops` | `clusters/prod`, `clusters/test` | `SyncProjection/15`, `InputCoverage/3`, `ResourceSetPublication/36`, `ComponentProducer/5`, `EntryPackages/89`, `RegistryRelease/4` |
| `xunholy/k8s-gitops` | `kubernetes/clusters/cluster-00` | `SyncProjection`, `SourceBindings`, `ArtifactReads/0`, `ResourceSetPublication/36`, `ArtifactReads/10`, `ComponentProducer/5`, `EntryPackages/89`, `RegistryRelease/4` |
| `ionfury/homelab` | `.` | `Selection/12`, `SourceBindings`, `ResourceSetPublication/64`, `ResourceSetPublication/36`, `ArtifactReads/10`, `EntryPackages/89` |
| `ionfury/homelab` | `kubernetes/clusters/dev` | `Selection/37`, `ArtifactReads/7`, `ResourceSetPublication/64`, `ResourceSetPublication/36`, `ArtifactReads/10`, `EntryPackages/89` |
| `ionfury/homelab` | `kubernetes/clusters/integration` | `SourceBindings`, `ArtifactReads/7`, `ResourceSetPublication/36`, `ArtifactReads/10`, `EntryPackages/89` |
| `ionfury/homelab` | `kubernetes/clusters/live` | `SourceBindings`, `ArtifactReads/7`, `ResourceSetPublication/64`, `ResourceSetPublication/36`, `ArtifactReads/10`, `EntryPackages/89` |
| `JJGadgets/Biohazard` | `kube/clusters/biohazard/flux` | `HistorySelection/14`, `ArtifactReads/7`, `EntryPackages/89`, `RegistryRelease/4` |
| `wrmilling/k3s-gitops` | `flux-system` | `SourceEntry/0`, `CheckoutSource/17`, `EntryPackages/89`, `RegistryRelease/4` |
| `jahanson/theshire` | `kubernetes/flux` | `ArtifactReads/7`, `HistorySelection/14`, `EntryPackages/89`, `RegistryRelease/4`, `ChartDependencies/0` |
| `m00nwtchr/homelab-cluster` | `kubernetes/flux/cluster` | `ResourceSetPublication/64`, `ArtifactReads/10`, `ArtifactReads/7`, `ResourceSetPublication/84`, `RegistryRelease/4`, `RegistryRelease/0`, `EntryPackages/89`, `ChartDependencies/0`, `HelmValues/0` |
| `m00nwtchr/homelab-cluster` | `.` | `ResourceSetPublication/64`, `ArtifactReads/10`, `ResourceSetPublication/84`, `RegistryRelease/4`, `RegistryRelease/0`, `EntryPackages/89`, `ChartDependencies/0`, `HelmValues/0` |
| `joryirving/home-ops` | `kubernetes/clusters/main` | `EntryReads/24`, `InputCoverage/3`, `CheckoutSource/17`, `RegistryRelease/4` |
| `joryirving/home-ops` | `kubernetes/clusters/test` | `EntryReads/24`, `InputCoverage/3`, `RegistryRelease/4` |
| `joryirving/home-ops` | `kubernetes/clusters/utility` | `EntryReads/24`, `InputCoverage/3`, `ComponentProducer/5`, `RegistryRelease/4` |
| `joryirving/home-ops` | `.` | `Selection/49`, `InputCoverage/3`, `CheckoutSource/17`, `ComponentProducer/5`, `RegistryRelease/4` |
| `jfroy/flatops` | `kubernetes/cluster` | `EntryReads/25`, `ArtifactReads/7`, `InputCoverage/3`, `ComponentProducer/5`, `RegistryRelease/4` |
| `onedr0p/home-ops` | `.` | `EntryReads/6`, `EntryReads/24`, `InputCoverage/3`, `ComponentProducer/5`, `RegistryRelease/0` |
| `onedr0p/home-ops` | `kubernetes/apps` | `SourceBindings`, `EntryReads/24`, `ArtifactReads/0`, `InputCoverage/3`, `ComponentProducer/5`, `RegistryRelease/0` |
| `rcdailey/home-ops` | `.`, `kubernetes/apps` | `SyncProjection/15`, `InputCoverage/3`, `ComponentProducer/5`, `EntryPackages/89`, `RegistryRelease/4` |

flate's controllers follow the design of `flux-local`. The owner-removal regression from fuzz input `392c59303030303030` checks static discovery of an ownerless package. A suspended or replacement owner keeps ownership. The local chart variant removes the last Kustomization during a template edit and checks source aliases and HelmRelease admission.

## Independent render model

The tests in `internal/engine/orchestrator` build bounded before and after
fixtures in temporary directories. `FuzzRenderTrees_IndependentModel` uses the
byte decoder and compares the full and changed-only renders for both sides.
The first byte chooses a seed. The second chooses a feature variant, with its
high bit requesting directory comparison. Three-byte instructions compose
content, comment, rename, identity, namespace, path, suspension, unconsumed-file
and owner-removal edits. The `ff` prefix encodes the four metamorphic controls.
Unsupported combinations are counted. The decoder records replayable file and
producer operations, bounded to 12 producers, 48 files/documents, depth 4, three
namespaces, two sources, 4-KiB bodies and 24 operations. `0300` and `0301`
retain the optional-input directory and public committed-baseline witnesses.

Set `FLATE_E8_ARTIFACT_ROOT` to the build artifact directory to retain failing
bytes, readable worlds, operations, expected/actual identities and reproduction
argv. Diagnostic chart archives are rendered as hex. `TestRenderTrees_IndependentModel_Metamorphic`
checks disjoint growth, source renaming, reverse edits, equivalent placement and
two explicit successful replays. Fixture commits use go-git. No test subprocess
or shared generated fixture is required. The corpus includes pinned/alias and
second-source collisions with dirty-byte controls, local chart archives,
generators, components, ancestor-injected patches, owner/source/root/group moves,
ignore flips, empty output and unavailable data/CRDs. Shallow and missing-tree
controls assert baseline admission failure without claiming a completed render.

## Memory, sparse checkouts and scheduling

Use these commands from the repository root. A skipped test gives no evidence for that workload. The first command checks the ordinary memory and sparse controls with race instrumentation. The second exercises the exact sparse and containment workloads, serializing test processes while preserving their internal concurrency. The two cache checks use the default garbage collector setting with different soft memory limits.

```fish
go test -race ./internal/engine/orchestrator ./internal/engine/baseline ./internal/engine/source/gittree ./internal/engine/source/cache ./internal/engine/change -run 'Memory|Sparse|LazyBaseReads' -count=1 -v
env FLATE_E8_SLOW=1 go test ./internal/engine/baseline ./internal/engine/source/gittree ./internal/engine/orchestrator -run '^(TestAutoResolve_SparseGitMemory|TestSelection_SparseGitBodies|TestGitView_SparseBodyReads)$/^exact$|^TestRender_MemorySparseGit$/^sparse-git$|^TestRender_MemoryContained$' -count=1 -v -p=1 -parallel=1
env -u GOGC FLATE_E8_SLOW=1 GOMEMLIMIT=128MiB go test ./internal/engine/source/cache -run '^TestAcquire_MemoryRetirement$' -count=1 -v -parallel=1
env -u GOGC FLATE_E8_SLOW=1 GOMEMLIMIT=256MiB go test ./internal/engine/source/cache -run '^TestAcquire_MemoryRetirement$' -count=1 -v -parallel=1
env FLATE_E8_SLOW=1 go test -race ./internal/engine/schedule ./internal/engine/orchestrator -run '^(TestScheduler_ScaleDAG|TestDAG_ScalePublications)$' -count=1
go test -race -count=1 ./test/reach -run '^TestRenderTrees_(Reach|ReachScale)$'
```

The exact sparse workload uses a committed 256 MiB blob among 12,000 files. The same blob is present in both commits. A consumed edit and disjoint growth test change detection and exclusion. The three `exact` subtests and `TestRender_MemorySparseGit/sparse-git` ran without skips. Reader counters cover calibrated tree walks and selected comparisons. They do not cover every checkout hash, admission, filter, fetch or render. The missing historical blob and directory controls separately check admission and body reads.

`TestRender_MemoryContained` runs cold and warm controls at concurrency 16. It checks the terminal membership of 500 Kustomizations, 500 HelmReleases and 10,000 ConfigMaps with 1,024-byte payloads. `TestAcquire_MemoryRetirement` covers memory and disk, warm reuse, refresh while an old payload is retained, release, close and bounded reacquisition. The routine size is eight 32 KiB files. Both explicit limits ran with 64 one MiB files. Heap samples include the whole process. A process RSS or cgroup claim requires a separate measurement.

The scheduler and orchestrator tests exercise 160 producers in routine runs and 1,000 with `FLATE_E8_SLOW=1`, ten publications each, depth 64 and diamond fan-in 64. Both bounds of 2 and 16 ran under the race detector. Barriers hold the first runnable dispatches until the concurrency bound is reached. Assertions follow structural completion and task drain.

### Synchronization controls

| Behavior | Tests |
| --- | --- |
| Listener registration and parked replay | `TestStore_AddListenerNoFlush_NoMissedConcurrentWrites`, `TestStore_ListenerSnapshots`, `TestRecordEmitted_ParkedSnapshotReplay` |
| Selection before child visibility and late data | `TestEmit_OwnershipPrecedesArrivals`, `TestFilter_AddExtendsKeepSetAtRuntime`, `TestDAG_KeepBeforeLateDataPublication` |
| Shared fetches and cancellation before owner closure | `TestAcquire_SharedWaiterCancellation`, `TestRemoteInput_CancelQueuedGitBase`, `TestAcquire_CancelStopsContextIgnoringProducer`, `TestRenderTrees_CancellationJoinsBeforeCacheClose` |
| Missing dependencies, failure recovery and panic handling | `TestScheduler_RegisteredDependencyGraphs`, `TestScheduler_RegisteredFailureRecovery`, `TestDAGDispatcher_RecoveredAndPrimaryFailures`, `TestService_PanicCountedAndRecovered`, `TestYieldSlot_PanicRestoresSlot`, `TestScheduler_RunDispatchPanic`, `TestFinalize_DispatchPanic` |

### Shared-owner render

`TestRender_MemorySharedOwner/local` checks two fresh render instances over the same memory cache owner with two producers and 20 objects, identical output and one payload fill. The optional `home_plex` test uses the internal orchestrator with a local checkout containing `kubernetes/apps` and a selectable HelmRelease named `media/plex`. Set `FLATE_E8_HOME` to the absolute path of a checkout you have permission to use.

```fish
env FLATE_E8_SLOW=1 go test -race -count=1 -v ./internal/engine/orchestrator -run '^TestRender_MemorySharedOwner$/^home_plex$'
```

Both subtests passed with a synthetic checkout built from the typed Plex fixture. The two selections produced identical, nonempty digests. This exercises the external directory path without measuring a real home repository. The optional test requires the caller to establish repository identity and chart availability. It reproduces the CLI's Git, retry, concurrency, Kubernetes and omission settings with chart digest tracking disabled explicitly.

### External measurement references

Historical comparison pins are home-ops `d2a8c47f99f2614003f037e455b374e7b616edd0`, angelnu `872f8a1baebedfdcce40c580b509e038d0242ec1` and Biohazard `4e4bb6180d6417990dc5f195852730ed77a3142f`. Verify the checkout, flags and source eligibility before comparing an external run. These rows specify the collector inputs. The generated test suite measures none of these external performance targets.

| Workload | Measurement |
| --- | --- |
| MEM-3-COLD and MEM-3-WARM | From the pinned home-ops root, run `flate build hr plex -n media -p kubernetes/apps --log-level debug --no-progress` with `FLATE_DISABLE_CHART_DIGEST_TRACKING=true`. Start cold in a fresh process without a cache directory. For warm runs reuse an explicit absolute `--cache-dir` across fresh processes. Historical cold limits were 2 CPU seconds and 250 MiB peak RSS. The warm objective was approximately 100 MiB. Report the shared-owner engine test separately. |
| MEM-B11-ANGELNU, MEM-B11-GC128 and MEM-B11-GC256 | Use the pinned angelnu checkout with `flate build all -p clusters/prod --log-level debug --no-progress` and an explicit warm cache directory. Verify options before comparing the 261 MiB target. Repeat the source and full-render measurements under each soft heap limit at default GOGC alongside the cache lifecycle tests. |
| MEM-ALL-HOME and MEM-ALL-BIO | From each pinned root run `flate build all --log-level debug --no-progress` with `-p kubernetes/apps` or `-p kube/clusters/biohazard/flux`, respectively. Keep default concurrency and record cold or reused cache state, including the home-ops digest override. |
| MEM-SPARSE and MEM-CONTAINED | Measure each exact test in a clean process without instrumentation, recording startup, fixture creation and commit validation. For containment use a delegated Linux cgroup with swap off. Report the proposed 1 GiB process and 2 GiB cgroup limits separately. |

Record stamped binary identity, argv, working directory, overrides, cache directory, CPU user and system times, normalized peak RSS, wall time, exit or signal, stdout digest and available work counts. Record gaps in phase coverage and collector calibration. Persistent render claims require an eligible stamped binary. Linux containment also requires effective memory and swap limits, peak, events, OOM and teardown. A macOS run cannot establish those results.
