// Package fluxgen generates local Flux scenarios from reproducible input choices.
package fluxgen

// Tier selects a family of layouts.
type Tier uint8

// Single and Pair generate one and two feature placements, respectively.
const (
	Single Tier = iota + 1
	Pair
)

// Feature identifies the Flux or Kustomize relationship under test.
type Feature uint8

// The feature order determines the first seed draw.
const (
	RootKS Feature = iota + 1
	Nested
	Component
	Patch
	NamespaceXform
	DependsOn
	DependsOnXNS
	HelmLocal
	ValuesFrom
	Substitute
	SubstituteFromProduced
	ResourceSetInputs
	ArtifactFanout
	FluxInstanceRoot
	Conflict
)

// EditKind identifies the difference between two snapshots.
type EditKind uint8

// The edit order determines the second seed draw.
const (
	Add EditKind = iota + 1
	Remove
	Rename
	EditInput
	EditValues
	NoOp
)

// Mode selects how the CLI locates the comparison base.
type Mode uint8

// The comparison order determines the third seed draw.
const (
	Committed Mode = iota + 1
	Directories
	Dirty
)

// Side selects a tree. DirtyTree and Head have identical file contents.
type Side uint8

// Snapshots address file content independently of Git state.
const (
	Base Side = iota + 1
	Head
	DirtyTree
)

// Workload records the file, identity and image of a Deployment.
type Workload struct {
	File  string `json:"file"`
	Name  string `json:"name"`
	Image string `json:"image"`
}

// Owner records a Flux Kustomization and its primary workload.
type Owner struct {
	Name      string   `json:"name"`
	Namespace string   `json:"namespace"`
	Path      string   `json:"path"`
	Role      string   `json:"role,omitempty"`
	Workload  Workload `json:"workload"`
}

// Edit records a workload addition, removal or replacement and any feature input change.
type Edit struct {
	Kind               EditKind `json:"kind"`
	Owner              int      `json:"owner"`
	Workload           Workload `json:"workload,omitzero"`
	Value              string   `json:"value,omitempty"`
	MissingInput       bool     `json:"missingInput,omitempty"`
	PatchConsumer      bool     `json:"patchConsumer,omitempty"`
	WorkloadAnnotation string   `json:"workloadAnnotation,omitempty"`
}

// Exits records the full and diff command results for a scenario.
type Exits struct {
	ProbeExits [2]int `json:"probeExits"`
	Diff       int    `json:"diff"`
}

// Placement indexes the participating owners in declaration order. Peer is -1 for an unshared Component.
type Placement struct {
	Providers      *ProviderGroup `json:"providers,omitempty"`
	Feature        Feature        `json:"feature"`
	Subject        int            `json:"subject"`
	Peer           int            `json:"peer"`
	ValuesFromPeer bool           `json:"valuesFromPeer,omitempty"`
	Chart          *ChartOrigin   `json:"chart,omitempty"`
}

// Spec holds the complete input to the tree and scenario writers.
type Spec struct {
	Seed       uint64      `json:"seed"`
	Tier       Tier        `json:"tier"`
	Mode       Mode        `json:"mode"`
	Entry      string      `json:"entry"`
	Owners     []Owner     `json:"owners"`
	Placements []Placement `json:"placements"`
	Value      string      `json:"value"`
	Edit       Edit        `json:"edit"`
	Exits      Exits       `json:"exits"`
}
