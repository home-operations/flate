package manifest

// DocumentBatch borrows immutable output slices. Absent Identities use the parent's emission policy,
// or the empty policy without a parent.
// Supplied identities MUST match Documents in length and order. Both slices MUST remain immutable.
type DocumentBatch struct {
	Parent     BaseManifest     `json:"Parent"`
	Documents  []map[string]any `json:"Documents"`
	Identities []NamedResource  `json:"Identities"`
}

// Validate accepts omitted identities, but supplied identities must cover the entire batch.
func (b DocumentBatch) Validate() error {
	if n := len(b.Identities); n != 0 && n != len(b.Documents) {
		return inputf("identity count %d does not match document count %d", n, len(b.Documents))
	}
	return nil
}

// IdentityAccessor borrows both slices. Indices MUST come from this batch's immutable Documents.
func (b DocumentBatch) IdentityAccessor() (func(int) NamedResource, error) {
	if err := b.Validate(); err != nil {
		return nil, err
	}
	if identities := b.Identities; len(identities) != 0 {
		return func(i int) NamedResource { return identities[i] }, nil
	}
	var policy EmissionPolicy
	if b.Parent != nil {
		policy = b.Parent.EmissionPolicy()
	}
	documents := b.Documents
	return func(i int) NamedResource { return policy.EmittedIdentity(documents[i]) }, nil
}
