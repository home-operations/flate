package manifest

import (
	"maps"
	"path/filepath"
	"slices"

	"github.com/home-operations/flate/internal/core/kustpath"
)

// ClaimInput MUST use the captured source's index coordinate and native components.
type ClaimInput struct {
	Declaration BaseManifest
	Base        string
	Root        string
	IndexRoot   string
	Components  []string
	Pinned      bool
}

// CaptureClaims MUST preserve discovery facts while current declarations replace their claims.
func (i *DiscoveryIndex) CaptureClaims(inputs []ClaimInput) *DiscoveryIndex {
	if len(inputs) == 0 {
		return i
	}
	index := *i
	index.Records = maps.Clone(i.Records)
	if index.Records == nil {
		index.Records = make(map[NamedResource]DiscoveryRecord, len(inputs))
	}
	index.Claims = make(map[string][]NamedResource, len(i.Claims)+len(inputs))
	replaced := make(map[NamedResource]bool, len(inputs))
	for n := range inputs {
		input := &inputs[n]
		id := input.Declaration.Named()
		replaced[id] = true
		record := index.Records[id]
		record.Declaration, record.Pinned = input.Declaration, input.Pinned
		index.Records[id] = record
		for _, claim := range input.claims() {
			index.Claims[claim.Prefix] = append(index.Claims[claim.Prefix], id)
		}
	}
	for prefix, owners := range i.Claims {
		if len(index.Claims[prefix]) == 0 && canBorrowClaimGroup(owners, replaced) {
			index.Claims[prefix] = owners
			continue
		}
		for _, owner := range owners {
			if !replaced[owner] {
				index.Claims[prefix] = append(index.Claims[prefix], owner)
			}
		}
	}
	for prefix, owners := range index.Claims {
		if !slices.IsSortedFunc(owners, NamedResource.Compare) {
			slices.SortFunc(owners, NamedResource.Compare)
		}
		index.Claims[prefix] = slices.Compact(owners)
	}
	return &index
}

func canBorrowClaimGroup(owners []NamedResource, replaced map[NamedResource]bool) bool {
	for n, owner := range owners {
		if replaced[owner] || n != 0 && owners[n-1].Compare(owner) >= 0 {
			return false
		}
	}
	return len(owners) != 0
}

// ClaimMatcher borrows the index to test one replacement against each peer group.
func (i *DiscoveryIndex) ClaimMatcher(in *ClaimInput) func(file string, source, subject NamedResource) bool {
	owner := in.Declaration.Named()
	record := i.Records[owner]
	record.Declaration, record.Pinned = in.Declaration, in.Pinned
	claims := in.claims()
	return func(file string, source, subject NamedResource) bool {
		query := i.claimSubject(file, source, subject)
		if !query.allows(&record) || ownsClaim(owner, &record, &query) {
			return false
		}
		match := func(prefix string) bool {
			if !slices.ContainsFunc(claims, func(claim KSClaim) bool { return claim.Prefix == prefix }) {
				return false
			}
			// A structural declaration that claims itself vetoes its entire peer group.
			return !subject.KindInfo().Structural ||
				!slices.ContainsFunc(i.Claims[prefix], func(peer NamedResource) bool {
					other := i.Records[peer]
					return peer != owner && query.allows(&other) && ownsClaim(peer, &other, &query)
				})
		}
		return query.includeDirectory && match(file+"/") || query.matchPrefix(file, match)
	}
}

func (in *ClaimInput) claims() []KSClaim {
	ks, structural := in.Declaration.(interface {
		appendClaims([]KSClaim, string, []string) []KSClaim
	})
	if !structural {
		return nil
	}
	claims := ks.appendClaims(nil, in.Base, in.Components)
	out := claims[:0]
	for _, claim := range claims {
		prefix := filepath.Clean(claim.Prefix)
		if in.IndexRoot != "" {
			var err error
			prefix, err = filepath.Rel(in.IndexRoot, filepath.Join(in.Root, claim.Prefix))
			if err != nil {
				continue
			}
		}
		claim.Prefix = kustpath.ClaimPrefix(filepath.ToSlash(prefix))
		out = append(out, claim)
	}
	return out
}
