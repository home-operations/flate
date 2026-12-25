package store

import (
	"sync/atomic"

	"github.com/home-operations/flate/pkg/manifest"
)

// The inline registration and first block cover all three artifact facets.
const minRegistrationBlock = 2

func (r *ReadSet) input(id manifest.NamedResource) *Input {
	if input := r.findInput(id); input != nil {
		r.last = input
		return input
	}
	return r.allocateInput(id)
}

func (r *ReadSet) details(input *Input) *inputDetails {
	if details := input.details.Load(); details != nil {
		return details
	}
	if len(r.spareDetails) == 0 {
		r.spareDetails = make([]inputDetails, max(1, allocationGrowthFactor*cap(r.spareDetails)))
	}
	i := len(r.spareDetails) - 1
	details := &r.spareDetails[i]
	r.spareDetails = r.spareDetails[:i]
	input.details.Store(details)
	return details
}

func (in *Input) productionDetails() *productionCapture {
	if captured := in.productions.Load(); captured != nil {
		return captured
	}
	captured := &in.productionData
	in.productions.Store(captured)
	return captured
}

func (in *Input) cell(kind facet) *registration {
	if kind == objectFacet {
		return &in.object
	}
	if kind == producerFacet {
		return in.production.Load()
	}
	if details := in.details.Load(); details != nil {
		index := kind - conditionFacet
		if kind > producerFacet {
			index--
		}
		return details.cells[index].Load()
	}
	return nil
}

func (r *ReadSet) newRegistration(input *Input, kind facet) *registration {
	if kind == objectFacet {
		return &input.object
	}
	cell := &r.localRegistration
	if r.localRegistered {
		if len(r.spareRegistrations) == 0 {
			size := max(minRegistrationBlock, allocationGrowthFactor*cap(r.spareRegistrations))
			r.spareRegistrations = make([]registration, size)
		}
		i := len(r.spareRegistrations) - 1
		cell = &r.spareRegistrations[i]
		r.spareRegistrations = r.spareRegistrations[:i]
	} else {
		r.localRegistered = true
	}
	return cell
}

func (r *ReadSet) publishRegistration(input *Input, kind facet, cell *registration) {
	if slot := r.registrationSlot(input, kind); slot != nil {
		slot.Store(cell)
	}
}

// A bound input can already have readers when it gains another authority facet.
func (r *ReadSet) registrationSlot(input *Input, kind facet) *atomic.Pointer[registration] {
	if kind == objectFacet {
		return nil
	}
	if kind == producerFacet {
		return &input.production
	}
	index := kind - conditionFacet
	if kind > producerFacet {
		index--
	}
	return &r.details(input).cells[index]
}

// ReserveIndex groups the input and mutable evidence storage for a full admission scan.
func (r *ReadSet) ReserveIndex(index *manifest.DiscoveryIndex) {
	r.reserve(len(index.Records))
	if index != r.store.index.Load() {
		size := 0
		for id := range index.Records {
			size += len(index.Records[id].Productions)
		}
		r.spareProductions = make([]manifest.Production, size)
	}
}

func (r *ReadSet) reserve(count int) {
	for spare := r.spare; spare != nil && count > 0; spare = spare.next {
		count--
	}
	remaining, capacity, allocations := count, r.capacity, 0
	for remaining > 0 {
		capacity = max(1, allocationGrowthFactor*capacity)
		remaining -= capacity
		allocations++
	}
	if allocations <= 1 {
		return
	}
	inputs := make([]Input, count)
	for i := range inputs {
		inputs[i].next, r.spare = r.spare, &inputs[i]
	}
	if r.byID == nil && capacity >= indexedInputBlock {
		r.indexInputs(count)
	}
}

func (r *ReadSet) indexInputs(spare int) {
	length := 0
	for input := r.inputs; input != nil; input = input.next {
		length++
	}
	index := make(map[manifest.NamedResource]*Input, length+spare)
	for input := r.inputs; input != nil; input = input.next {
		if index[input.Ref.NamedResource] == nil {
			index[input.Ref.NamedResource] = input
		}
	}
	r.byID = index
}

func (r *ReadSet) allocateInput(id manifest.NamedResource) *Input {
	var input *Input
	if r.local.derived == 0 {
		input = &r.local
	} else {
		if r.spare == nil {
			r.capacity = max(1, allocationGrowthFactor*r.capacity)
			block := make([]Input, r.capacity)
			for i := range block {
				block[i].next, r.spare = r.spare, &block[i]
			}
			if r.byID == nil && r.capacity >= indexedInputBlock {
				r.indexInputs(r.capacity)
			}
		}
		input, r.spare = r.spare, r.spare.next
	}
	input.Ref.NamedResource, input.next, input.derived = id, r.inputs, initializedInput
	r.inputs = input
	if r.byID != nil {
		r.byID[id] = input
	}
	r.last = input
	return input
}

func (r *ReadSet) attachInput(input *Input) {
	if input.derived&initializedInput != 0 {
		return
	}
	if r.last != nil && r.last.Ref.NamedResource == input.Ref.NamedResource {
		r.last = input
	}
	input.next, r.inputs = r.inputs, input
	input.derived |= initializedInput
	if r.byID != nil {
		r.byID[input.Ref.NamedResource] = input
	}
}
