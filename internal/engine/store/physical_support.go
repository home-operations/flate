package store

import "slices"

// Physical support MUST NOT require a current binding: the member that emits an operand can descend
// from it and replace its source, which leaves the operand as the only anchor of that cycle.
func (st *regionState) anchorPhysical(operand bool, members []membership) bool {
	st.physical = operand && !st.unsupplied &&
		slices.ContainsFunc(members, func(m membership) bool { return !m.declaration })
	return st.physical
}

// withdrawUnsuppliedLocked MUST end physical support once no reached member emits the operand.
func (s *Store) withdrawUnsuppliedLocked(region objectRegion) bool {
	withdrawn := false
	for i := range region.states {
		state := &region.states[i]
		if !state.physical {
			continue
		}
		state.unsupplied = !slices.ContainsFunc(s.shardFor(state.id).members[state.id], func(m membership) bool {
			if j, inside := region.position(m.slot.id); inside {
				return !m.declaration && region.states[j].live
			}
			return !m.declaration && m.slot.visible.Load()
		})
		withdrawn = withdrawn || state.unsupplied
	}
	if !withdrawn {
		return false
	}
	for i := range region.states {
		region.states[i].live = false
	}
	return true
}
