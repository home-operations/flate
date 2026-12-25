package fluxgen

// SingleCoverage preserves required behavior cells while each seed draws fresh structure.
func SingleCoverage(expanded bool) []Choice {
	choices := []Choice{
		{Feature: ArtifactFanout, Edit: Add, Mode: Dirty},
		{Feature: Patch, Edit: Remove, Mode: Committed},
		{Feature: FluxInstanceRoot, Edit: Remove, Mode: Directories},
		{Feature: Conflict, Edit: Remove, Mode: Directories},
		{Feature: Nested, Edit: Rename, Mode: Directories},
		{Feature: Component, Edit: EditInput, Mode: Committed},
		{Feature: DependsOnXNS, Edit: EditInput, Mode: Directories},
		{Feature: HelmLocal, Edit: EditValues, Mode: Committed},
		{Feature: ValuesFrom, Edit: EditValues, Mode: Committed},
		{Feature: ResourceSetInputs, Edit: EditValues, Mode: Directories},
		{Feature: Substitute, Edit: EditValues, Mode: Directories},
		{Feature: SubstituteFromProduced, Edit: EditValues, Mode: Dirty},
		{Feature: RootKS, Edit: NoOp, Mode: Directories},
		{Feature: Component, Edit: EditInput, Mode: Directories, MissingInput: true},
	}
	if !expanded {
		return choices
	}
	var cells [NoOp + 1][Dirty + 1]int
	for _, choice := range choices {
		cells[choice.Edit][choice.Mode]++
	}
	next := NamespaceXform
	for edit := Add; edit <= NoOp; edit++ {
		for mode := Committed; mode <= Dirty; mode++ {
			want := 2
			if edit == EditInput && mode == Directories {
				want++
			}
			for cells[edit][mode] < want {
				choices = append(choices, Choice{Feature: next, Edit: edit, Mode: mode})
				cells[edit][mode]++
				next++
				if next > Conflict {
					next = RootKS
				}
			}
		}
	}
	return choices
}

// PairCoverage retains the conflict and unchanged artifact child controls.
func PairCoverage(expanded bool) []Choice {
	choices := []Choice{
		{Feature: Conflict, PeerFeature: DependsOnXNS, Edit: Add, Mode: Committed},
		{
			Feature: ArtifactFanout, PeerFeature: Nested, Edit: EditInput, Mode: Directories,
			UnchangedArtifactChild: true,
		},
	}
	if !expanded {
		return choices
	}
	for feature := RootKS; feature <= Conflict; feature++ {
		index := len(choices)
		choices = append(choices, Choice{
			Feature: feature, Edit: Add + EditKind(index%int(NoOp)), Mode: Committed + Mode(index%int(Dirty)),
		})
	}
	for len(choices) < 25 {
		index := len(choices)
		choices = append(choices, Choice{
			Feature: RootKS + Feature(index%int(Conflict)),
			Edit:    Add + EditKind(index%int(NoOp)),
			Mode:    Committed + Mode(index%int(Dirty)),
		})
	}
	return choices
}
