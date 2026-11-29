package store

// CompleteCheckout excludes filtered and composed views from checkout reuse.
func (a *SourceArtifact) CompleteCheckout() bool {
	return a.WorkingTree() && a.Extent == ExtentInput
}
