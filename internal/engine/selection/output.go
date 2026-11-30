package selection

func (b *batchSelection) selectOutput(doc map[string]any, namespace string) bool {
	c := b.collection
	if !c.side.includes(namespace) {
		peer := c.other
		peerEligible := !b.local && peer != nil && !peer.run.Absent
		if !peerEligible || !peer.includes(namespace) {
			return false
		}
	}
	md, _ := doc["metadata"].(map[string]any)
	actual, _ := md["labels"].(map[string]any)
	for key, value := range c.labels {
		if got, ok := actual[key]; !ok || got != value {
			return false
		}
	}
	return true
}
