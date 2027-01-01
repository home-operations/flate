package diff

import (
	"strings"

	"github.com/home-operations/flate/pkg/manifest"
)

func documents(snapshot Snapshot) []Doc {
	count := 0
	for i := range snapshot.Manifests {
		count += len(snapshot.Manifests[i].Documents)
	}
	out := make([]Doc, 0, count)
	for i, batch := range snapshot.Manifests {
		parent := objectParent(batch.Parent)
		defaultProducer := manifest.DiagnosticFor(parent.NamedResource, batch.Parent)
		metadata := snapshot.DocumentMetadata[i]
		for j, doc := range batch.Documents {
			document := metadata[j]
			producer := defaultProducer
			if document.Producer != nil {
				producer = *document.Producer
			}
			out = append(out, Doc{
				Manifest: doc, Original: document.Original, Parent: parent, Producer: producer,
			})
		}
	}
	return out
}

func objectParent(obj manifest.BaseManifest) Parent {
	if obj == nil {
		return Parent{}
	}
	parent := Parent{NamedResource: obj.Named()}
	if _, path, ok := obj.SourcePath(); ok {
		parent.Path = strings.TrimPrefix(path, "./")
	}
	return parent
}
