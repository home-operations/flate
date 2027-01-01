package kustomize

// generate.go mirrors fluxcd/pkg/kustomize.Generator.GenerateManifest on an
// injected filesystem. The upstream generator constructs its own disk filesystem,
// so flate merges Flux specs into private construction overlays in memory.

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	fluxapis "github.com/fluxcd/pkg/apis/kustomize"
	fluxkustomize "github.com/fluxcd/pkg/kustomize"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/konfig"
	"sigs.k8s.io/kustomize/api/provider"
	kustypes "sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/filesys"
	"sigs.k8s.io/yaml"

	"github.com/home-operations/flate/internal/engine/kustomize/kustomizeinput"
	"github.com/home-operations/flate/internal/engine/kustomize/patch"
	"github.com/home-operations/flate/pkg/manifest"
)

// Flux Kustomization spec field names (mirrors the unexported consts in
// fluxcd/pkg/kustomize/kustomize_generator.go).
const (
	specField             = "spec"
	targetNSField         = "targetNamespace"
	patchesField          = "patches"
	componentsField       = "components"
	ignoreComponentsField = "ignoreMissingComponents"
	patchesSMField        = "patchesStrategicMerge"
	patchesJSON6902Field  = "patchesJson6902"
	imagesField           = "images"
	namePrefixField       = "namePrefix"
	nameSuffixField       = "nameSuffix"
	buildMetadataField    = "buildMetadata"
)

type generatedManifest struct {
	recipe *kustypes.Kustomization
	data   []byte
	path   string
}

type generatedInputError struct {
	error

	scanPath, configKind string
}

func (e *generatedInputError) Error() string { return e.message(e.scanPath) }

func (e *generatedInputError) Unwrap() error {
	if e.configKind != "" {
		return nil
	}
	return e.error
}

func (e *generatedInputError) message(path string) string {
	switch {
	case e.scanPath == "":
		return e.error.Error()
	case e.configKind != "":
		return fmt.Sprintf(
			"%s: looks like a misnamed kustomization file (kind %s); rename it to %s or remove it",
			path, e.configKind, konfig.DefaultKustomizationFileName(),
		)
	default:
		return fmt.Sprintf("failed to decode Kubernetes YAML from %s: %v", path, e.error)
	}
}

type diagnosedInputError struct {
	decode *generatedInputError
	path   string
}

func (e *diagnosedInputError) Error() string { return e.decode.message(e.path) }
func (e *diagnosedInputError) Unwrap() error { return e.decode }

func (p renderPaths) generationError(err error) error {
	if decode, ok := errors.AsType[*generatedInputError](err); ok && decode.scanPath != "" {
		err = &diagnosedInputError{decode: decode, path: p.file(decode.scanPath)}
	}
	return fmt.Errorf("flux kustomize generator: %w", err)
}

func generateFiles(req *RenderRequest, memFS *treeFS, dir string) (generatedManifest, error) {
	if req.Spec == nil {
		file, _ := kustomizationFileIn(memFS, dir)
		return generatedManifest{path: file}, nil
	}
	document, err := req.Spec.RenderDocument()
	if err != nil {
		return generatedManifest{}, err
	}
	generated, err := generateManifest(memFS, dir, document)
	if err != nil {
		return generatedManifest{}, req.diagnosticPaths(memFS.root).generationError(err)
	}
	err = writeGeneratedManifest(memFS, &generated)
	return generated, err
}

func writeGeneratedManifest(memFS *treeFS, generated *generatedManifest) error {
	if generated.data != nil {
		if err := memFS.WriteFile(generated.path, generated.data); err != nil {
			return fmt.Errorf("write kustomization.yaml: %w", err)
		}
	}
	return nil
}

func generateManifest(
	fsys filesys.FileSystem, dirPath string, obj map[string]any,
) (generatedManifest, error) {
	file, loadErr := loadKustomization(fsys, dirPath)
	if loadErr != nil {
		return generatedManifest{}, loadErr
	}
	kus := file.recipe
	if err := setNestedString(&kus.Namespace, obj, specField, targetNSField); err != nil {
		return generatedManifest{}, err
	}
	if err := setNestedString(&kus.NamePrefix, obj, specField, namePrefixField); err != nil {
		return generatedManifest{}, err
	}
	if err := setNestedString(&kus.NameSuffix, obj, specField, nameSuffixField); err != nil {
		return generatedManifest{}, err
	}

	patches, patchErr := decodeTypedSlice[fluxapis.Patch](obj, specField, patchesField)
	if patchErr != nil {
		return generatedManifest{}, fmt.Errorf("unable to get patches: %w", patchErr)
	}
	for _, p := range patches {
		kus.Patches = append(kus.Patches, kustypes.Patch{
			Patch:  p.Patch,
			Target: patch.AdaptSelector(p.Target),
		})
	}

	if err := appendGeneratedComponents(kus, fsys, dirPath, obj); err != nil {
		return generatedManifest{}, err
	}

	if err := appendVersionedPatches(kus, obj); err != nil {
		return generatedManifest{}, err
	}

	if err := applyGeneratedImages(kus, obj); err != nil {
		return generatedManifest{}, err
	}

	buildMetadata, _, err := unstructured.NestedStringSlice(obj, specField, buildMetadataField)
	if err != nil {
		return generatedManifest{}, fmt.Errorf("unable to get buildMetadata: %w", err)
	}
	if len(buildMetadata) > 0 {
		kus.BuildMetadata = buildMetadata
	}

	file.data, err = yaml.Marshal(kus)
	//nolint:wrapcheck // Flux returns this YAML diagnostic and its cause unchanged.
	return file, err
}

// An absent Flux field must leave the value from the package intact.
func setNestedString(dst *string, obj map[string]any, fields ...string) error {
	v, ok, err := unstructured.NestedString(obj, fields...)
	if err != nil {
		//nolint:wrapcheck // Preserve Flux's nested-field diagnostic and cause.
		return err
	}
	if ok {
		*dst = v
	}
	return nil
}

func kustomizationFileIn(fsys filesys.FileSystem, dir string) (string, bool) {
	for file := range kustomizeinput.Builders(dir, func(file string) (bool, bool) {
		present := fsys.Exists(file)
		return present, present && fsys.IsDir(file)
	}) {
		return file, true
	}
	return "", false
}

func loadKustomization(fsys filesys.FileSystem, dirPath string) (generatedManifest, error) {
	kus := &kustypes.Kustomization{
		APIVersion: kustypes.KustomizationVersion,
		Kind:       kustypes.KustomizationKind,
	}
	if kpath, ok := kustomizationFileIn(fsys, dirPath); ok {
		data, err := fsys.ReadFile(kpath)
		if err != nil {
			//nolint:wrapcheck // Preserve Flux's filesystem diagnostic, including its path and cause.
			return generatedManifest{}, err
		}
		if err := yaml.Unmarshal(data, kus); err != nil {
			return generatedManifest{}, &generatedInputError{error: err}
		}
		// Flux keeps an otherwise empty kustomization buildable.
		if len(kus.Resources) == 0 {
			kus.BuildMetadata = []string{"originAnnotations"}
		}
		return generatedManifest{path: kpath, recipe: kus}, nil
	}

	// CleanedAbs and Walk MUST use the same mounted path prefix so resource
	// entries remain relative to the build root.
	base, _, err := fsys.CleanedAbs(dirPath)
	if err != nil {
		//nolint:wrapcheck // Preserve Flux's filesystem diagnostic, including its path and cause.
		return generatedManifest{}, err
	}
	files, err := scanManifests(fsys, base.String())
	if err != nil {
		return generatedManifest{}, err
	}

	for i, file := range files {
		// Flux replaces the base with ".". Trimming the separator also handles a mounted root of "/".
		rel := strings.TrimPrefix(strings.TrimPrefix(file, base.String()), "/")
		files[i] = "./" + rel
	}
	kus.Resources = files
	if len(kus.Resources) == 0 {
		kus.Namespace = "_placeholder"
	}
	return generatedManifest{path: filepath.Join(dirPath, konfig.DefaultKustomizationFileName()), recipe: kus}, nil
}

// scanManifests walks base collecting the YAML files usable as kustomization
// resources: a sub-directory that itself carries a kustomization file is added
// as a resource and not descended into; every other .yaml/.yml file is added
// once it parses as Kubernetes YAML. Mirrors the like-named flux function
// (filter==false: no sourceignore consulted — that filtering happens at the
// filesystem, see ignorefs.go).
func scanManifests(fsys filesys.FileSystem, base string) ([]string, error) {
	var paths []string
	rf := provider.NewDefaultDepProvider().GetResourceFactory()
	local, _ := fsys.(*treeFS)

	err := fsys.Walk(base, func(path string, info os.FileInfo, err error) (walkErr error) {
		switch {
		case err != nil:
			return err
		case path == base:
			return nil
		case info.IsDir():
			if _, ok := kustomizationFileIn(fsys, path); !ok {
				return nil
			}
			paths = append(paths, path)
			return filepath.SkipDir
		}
		if ext := filepath.Ext(path); ext != ".yaml" && ext != ".yml" {
			return nil
		}
		contents, err := fsys.ReadFile(path)
		if err != nil {
			//nolint:wrapcheck // The scan retains Flux's filesystem diagnostic and cause.
			return err
		}
		if parsed, parseErr := local.scannedManifest(path); parsed {
			if parseErr == nil {
				paths = append(paths, path)
			}
			return parseErr
		}
		// The kustomize YAML parser can panic on (accidentally) invalid object
		// data; recover so one bad file fails its own scan rather than the run.
		defer func() {
			if r := recover(); r != nil {
				walkErr = fmt.Errorf("recovered from panic while parsing YAML file %s: %v", filepath.Base(path), r)
			}
		}()
		if _, err := rf.SliceFromBytes(contents); err != nil {
			// A kustomize Kustomization/Component config decodes as a resource
			// without metadata.name and fails cryptically. The usual cause is a
			// misnamed kustomization file (e.g. "kustomzation.yaml"), which the
			// scan then treats as a resource — say so plainly instead.
			return &generatedInputError{
				error: err, scanPath: path, configKind: kustomizeConfigKind(contents),
			}
		}
		paths = append(paths, path)
		return nil
	})
	//nolint:wrapcheck // Preserve upstream walker errors and callback recovery errors unchanged.
	return paths, err
}

// A failed walk only proves parsing for files whose bytes it already read.
func (t *treeFS) scannedManifest(file string) (bool, error) {
	if t == nil || t.generationFailure == nil {
		return false, nil
	}
	relative, ok := t.rec.rel(file)
	prior := t.generationFailure
	hash := t.rec.files[relative]
	if !ok || hash == "" || hash != prior.files[relative] {
		return false, nil
	}
	if file == prior.decode.scanPath {
		return true, new(*prior.decode)
	}
	return true, nil
}

// kustomizeConfigKind reports the kustomize config kind (Kustomization or
// Component) when b is a kustomize.config.k8s.io document, else "". The resource
// scan uses it to recognize a misnamed kustomization file — which would
// otherwise fail to decode as a Kubernetes object on the missing metadata.name —
// and report it clearly.
func kustomizeConfigKind(b []byte) string {
	var head struct {
		APIVersion string `json:"apiVersion"`
		Kind       string `json:"kind"`
	}
	if err := yaml.Unmarshal(b, &head); err != nil {
		return ""
	}
	if !strings.HasPrefix(head.APIVersion, manifest.KustomizeDomain+"/") {
		return ""
	}
	if head.Kind == kustypes.KustomizationKind || head.Kind == kustypes.ComponentKind {
		return head.Kind
	}
	return ""
}

// decodeTypedSlice reads a nested []any field and converts each element into T
// via the unstructured converter. It is the shared body of flux's four
// near-identical getters (getPatches / getPatchesStrategicMerge /
// getPatchesJson6902 / getImages) — same converter, same accumulate-on-error
// semantics, same diagnostic text — collapsed into one generic helper. A
// missing field yields (nil, nil), matching flux's ok==false return.
func decodeTypedSlice[T any](obj map[string]any, fields ...string) ([]T, error) {
	raw, ok, err := unstructured.NestedSlice(obj, fields...)
	if err != nil {
		//nolint:wrapcheck // Preserve Flux's nested-field diagnostic and cause.
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	res := make([]T, 0, len(raw))
	var resultErr error
	for k, p := range raw {
		m, ok := p.(map[string]any)
		if !ok {
			resultErr = errors.Join(resultErr, fmt.Errorf("unable to convert patch %d to map[string]interface{}", k))
		}
		var t T
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(m, &t); err != nil {
			resultErr = errors.Join(resultErr, err)
		}
		res = append(res, t)
	}
	return res, resultErr
}

func appendVersionedPatches(kus *kustypes.Kustomization, obj map[string]any) error {
	patchesSM, err := decodeTypedSlice[apiextensionsv1.JSON](obj, specField, patchesSMField)
	if err != nil {
		return fmt.Errorf("unable to get patchesStrategicMerge: %w", err)
	}
	for _, p := range patchesSM {
		kus.PatchesStrategicMerge = append(kus.PatchesStrategicMerge, kustypes.PatchStrategicMerge(p.Raw))
	}

	patchesJSON, err := decodeTypedSlice[fluxapis.JSON6902Patch](obj, specField, patchesJSON6902Field)
	if err != nil {
		return fmt.Errorf("unable to get patchesJson6902: %w", err)
	}
	{
		pValues := patchesJSON
		for pIndex := range pValues {
			p := pValues[pIndex]
			raw, marshalErr := json.Marshal(p.Patch)
			if marshalErr != nil {
				//nolint:wrapcheck // Flux forwards JSON6902 encoding failures unchanged.
				return marshalErr
			}
			kus.PatchesJson6902 = append(kus.PatchesJson6902, kustypes.Patch{
				Patch:  string(raw),
				Target: patch.AdaptSelector(&p.Target),
			})
		}
	}

	return nil
}

func applyGeneratedImages(kus *kustypes.Kustomization, obj map[string]any) error {
	images, err := decodeTypedSlice[fluxapis.Image](obj, specField, imagesField)
	if err != nil {
		return fmt.Errorf("unable to get images: %w", err)
	}
	for _, image := range images {
		if i := slices.IndexFunc(kus.Images, func(img kustypes.Image) bool {
			return img.Name == image.Name
		}); i >= 0 {
			if image.NewName != "" {
				kus.Images[i].NewName = image.NewName
			}
			// Tag and digest select one version; overriding either must clear
			// the other so a stale digest cannot defeat a new tag at pull time.
			if image.NewTag != "" || image.Digest != "" {
				kus.Images[i].NewTag = image.NewTag
				kus.Images[i].Digest = image.Digest
			}
		} else {
			kus.Images = append(kus.Images, kustypes.Image{
				Name:    image.Name,
				NewName: image.NewName,
				NewTag:  image.NewTag,
				Digest:  image.Digest,
			})
		}
	}

	return nil
}

func appendGeneratedComponents(
	kus *kustypes.Kustomization,
	fsys filesys.FileSystem,
	dirPath string,
	obj map[string]any,
) error {
	components, _, err := unstructured.NestedStringSlice(obj, specField, componentsField)
	if err != nil {
		return fmt.Errorf("unable to get components: %w", err)
	}
	ignoreMissing, _, _ := unstructured.NestedBool(obj, specField, ignoreComponentsField)
	for _, component := range components {
		if !fluxkustomize.IsLocalRelativePath(component) {
			return fmt.Errorf("component path '%s' must be local and relative", component)
		}
		if !fsys.Exists(filepath.Join(dirPath, component)) && ignoreMissing {
			continue
		}
		kus.Components = append(kus.Components, component)
	}

	return nil
}
