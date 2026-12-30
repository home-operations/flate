package helm

import (
	"bytes"
	"context"
	"regexp"
	"slices"
	"strings"

	"helm.sh/helm/v4/pkg/chart/common"
	chart "helm.sh/helm/v4/pkg/chart/v2"

	"github.com/home-operations/flate/pkg/manifest"
)

const valuesToken = ".Values"

// StaleValuePaths must remain advisory. Open schemas can accept unused keys,
// and Helm consumes dependency names, conditions and tags outside templates.
// Opaque access to the values map precludes proving any key unused.
func (c *Client) StaleValuePaths(
	ctx context.Context,
	hr *manifest.HelmRelease,
	values map[string]any,
	input *RenderOptions,
) []string {
	if len(values) == 0 {
		return nil
	}
	var loaded chartDescription
	var err error
	if input.Preparation != nil && input.Preparation.chartPrepared {
		loaded = input.Preparation.loaded
	} else {
		loaded, err = c.describeChart(ctx, hr, input.Sources.chartInput(hr))
	}
	if err == nil && loaded.analysis == nil {
		err = c.decodeChart(ctx, &loaded, &RenderOptions{Work: input.Work})
	}
	if err != nil {
		return nil
	}
	return loaded.analyze().unreferencedValuePaths(values)
}

func requiresChartLoader(ch *chart.Chart) bool {
	for _, file := range ch.Raw {
		if file != nil && (file.Name == "requirements.yaml" || file.Name == "requirements.lock") {
			return true
		}
	}
	return slices.ContainsFunc(ch.Dependencies(), requiresChartLoader)
}

var tplValuePath = regexp.MustCompile(`\btpl\s+(?:\(\s*)?\$?\.Values\.(\w+(?:\.\w+)*)`)

var tplAction = regexp.MustCompile(`(?s){{.*?}}`)

// Chart analysis is shared across releases. Keep only the default actions
// and retain the path even when only a release override supplies a template.
func tplActions(value any) string {
	text, _ := value.(string)
	return strings.Join(tplAction.FindAllString(text, -1), "\n")
}

// Subchart tpl paths resolve against their own values.
func tplDefaults(ch *chart.Chart) map[string]string {
	var defaults map[string]string
	for _, file := range ch.Templates {
		if file == nil || !bytes.Contains(file.Data, []byte("tpl")) {
			continue
		}
		for _, match := range tplValuePath.FindAllSubmatch(file.Data, -1) {
			path := string(match[1])
			if _, ok := defaults[path]; ok {
				continue
			}
			if defaults == nil {
				defaults = make(map[string]string)
			}
			value, _ := common.Values(ch.Values).PathValue(path)
			defaults[path] = tplActions(value)
		}
	}
	return defaults
}

func (a *chartAnalysis) unreferencedValuePaths(values map[string]any) []string {
	if a.Templates == "" {
		return nil
	}
	var out []string
	for k := range values {
		if _, ok := a.Allowed[k]; ok {
			continue
		}
		if !valuesKeyReferenced(a.Templates, k) {
			out = append(out, k)
		}
	}
	if len(out) == 0 {
		return nil
	}
	for path, text := range a.TplDefaults {
		if override, err := common.Values(values).PathValue(path); err == nil {
			text = tplActions(override)
		}
		if text == "" {
			continue
		}
		if opaqueValuesAccess([]byte(text)) {
			return nil
		}
		out = slices.DeleteFunc(out, func(key string) bool {
			return valuesKeyReferenced(text, key)
		})
		if len(out) == 0 {
			return nil
		}
	}
	slices.Sort(out)
	return out
}

// Nested conditions resolve under their parent dependency's name; tags share
// the root values table at every depth.
func knownTopLevelKeys(ch *chart.Chart) map[string]struct{} {
	allow := map[string]struct{}{"global": {}}
	if ch == nil {
		return allow
	}
	var hasTags bool
	hasTags = allowDependencyKeys(ch, allow)
	for _, sub := range ch.Dependencies() {
		if n := sub.Name(); n != "" {
			allow[n] = struct{}{}
		}
		hasTags = hasTags || anyDependencyTags(sub)
	}
	if hasTags {
		allow["tags"] = struct{}{}
	}
	return allow
}

// anyDependencyTags reports whether any dependency in ch's tree declares tags.
func anyDependencyTags(ch *chart.Chart) bool {
	if ch == nil {
		return false
	}
	if ch.Metadata != nil {
		for _, d := range ch.Metadata.Dependencies {
			if d != nil && len(d.Tags) > 0 {
				return true
			}
		}
	}
	return slices.ContainsFunc(ch.Dependencies(), anyDependencyTags)
}

// Opaque .Values access suppresses every warning, so its source MUST not be retained.
func chartTemplateText(ch *chart.Chart) string {
	var b strings.Builder
	var add func(*chart.Chart) bool
	add = func(c *chart.Chart) bool {
		if c == nil {
			return true
		}
		for _, f := range c.Templates {
			if f != nil {
				if opaqueValuesAccess(f.Data) {
					return false
				}
				b.Write(f.Data)
				b.WriteByte('\n')
			}
		}
		for _, sub := range c.Dependencies() {
			if !add(sub) {
				return false
			}
		}
		return true
	}
	if !add(ch) {
		return ""
	}
	return b.String()
}

// opaqueValuesAccess reports whether src reads `.Values` in a way that could
// consume an arbitrary key without naming it — ranging or dumping the whole map
// (range .Values, toYaml .Values), binding it to a variable (:= .Values),
// passing it to a template (include "x" .Values), or indexing it with a
// non-literal key (index .Values $k). When true, no key can be proven unused, so
// the caller reports nothing.
//
// The test is structural: every `.Values` token whose next non-space byte is
// neither `.` (a field selector, .Values.foo) nor `"` (a literal index,
// `.Values "foo"` / `index .Values "foo"`) accesses the map as a whole.
func opaqueValuesAccess(src []byte) bool {
	for i := 0; ; {
		j := bytes.Index(src[i:], []byte(valuesToken))
		if j < 0 {
			return false
		}
		next := i + j + len(valuesToken)
		for next < len(src) && (src[next] == ' ' || src[next] == '\t') {
			next++
		}
		if next >= len(src) {
			return true
		}
		if c := src[next]; c != '.' && c != '"' {
			return true
		}
		i += j + len(valuesToken)
	}
}

// valuesKeyReferenced reports whether src names top-level value key — either as
// a dotted field `.Values.<key>` (with a trailing identifier boundary, so
// `.Values.foobar` doesn't satisfy "foo") or as a quoted "<key>" token (the
// index/pluck/hasKey/dig forms). The quoted check is intentionally broad: a
// spurious match only suppresses a warning (a false negative), never invents one.
func valuesKeyReferenced(src, key string) bool {
	if strings.Contains(src, `"`+key+`"`) {
		return true
	}
	needle := valuesToken + "." + key
	for i := 0; ; {
		j := strings.Index(src[i:], needle)
		if j < 0 {
			return false
		}
		end := i + j + len(needle)
		if end >= len(src) || !isIdentByte(src[end]) {
			return true
		}
		i += j + len(needle)
	}
}

func isIdentByte(b byte) bool {
	return b == '_' ||
		(b >= 'a' && b <= 'z') ||
		(b >= 'A' && b <= 'Z') ||
		(b >= '0' && b <= '9')
}

func allowDependencyKeys(ch *chart.Chart, allow map[string]struct{}) bool {
	if ch.Metadata == nil {
		return false
	}
	var hasTags bool

	for _, d := range ch.Metadata.Dependencies {
		if d == nil {
			continue
		}
		if d.Name != "" {
			allow[d.Name] = struct{}{}
		}
		if d.Alias != "" {
			allow[d.Alias] = struct{}{}
		}
		for cond := range strings.SplitSeq(d.Condition, ",") {
			if top, _, _ := strings.Cut(strings.TrimSpace(cond), "."); top != "" {
				allow[top] = struct{}{}
			}
		}
		hasTags = hasTags || len(d.Tags) > 0
	}
	return hasTags
}
