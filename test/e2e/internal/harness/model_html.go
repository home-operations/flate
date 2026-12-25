package harness

import (
	"fmt"
	"html/template"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/alecthomas/chroma/v3"
	chromahtml "github.com/alecthomas/chroma/v3/formatters/html"
	"github.com/alecthomas/chroma/v3/lexers"
	"github.com/alecthomas/chroma/v3/styles"
	"github.com/pmezard/go-difflib/difflib"
	"golang.org/x/net/html"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
)

type htmlCell struct {
	Kind string
	No   int
	HTML template.HTML
}
type htmlRow struct {
	Left, Right         htmlCell
	Kind, Fold          string
	OldNo, NewNo, Count int
	HTML                template.HTML
	Hunk, Folded        bool
}

type htmlResource struct {
	ID, Name, Status, Parent, Title, Move string
	Add, Del                              int
	SRows, URows                          []htmlRow
}

// The template owns static layout, CSS and JavaScript. The expected data
// comes only from the generated objects, including the highlighted YAML.
func checkModelHTML(t *testing.T, body string, groups []fluxgen.ChangeGroup) {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	assert.FatalIf(t, !ok, "cannot locate diff template")
	page, err := template.ParseFiles(
		filepath.Join(
			filepath.Dir(file),
			"..",
			"..",
			"..",
			"..",
			"internal",
			"engine",
			"diff",
			"templates",
			"diff.html.tmpl",
		),
	)
	assert.NoError(t, err)
	var css strings.Builder
	style := chromahtml.New(
		chromahtml.WithClasses(true),
		chromahtml.WithModeClasses(true),
		chromahtml.PreventSurroundingPre(true),
	)
	assert.NoError(t, style.WriteCSS(&css, styles.Get("github")))
	css.WriteByte('\n')
	assert.NoError(t, style.WriteCSS(&css, styles.Get("github-dark")))
	type fields map[string]any
	count := 0
	for i := range groups {
		count += len(groups[i].Changes)
	}
	resources := make([]htmlResource, count)
	tree := make([]fields, 0, count)
	remaining := body
	for j := range groups {
		prefix := ""
		if len(groups) > 1 {
			prefix = groups[j].Cluster + ": "
		}
		for k := range groups[j].Changes {
			i := len(tree)
			row, res := &groups[j].Changes[k], &resources[i]
			res.ID, res.Status = "r"+strconv.Itoa(i), string(row.Status)
			res.Name = prefix + row.Namespace + "/" + row.Name
			res.Title = row.Kind + " " + res.Name
			res.Parent = row.Parent.Kind + " " + prefix + row.Parent.NamespacedName()
			if row.Parent.Path != "" {
				res.Parent += " (" + row.Parent.Path + ")"
			}
			if move := row.ProducerChange; move != nil {
				res.Move = fmt.Sprintf(
					"producer: %s %s -> %s %s",
					move.From.Kind,
					move.From.NamespacedName(),
					move.To.Kind,
					move.To.NamespacedName(),
				)
			}
			res.views(t, row)
			tree = append(
				tree,
				fields{"Label": res.Parent, "Kinds": []fields{{"Kind": row.Kind, "Items": []*htmlResource{res}}}},
			)
			remaining = res.checkMarkup(t, remaining)
		}
	}
	assert.FatalIf(t, strings.Contains(remaining, `<section class="resource"`), "unexpected HTML resource section")
	var out strings.Builder
	assert.NoError(t, page.Execute(&out, fields{
		"ChromaCSS": template.CSS(css.String()),
		"Changed":   count, "Added": 0, "Removed": 0, "Resources": resources, "Tree": tree,
	}))
	assertStream(t, "HTML diff", out.String(), body)
}

func (r *htmlResource) checkMarkup(t *testing.T, remaining string) string {
	t.Helper()
	const codeStart = `<td class="diff-code`
	body, tail, found := strings.Cut(remaining, "</section>")
	assert.FatalIf(t, !found, "missing HTML section %q", r.ID)
	check := func(fragment string) {
		before, after, ok := strings.Cut(body, fragment)
		assert.FatalIf(t, !ok || strings.Contains(before, codeStart),
			"missing or misplaced markup %q in %s", fragment, r.ID)
		body = after
	}
	check(fmt.Sprintf("<section class=\"resource\" id=%q>", r.ID))
	check(fmt.Sprintf("<span class=\"status status-%s\">%s</span>%s</h2>", r.Status, r.Status, r.Title))
	const attribution = `<div class="rparent">%s</div>`
	check(fmt.Sprintf(attribution, r.Parent))
	if r.Move != "" {
		check(fmt.Sprintf(attribution, template.HTMLEscapeString(r.Move)))
	}
	for i := range r.SRows {
		row := &r.SRows[i]
		if row.Hunk {
			continue
		}
		for _, cell := range [2]htmlCell{row.Left, row.Right} {
			check(
				fmt.Sprintf(
					"<td class=\"diff-lineno diff-%s\">%d</td>\n            <td class=\"diff-code diff-%s\">%s</td>",
					cell.Kind,
					cell.No,
					cell.Kind,
					cell.HTML,
				),
			)
		}
	}
	for i := range r.URows {
		row := &r.URows[i]
		if !row.Hunk {
			check(fmt.Sprintf("<td class=\"diff-code\">%s</td>", row.HTML))
		}
	}
	assert.FatalIf(t, strings.Contains(body, codeStart), "unexpected HTML cell in %s", r.ID)
	return tail
}

// The model changes one scalar per edited line. Context farther than
// three lines from any edit must be foldable in both views.
func (r *htmlResource) views(t *testing.T, change *diff.Change) {
	t.Helper()
	lines := func(raw []byte) []string {
		var doc map[string]any
		assert.NoError(t, decodeJSON(string(raw), &doc))
		return strings.Split(manifesttest.YAML(doc), "\n")
	}
	old, current := lines(change.Old), lines(change.New)
	if slices.Equal(old, current) {
		return
	}
	assert.FatalIf(t, len(old) != len(current), "model inserted or removed source lines")
	lexer := chroma.Coalesce(lexers.Get("yaml"))
	formatter := chromahtml.New(
		chromahtml.WithClasses(true),
		chromahtml.WithAllClasses(true),
		chromahtml.PreventSurroundingPre(true),
	)
	highlight := func(line, peer string) template.HTML {
		tokens, err := lexer.Tokenise(line)
		assert.NoError(t, err)
		var out strings.Builder
		assert.NoError(t, formatter.Format(&out, styles.Get("github"), tokens))
		text := out.String()
		if line != peer {
			text = highlightEdit(t, text, line, peer)
		}
		return template.HTML(text)
	}
	const context = 3
	groups := difflib.NewMatcher(old, current).GetGroupedOpCodes(context)
	group := 0
	for i, left := range old {
		right, n := current[i], i+1
		l, rhs := htmlCell{"ctx", n, highlight(left, right)}, htmlCell{"ctx", n, highlight(right, left)}
		if left != right {
			l.Kind, rhs.Kind = "del", "add"
			r.Add++
			r.Del++
			r.SRows = append(r.SRows, htmlRow{Left: l, Right: rhs})
			r.URows = append(
				r.URows,
				htmlRow{Kind: l.Kind, OldNo: n, HTML: l.HTML},
				htmlRow{Kind: rhs.Kind, NewNo: n, HTML: rhs.HTML},
			)
			continue
		}
		if group < len(groups) && i >= groups[group][len(groups[group])-1].I2 {
			group++
		}
		end := len(old)
		if group < len(groups) {
			end = groups[group][0].I1
		}
		row := htmlRow{Kind: l.Kind, Left: l, Right: rhs, OldNo: n, NewNo: n, HTML: l.HTML}
		if i < end {
			row.Fold, row.Folded = "g"+strconv.Itoa(group), true
			if i == 0 || !r.SRows[len(r.SRows)-1].Folded {
				marker := htmlRow{Hunk: true, Fold: row.Fold, Count: end - i}
				r.SRows = append(r.SRows, marker)
				r.URows = append(r.URows, marker)
			}
		}
		r.SRows = append(r.SRows, row)
		r.URows = append(r.URows, row)
	}
}

func highlightEdit(t *testing.T, markup, line, peer string) string {
	t.Helper()
	original := line
	for line != "" && peer != "" && line[0] == peer[0] {
		line, peer = line[1:], peer[1:]
	}
	start := len(template.HTMLEscapeString(original[:len(original)-len(line)]))
	for line != "" && peer != "" && line[len(line)-1] == peer[len(peer)-1] {
		line, peer = line[:len(line)-1], peer[:len(peer)-1]
	}
	word := template.HTMLEscapeString(line)
	tokenizer := html.NewTokenizer(strings.NewReader(markup))
	pos := 0
	for tok := tokenizer.Next(); tok != html.ErrorToken; tok = tokenizer.Next() {
		length := len(tokenizer.Raw())
		if tok == html.TextToken {
			if start < length {
				pos += start
				assert.Equal(t, markup[pos:pos+len(word)], word)
				return markup[:pos] + "<span class=\"wd\">" + word + "</span>" + markup[pos+len(word):]
			}
			start -= length
		}
		pos += length
	}
	t.Fatalf("no visible edit in %q", markup)
	return ""
}
