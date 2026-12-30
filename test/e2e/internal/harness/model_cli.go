package harness

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"

	"github.com/home-operations/flate/internal/cli"
	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
)

type (
	repositoryGenerator  func(testing.TB, uint64) (*testfixture.Generated, []fluxgen.CLIProperty)
	acquisitionGenerator func(testing.TB, uint64) (*testfixture.Generated, []fluxgen.CLIProperty, bool)
)

func (g repositoryGenerator) local(tb testing.TB, seed uint64) (*testfixture.Generated, []fluxgen.CLIProperty, bool) {
	tb.Helper()
	plan, want := g(tb, seed)
	return plan, want, false
}

// RunRepositories checks each local layout or the single requested replay.
func RunRepositories(t *testing.T, layouts uint64, generate repositoryGenerator) {
	t.Helper()
	RunAcquisitions(t, layouts, generate.local)
}

// RunAcquisitions shares one cutoff across the generated layouts.
func RunAcquisitions(t *testing.T, layouts uint64, generate acquisitionGenerator) {
	t.Helper()
	cutoff := GeneratedCutoff(t)
	RunSeeds(t, layouts, func(t *testing.T, seed uint64) {
		t.Helper()
		CheckAcquisition(t, seed, cutoff, generate)
	})
}

// CheckRepository runs a generated CLI model with local repositories only.
func CheckRepository(t *testing.T, seed uint64, cutoff time.Time, generate repositoryGenerator) {
	t.Helper()
	CheckAcquisition(t, seed, cutoff, generate.local)
}

// CheckAcquisition permits only generator-selected remote cases to open the in-memory Git transport.
func CheckAcquisition(t *testing.T, seed uint64, cutoff time.Time, generate acquisitionGenerator) {
	t.Helper()
	plan, want, fetch := generate(t, seed)

	fixture := OpenGenerated(t, plan, cutoff)
	if !fetch {
		fixture.ForbidGit(t)
	}
	fixture.rejections = make(map[string]Result)
	for i := range want {
		p := &want[i]
		if p.Help != nil {
			// TestNew_FlagInventory and TestNew_CommandInventory check Cobra's input independently.
			root := cli.New("dev", cli.RunConfig{})
			root.InitDefaultHelpCmd()
			root.InitDefaultCompletionCmd(p.Help...)
			cmd, _, err := root.Find(p.Help)
			assert.NoError(t, err)
			cmd.InitDefaultHelpFlag()
			cmd.InitDefaultVersionFlag()
			assert.NoError(t, cmd.ParseFlags(nil))
			cmd.SetUsageFunc(new(cobra.Command).UsageFunc())
			p.Stdout = new(cmd.Short + "\n\n" + cmd.UsageString())
		}
		if strings.Contains(p.Stderr, "@@") {
			p.Stderr = fixture.fixture.Resolve(t, p.Stderr, "")
		}
		if p.Stdout != nil && strings.Contains(*p.Stdout, "@@") {
			p.Stdout = new(fixture.fixture.Resolve(t, *p.Stdout, ""))
		}
		if p.Code != 0 && p.Stdout != nil {
			fixture.rejections[p.Step] = Result{Code: p.Code, Stdout: *p.Stdout, Stderr: p.Stderr}
		}
	}
	results := fixture.Check(t)
	CheckModelDocuments(t, results, want)
	fixture.checkDebug(t, results, want)
}

// CheckModelDocuments compares every decoded document, including extra and duplicate objects.
func CheckModelDocuments(t *testing.T, results []Result, want []fluxgen.CLIProperty) {
	t.Helper()
	assert.FatalIf(t, len(results) != len(want), "got %d results, want %d", len(results), len(want))
	for i, result := range results {
		property := want[i]
		assert.Equal(t, result.Step, property.Step)
		assert.Equal(t, result.Code, property.Code)
		assert.Equal(t, result.Stderr, property.Stderr)
		if property.Help != nil {
			assert.NoError(t, property.ValidateHelp(result.Stdout))
		}
		if property.HTML != nil {
			checkModelHTML(t, result.Stdout, property.HTML)
			continue
		}
		if property.Before != nil {
			checkModelDiff(t, result, &property)
			continue
		}
		if property.Stdout != nil {
			assertStream(t, result.Step+" stdout", *property.Stdout, result.Stdout)
			continue
		}
		if len(property.Documents) == 0 {
			var empty string
			if property.Format == string(output.FormatJSON) {
				empty = "[]\n"
			}
			assertStream(t, result.Step+" stdout", empty, result.Stdout)
			continue
		}
		documents, err := modelDocuments(property.Format, result.Stdout)
		assert.NoError(t, err)
		assert.Diff(t, canonicalDocuments(t, documents), canonicalDocuments(t, property.Documents))
	}
}

func modelDocuments(format, input string) ([]document, error) {
	var docs []document
	if format == string(output.FormatJSON) {
		err := decodeArray(input, &docs)
		return docs, err
	}
	decoder := utilyaml.NewYAMLToJSONDecoder(strings.NewReader(input))
	for {
		var raw json.RawMessage
		err := decoder.Decode(&raw)
		if errors.Is(err, io.EOF) {
			return docs, nil
		}
		if err != nil {
			return nil, fmt.Errorf("decode CLI YAML output: %w", err)
		}
		var doc document
		if err := decodeJSON(string(raw), &doc); err != nil {
			return nil, err
		}
		docs = append(docs, doc)
	}
}

func canonicalDocuments(t *testing.T, docs []document) []string {
	t.Helper()
	canonical := make([]string, len(docs))
	for i, doc := range docs {
		data, err := json.Marshal(doc)
		assert.NoError(t, err)
		canonical[i] = string(data)
	}
	slices.Sort(canonical)
	return canonical
}
