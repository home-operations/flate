package helm

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	chartv2 "helm.sh/helm/v4/pkg/chart/v2"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

func TestTemplate_Deterministic(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"mychart/Chart.yaml",
		manifesttest.YAML(
			chartv2.Metadata{APIVersion: chartv2.APIVersionV2, Name: "mychart", Version: "0.1.0", Description: "t"},
		),
	)
	testutil.WriteFile(t, dir, "mychart/templates/_helpers.tpl", `{{- define "mychart.deterministic" -}}
{{- tpl .Values.deterministic . -}}
{{- end -}}`)
	testutil.WriteFile(
		t,
		dir,
		"mychart/templates/cm.yaml",
		"{{- $ca := genCA \"my-ca\" 3650 }}\n"+"{{- $cert := genSignedCert \"svc\" nil (list \"svc.default.svc\") 365 $ca }}\n"+manifesttest.YAML(
			&corev1.ConfigMap{
				Name: "{{ .Release.Name }}-cm",
				Annotations: map[string]string{
					"checksum/secret":          "{{ randAlphaNum 24 | sha256sum }}",
					"checksum/shuffled-secret": "{{ printf \"%s%s\" (randAlphaNum 8) (randAscii 12) | shuffle | sha256sum }}",
				},
				Data: map[string]string{
					"stamp":            "{{ now | date \"20060102150405.000000000\" }}",
					"token":            "{{ randAlphaNum 24 }}",
					"id":               "{{ uuidv4 }}",
					"bcrypt":           "{{ bcrypt \"password\" }}",
					"htpasswd":         "{{ htpasswd \"user\" \"password\" }}",
					"aes":              "{{ encryptAES \"key\" \"plaintext\" }}",
					"pw":               "{{ \"abcdefghijklmnopqrstuvwxyz\" | shuffle }}",
					"ca.crt":           "{{ $ca.Cert | b64enc }}",
					"tls.crt":          "{{ $cert.Cert | b64enc }}",
					"tls.key":          "{{ $cert.Key | b64enc }}",
					"port":             "{{ get .Values.ports (keys .Values.ports | first) }}",
					"parsed-date":      "{{ toDate \"2006-01-02\" \"2020-01-01\" | unixEpoch }}",
					"parsed-must-date": "{{ mustToDate \"2006-01-02\" \"2020-01-01\" | unixEpoch }}",
					"rounded-now":      "{{ now | durationRound }}",
					"rounded-past":     "{{ now | dateModify \"-2h\" | durationRound }}",
					"ordered-values":   "{{ values (dict \"z\" \"first\" \"a\" \"last\" \"m\" \"middle\") | join \",\" }}",
					"nested":           "{{ include \"mychart.deterministic\" . }}",
				},
			},
		),
	)

	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)

	hr := newHR()
	values := map[string]any{
		"ports": map[string]any{"http": 80, "bittorrent": 50413},
		"deterministic": `{{ toDate "2006-01-02" "2020-01-01" | unixEpoch }}|` +
			`{{ mustToDate "2006-01-02" "2020-01-01" | unixEpoch }}|` +
			`{{ now | durationRound }}|{{ now | dateModify "-2h" | durationRound }}|` +
			`{{ values (dict "z" "first" "a" "last" "m" "middle") | join "," }}`,
	}
	first, _, err := testutil.RenderMaps(
		cli.Template(
			t.Context(),
			hr,
			values,
			RenderOptions{Options: Options{}, Sources: localChartResolver(t, "chart-repo", "flux-system", dir)},
		),
	)
	assert.NoError(t, err)
	second, _, err := testutil.RenderMaps(
		cli.Template(
			t.Context(),
			hr,
			values,
			RenderOptions{Options: Options{}, Sources: localChartResolver(t, "chart-repo", "flux-system", dir)},
		),
	)
	assert.NoError(t, err)
	assert.Diff(t, second, first)
	for _, docs := range [][]map[string]any{first, second} {
		assert.FatalIf(t, len(docs) != 1, "rendered %d documents, want 1", len(docs))
		data := docs[0]["data"].(map[string]any)
		assert.Equal(t, data["stamp"], any("20200101000000.000000000"))
		assert.Equal(t, data["port"], any("50413"))
		assert.Equal(t, data["parsed-date"], any("1577836800"))
		assert.Equal(t, data["parsed-must-date"], any("1577836800"))
		assert.Equal(t, data["rounded-now"], any("0s"))
		assert.Equal(t, data["rounded-past"], any("2h"))
		assert.Equal(t, data["ordered-values"], any("last,middle,first"))
		assert.Equal(t, data["nested"], any("1577836800|1577836800|0s|2h|last,middle,first"))
	}
}

func TestTemplate_InvalidMustToDate(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteFile(
		t,
		dir,
		"mychart/templates/cm.yaml",
		manifesttest.YAML(
			manifesttest.ConfigMap(
				"",
				"cm",
				map[string]string{"parsed": "{{ mustToDate \"2006-01-02\" \"invalid\" | unixEpoch }}"},
			),
		),
	)
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)

	out, _, err := testutil.RenderMaps(
		cli.Template(
			t.Context(),
			newHR(),
			nil,
			RenderOptions{Options: Options{}, Sources: localChartResolver(t, "chart-repo", "flux-system", dir)},
		),
	)
	assert.ErrorIf(t, err == nil, "%s", "invalid mustToDate rendered successfully")
	assert.Diff(t, out, []map[string]any(nil))
}

func TestTemplate_EncryptAESDecryptRoundTrip(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteFile(
		t,
		dir,
		"mychart/templates/cm.yaml",
		manifesttest.YAML(
			manifesttest.ConfigMap(
				"",
				"cm",
				map[string]string{"cleartext": "{{ encryptAES \"key\" .Values.plaintext | decryptAES \"key\" }}"},
			),
		),
	)
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)

	for _, plaintext := range []string{"", "hello", strings.Repeat("a", 16), "Unicode: βé"} {
		t.Run(plaintext, func(t *testing.T) {
			t.Parallel()
			out, _, err := testutil.RenderMaps(
				cli.Template(
					t.Context(),
					newHR(),
					map[string]any{"plaintext": plaintext},
					RenderOptions{Options: Options{}, Sources: localChartResolver(t, "chart-repo", "flux-system", dir)},
				),
			)
			assert.NoError(t, err)
			assert.FatalIf(
				t,
				!hasRenderField(out, "cleartext", plaintext),
				"decryptAES round trip differs: %s",
				out,
			)
		})
	}
}
