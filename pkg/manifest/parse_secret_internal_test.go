package manifest

import (
	"encoding/base64"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestParseSecret(t *testing.T) {
	t.Parallel()
	const sops = "ENC[AES256_GCM,data:Zm9v,iv:YmFy,tag:YmF6,type:str]"
	doc := manifesttest.Document(&corev1.Secret{
		Name: "creds", Namespace: "flux-system",
		Data:       map[string][]byte{"password": []byte("test"), "cosign.pub": []byte("this-is-not-a-secret")},
		StringData: map[string]string{"apiKey": "real-key", "enc-key": sops},
	})
	doc["data"].(map[string]any)["enc-blob"] = sops
	t.Run("ciphertext retained, plaintext preserved", func(t *testing.T) {
		t.Parallel()
		result1, err := ParseDoc(doc, ParseDocOptions{DefaultNamespace: ""})
		sobj := result1.Object
		s := sobj.(*Secret)
		assert.FatalIf(t, err != nil,
			"parseSecret: %v", err)
		assert.ErrorIf(t, s.Data["password"] != "dGVzdA==",
			"plaintext .data removed: %v", s.Data["password"])
		assert.ErrorIf(t, s.Data["cosign.pub"] != "dGhpcy1pcy1ub3QtYS1zZWNyZXQ=",
			"public key removed: %v", s.Data["cosign.pub"])
		assert.ErrorIf(t, s.StringData["apiKey"] != "real-key",
			"plaintext .stringData removed: %v", s.StringData["apiKey"])

		assert.Equal(t, s.Data["enc-blob"], any(sops))
		assert.Equal(t, s.StringData["enc-key"], any(sops))
	})

	t.Run("base64-embedded YAML preserved", func(t *testing.T) {
		t.Parallel()
		valuesYAML := manifesttest.YAML(
			map[string]any{"mariadb": map[string]string{"enabled": sops}, "wordpressSkipInstall": sops},
		)
		doc := manifesttest.Document(
			&corev1.Secret{
				Name:      "wordpress-values",
				Namespace: "default",
				Data:      map[string][]byte{"values.yaml": []byte(valuesYAML)},
			},
		)
		result2, err := ParseDoc(doc, ParseDocOptions{DefaultNamespace: ""})
		sobj := result2.Object
		s := sobj.(*Secret)
		assert.FatalIf(t, err != nil,
			"parseSecret: %v", err)

		wantB64 := base64.StdEncoding.EncodeToString([]byte(valuesYAML))
		assert.ErrorIf(t, s.Data["values.yaml"] != wantB64,
			"embedded YAML changed: %v", s.Data["values.yaml"])
	})
}

func TestParseSecret_Idempotent(t *testing.T) {
	t.Parallel()
	const sops = "ENC[AES256_GCM,data:Zm9v,iv:YmFy,tag:YmF6,type:str]"
	doc := manifesttest.Document(&corev1.Secret{
		Name: "s", Namespace: "ns",
		Data: map[string][]byte{"token": []byte("secret")}, StringData: map[string]string{"apiKey": "plaintext"},
	})
	doc["data"].(map[string]any)["enc"] = sops

	result3, err := ParseDoc(doc, ParseDocOptions{DefaultNamespace: ""})
	s1obj := result3.Object
	s1 := s1obj.(*Secret)

	assert.FatalIf(t, err != nil, "first parse: %v", err)

	result4, err := ParseDoc(doc, ParseDocOptions{DefaultNamespace: ""})
	s2obj := result4.Object
	s2 := s2obj.(*Secret)

	assert.FatalIf(t, err != nil, "second parse: %v", err)
	assert.ErrorIf(t, s1.Data["enc"] != s2.Data["enc"] || s1.Data["token"] != s2.Data["token"],
		"data not idempotent: first=%v second=%v", s1.Data, s2.Data)
	assert.ErrorIf(t, s1.StringData["apiKey"] != s2.StringData["apiKey"],
		"stringData not idempotent: first=%q second=%q", s1.StringData["apiKey"], s2.StringData["apiKey"])

	gotData := doc["data"].(map[string]any)

	assert.ErrorIf(
		t,
		gotData["token"] != "c2VjcmV0" || gotData["enc"] != sops,
		"parseSecret mutated doc[\"data\"]: %v",
		gotData,
	)

	{
		got := doc["stringData"].(map[string]any)["apiKey"]
		assert.ErrorIf(
			t,
			got != "plaintext",
			"parseSecret mutated doc[\"stringData\"]: got %q want %q",
			got,
			"plaintext",
		)
	}
}
