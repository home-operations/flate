// Package sopsdata recognizes SOPS ciphertext in Kubernetes data fields.
package sopsdata

import (
	"bytes"
	"encoding/base64"
	"regexp"
	"strings"
)

const sopsCiphertextPrefix = "ENC[AES256_GCM,"

// SOPS v3.13.3 aes/cipher.go encre defines framing without an end anchor.
// https://raw.githubusercontent.com/getsops/sops/v3.13.3/aes/cipher.go
var sopsCiphertext = regexp.MustCompile(`^ENC\[AES256_GCM,data:(.+),iv:(.+),tag:(.+),type:(.+)\]`)

// Encrypted reports SOPS ciphertext in a scalar or an encoded data field.
func Encrypted(value string, encoding *base64.Encoding, secretData bool) bool {
	encrypted := strings.HasPrefix(value, sopsCiphertextPrefix) && sopsCiphertext.MatchString(value)
	if !encrypted && secretData && encoding != nil {
		encrypted = encryptedSecretValue(value, encoding)
	}
	return encrypted
}

func encryptedSecretValue(value string, encoding *base64.Encoding) bool {
	var scratch [128]byte
	decoded, err := encoding.AppendDecode(scratch[:0], []byte(value))
	return err == nil && EncryptedBytes(decoded)
}

// EncryptedBytes tests decoded Kubernetes binary data for ciphertext.
func EncryptedBytes(decoded []byte) bool {
	encrypted := false
	if bytes.HasPrefix(decoded, []byte(sopsCiphertextPrefix)) {
		// The regexp matcher makes its input escape; keep ordinary decoding on the stack.
		encrypted = sopsCiphertext.Match(bytes.Clone(decoded))
	}
	// Flux 07fe06f32fd5 decryptor.go detects Secret documents by these markers.
	for _, marker := range []string{"mac: ENC[", `"mac": "ENC[`, "sops_mac=ENC[", "[sops]"} {
		if bytes.Contains(decoded, []byte(marker)) {
			encrypted = true
			break
		}
	}
	return encrypted
}
