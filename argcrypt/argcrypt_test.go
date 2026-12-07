package argcrypt

import (
	"encoding/base64"
	"reflect"
	"strings"
	"testing"
)

func testKey(seed byte) string {
	k := make([]byte, 32)
	for i := range k {
		k[i] = seed + byte(i)
	}
	return base64.StdEncoding.EncodeToString(k)
}

func TestRoundTripAndMarker(t *testing.T) {
	kr, err := ParseKeys("k1:" + testKey(1))
	if err != nil {
		t.Fatal(err)
	}
	args := map[string]interface{}{"card": "4111", "n": float64(7), "nested": map[string]interface{}{"a": true}}
	enc, err := kr.Encrypt(args)
	if err != nil {
		t.Fatal(err)
	}
	if !IsEncrypted(enc) || len(enc) != 1 {
		t.Fatalf("not an encrypted payload: %v", enc)
	}
	if strings.Contains(enc[Marker].(string), "4111") {
		t.Fatal("ciphertext leaks plaintext")
	}
	// Idempotent.
	again, _ := kr.Encrypt(enc)
	if !reflect.DeepEqual(again, enc) {
		t.Fatal("Encrypt must not double-encrypt")
	}
	got, err := kr.Decrypt(enc)
	if err != nil || !reflect.DeepEqual(got, args) {
		t.Fatalf("round trip: %v %v", got, err)
	}
	// Two encryptions of the same args differ (random nonce).
	enc2, _ := kr.Encrypt(args)
	if enc[Marker] == enc2[Marker] {
		t.Fatal("nonce reuse")
	}
	// Plain args pass through Decrypt untouched.
	plain, err := kr.Decrypt(args)
	if err != nil || !reflect.DeepEqual(plain, args) {
		t.Fatal("plain args must pass through")
	}
}

func TestRotationAndTamper(t *testing.T) {
	old, _ := ParseKeys("k1:" + testKey(1))
	enc, _ := old.Encrypt(map[string]interface{}{"x": "secret"})

	// Rotation: new key first (encrypts), old key still decrypts.
	rot, err := ParseKeys("k2:" + testKey(50) + ",k1:" + testKey(1))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := rot.Decrypt(enc); err != nil || got["x"] != "secret" {
		t.Fatalf("old payload must decrypt after rotation: %v %v", got, err)
	}
	fresh, _ := rot.Encrypt(map[string]interface{}{"x": 1})
	if !strings.HasPrefix(fresh[Marker].(string), "v1.k2.") {
		t.Fatalf("new jobs must use the first key: %v", fresh)
	}
	// Dropping the old key makes old payloads fail loudly.
	only, _ := ParseKeys("k2:" + testKey(50))
	if _, err := only.Decrypt(enc); err == nil || !strings.Contains(err.Error(), "unknown key") {
		t.Fatalf("want unknown key error, got %v", err)
	}
	// Tampering is detected.
	s := enc[Marker].(string)
	flipped := s[:len(s)-3] + "AAA"
	if _, err := old.Decrypt(map[string]interface{}{Marker: flipped}); err == nil {
		t.Fatal("tampered ciphertext must not decrypt")
	}
	// A payload re-labelled with another key id fails (key id is bound as AAD).
	relabelled := strings.Replace(s, ".k1.", ".k2.", 1)
	if _, err := rot.Decrypt(map[string]interface{}{Marker: relabelled}); err == nil {
		t.Fatal("re-labelled key id must not decrypt")
	}
}

func TestParseKeysRejectsBadInput(t *testing.T) {
	for _, spec := range []string{"", "nocolon", "k1:not-base64!!", "k1:" + base64.StdEncoding.EncodeToString([]byte("short")), "k.1:" + testKey(1), "a:" + testKey(1) + ",a:" + testKey(2)} {
		if _, err := ParseKeys(spec); err == nil {
			t.Errorf("ParseKeys(%q) should fail", spec)
		}
	}
}

// Vectors produced by the Ruby gem (KBatch::ArgCrypt) with the same key. If either runtime changes
// the wire format this fails, and so does the matching Ruby spec for Go-made ciphertext.
const (
	vecKeys   = "k1:AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA="
	rubyVec   = "v1.k1.LhcyE9BsB8zh2ZZzChpGZvWP2YD4LoMOn_2L6x8qF5LIbNByHe7-1Bra-S5KZFZgXA"
	goVecNote = "v1.k1.7BWF8-oBn1AtepDtrgC1apuRT86bP3357PRsbcXBq442U8wcsCEuJAoHj-DQLMAsHA"
)

func TestDecryptsCiphertextFromRuby(t *testing.T) {
	kr, _ := ParseKeys(vecKeys)
	for name, ct := range map[string]string{"ruby": rubyVec, "go": goVecNote} {
		got, err := kr.Decrypt(map[string]interface{}{Marker: ct})
		if err != nil {
			t.Fatalf("%s vector: %v", name, err)
		}
		if got["card"] != "4111" || got["n"] != float64(7) {
			t.Fatalf("%s vector decrypted to %v", name, got)
		}
	}
}
