// Package argcrypt encrypts job arguments at rest (in Kafka, Redis and the DLT) with AES-256-GCM.
//
// An encrypted envelope carries a single marker key instead of its arguments:
//
//	"args": {"_kbe": "v1.<key id>.<base64url(nonce || ciphertext || tag)>"}
//
// The plaintext is the JSON encoding of the original args map and the GCM additional data binds
// the key id, so a payload cannot be re-labelled as belonging to a different key. The wire format
// is identical in the Ruby gem (KBatch::ArgCrypt).
//
// Keys come from KBATCH_ENCRYPTION_KEYS: a comma-separated list of "<id>:<base64 32-byte key>".
// The FIRST key encrypts new jobs; every listed key can decrypt. To rotate, prepend a new key,
// deploy, wait for old jobs to drain, then drop the old key.
//
// What is NOT protected: error messages, backtraces and the DLT "error_message" are plaintext
// (handlers should not put secrets in errors), and uniqueness fingerprints are a non-cryptographic
// hash of the plaintext args.
package argcrypt

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
)

const (
	// Marker is the single args key that signals an encrypted payload.
	Marker = "_kbe"
	// EnvKeys is the environment variable holding the keyring.
	EnvKeys = "KBATCH_ENCRYPTION_KEYS"

	version = "v1"
	keyLen  = 32
)

var (
	ErrNoKeys     = errors.New("argcrypt: no encryption keys configured (set " + EnvKeys + ")")
	ErrUnknownKey = errors.New("argcrypt: payload encrypted with an unknown key id")
	ErrMalformed  = errors.New("argcrypt: malformed encrypted payload")
)

// Keyring holds the active key plus older keys that can still decrypt.
type Keyring struct {
	current string
	aeads   map[string]cipher.AEAD
}

// ParseKeys builds a Keyring from "<id>:<base64 key>,<id>:<base64 key>" (first key encrypts).
func ParseKeys(spec string) (*Keyring, error) {
	kr := &Keyring{aeads: map[string]cipher.AEAD{}}
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, b64, ok := strings.Cut(part, ":")
		if !ok || id == "" || strings.ContainsAny(id, ". ") {
			return nil, fmt.Errorf("argcrypt: bad key entry %q, want <id>:<base64 key> (id must not contain '.')", part)
		}
		raw, err := decodeB64(b64)
		if err != nil {
			return nil, fmt.Errorf("argcrypt: key %q is not valid base64: %w", id, err)
		}
		if len(raw) != keyLen {
			return nil, fmt.Errorf("argcrypt: key %q must be %d bytes, got %d", id, keyLen, len(raw))
		}
		block, err := aes.NewCipher(raw)
		if err != nil {
			return nil, err
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return nil, err
		}
		if _, dup := kr.aeads[id]; dup {
			return nil, fmt.Errorf("argcrypt: duplicate key id %q", id)
		}
		kr.aeads[id] = aead
		if kr.current == "" {
			kr.current = id
		}
	}
	if kr.current == "" {
		return nil, ErrNoKeys
	}
	return kr, nil
}

// FromEnv loads the keyring from KBATCH_ENCRYPTION_KEYS. It returns (nil, nil) when unset so
// callers can treat encryption as disabled.
func FromEnv() (*Keyring, error) {
	spec := os.Getenv(EnvKeys)
	if strings.TrimSpace(spec) == "" {
		return nil, nil
	}
	return ParseKeys(spec)
}

// GenerateKey returns a new random base64 key suitable for KBATCH_ENCRYPTION_KEYS.
func GenerateKey() string {
	b := make([]byte, keyLen)
	_, _ = rand.Read(b)
	return base64.StdEncoding.EncodeToString(b)
}

// IsEncrypted reports whether args is an encrypted payload.
func IsEncrypted(args map[string]interface{}) bool {
	if len(args) != 1 {
		return false
	}
	_, ok := args[Marker].(string)
	return ok
}

// Encrypt returns args replaced by the encrypted marker payload. Already-encrypted args are
// returned unchanged so the call is idempotent.
func (k *Keyring) Encrypt(args map[string]interface{}) (map[string]interface{}, error) {
	if k == nil {
		return nil, ErrNoKeys
	}
	if IsEncrypted(args) {
		return args, nil
	}
	if args == nil {
		args = map[string]interface{}{}
	}
	plain, err := json.Marshal(args)
	if err != nil {
		return nil, err
	}
	aead := k.aeads[k.current]
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	sealed := aead.Seal(nonce, nonce, plain, aad(k.current)) // nonce || ciphertext || tag
	return map[string]interface{}{
		Marker: version + "." + k.current + "." + base64.RawURLEncoding.EncodeToString(sealed),
	}, nil
}

// Decrypt reverses Encrypt. Args that are not encrypted are returned unchanged.
func (k *Keyring) Decrypt(args map[string]interface{}) (map[string]interface{}, error) {
	if !IsEncrypted(args) {
		return args, nil
	}
	if k == nil {
		return nil, ErrNoKeys
	}
	parts := strings.SplitN(args[Marker].(string), ".", 3)
	if len(parts) != 3 || parts[0] != version {
		return nil, ErrMalformed
	}
	aead, ok := k.aeads[parts[1]]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownKey, parts[1])
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(raw) < aead.NonceSize()+aead.Overhead() {
		return nil, ErrMalformed
	}
	nonce, ct := raw[:aead.NonceSize()], raw[aead.NonceSize():]
	plain, err := aead.Open(nil, nonce, ct, aad(parts[1]))
	if err != nil {
		return nil, fmt.Errorf("argcrypt: decrypt failed (wrong key or tampered payload): %w", err)
	}
	out := map[string]interface{}{}
	if err := json.Unmarshal(plain, &out); err != nil {
		return nil, ErrMalformed
	}
	return out, nil
}

func aad(keyID string) []byte { return []byte("kbatch:" + version + ":" + keyID) }

func decodeB64(s string) ([]byte, error) {
	s = strings.TrimSpace(s)
	if b, err := base64.StdEncoding.DecodeString(s); err == nil {
		return b, nil
	}
	if b, err := base64.RawStdEncoding.DecodeString(s); err == nil {
		return b, nil
	}
	if b, err := base64.URLEncoding.DecodeString(s); err == nil {
		return b, nil
	}
	return base64.RawURLEncoding.DecodeString(s)
}
