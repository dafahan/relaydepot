package store

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
)

// ParseKey reads the base64 master key (32 bytes).
func ParseKey(s string) ([]byte, error) {
	k, err := base64.StdEncoding.DecodeString(s)
	if err != nil || len(k) != 32 {
		return nil, errors.New("RELAYDEPOT_KEY must be 32 bytes in base64; create one with `relaydepot genkey`")
	}
	return k, nil
}

// RandomToken returns 32 random bytes, URL-safe. Telegram's secret_token allows this alphabet.
func RandomToken() string {
	b := make([]byte, 32)
	rand.Read(b) // never fails since Go 1.24
	return base64.RawURLEncoding.EncodeToString(b)
}

func hashKey(k string) []byte {
	h := sha256.Sum256([]byte(k))
	return h[:]
}

func newAEAD(key []byte) (cipher.AEAD, error) {
	blk, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(blk)
}

// seal binds the ciphertext to its app and field, so values cannot be swapped between rows.
func (s *Store) seal(app, field, plain string) []byte {
	nonce := make([]byte, s.aead.NonceSize())
	rand.Read(nonce)
	return s.aead.Seal(nonce, nonce, []byte(plain), []byte(app+"/"+field))
}

func (s *Store) open(app, field string, b []byte) (string, error) {
	n := s.aead.NonceSize()
	if len(b) < n {
		return "", fmt.Errorf("decrypt %s/%s: value too short", app, field)
	}
	p, err := s.aead.Open(nil, b[:n], b[n:], []byte(app+"/"+field))
	if err != nil {
		return "", fmt.Errorf("decrypt %s/%s: wrong RELAYDEPOT_KEY or damaged data", app, field)
	}
	return string(p), nil
}
