package httpx

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
)

func newRequestID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("read cryptographic randomness: %w", err)
	}
	return hex.EncodeToString(raw[:]), nil
}
