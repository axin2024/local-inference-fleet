package engine

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type Permit struct {
	Tenant   string    `json:"tenant"`
	Node     string    `json:"node"`
	Epoch    uint64    `json:"epoch"`
	Instance string    `json:"instance"`
	Request  string    `json:"request"`
	Payload  string    `json:"payload"`
	Deadline time.Time `json:"deadline"`
}

func Secret(hexKey string) ([]byte, error) {
	if !warehouse.ValidDigest(hexKey) {
		return nil, errors.New("a 32-byte hexadecimal dispatch secret is required")
	}
	return hex.DecodeString(hexKey)
}

func NodeKey(master []byte, tenant, node string) []byte {
	return signature(master, []byte("agent-dispatch\x00"+tenant+"\x00"+node))
}

func (p Permit) Sign(key []byte) (string, error) {
	data, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(data) + "." + base64.RawURLEncoding.EncodeToString(signature(key, data)), nil
}

func VerifyPermit(key []byte, token, tenant, node string, epoch uint64, now time.Time, body []byte) (Permit, error) {
	var permit Permit
	if len(token) > 1024 {
		return permit, errors.New("invalid dispatch permit")
	}
	first, second, ok := strings.Cut(token, ".")
	data, decode := base64.RawURLEncoding.DecodeString(first)
	signed, verify := base64.RawURLEncoding.DecodeString(second)
	if !ok || decode != nil || verify != nil || !hmac.Equal(signed, signature(key, data)) ||
		json.Unmarshal(data, &permit) != nil || permit.Tenant != tenant || permit.Node != node || permit.Epoch != epoch ||
		permit.Request == "" || permit.Instance == "" || !now.Before(permit.Deadline) || permit.Deadline.After(now.Add(181*time.Second)) ||
		permit.Payload != warehouse.Digest(body) {
		return Permit{}, errors.New("invalid dispatch permit")
	}
	return permit, nil
}

func signature(key, payload []byte) []byte {
	hash := hmac.New(sha256.New, key)
	_, _ = hash.Write(payload)
	return hash.Sum(nil)
}
