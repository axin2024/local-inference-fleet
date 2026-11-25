package warehouse

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"unicode/utf8"
)

const (
	ChunkSize       = 4 << 20
	MaxManifestSize = 8 << 20
	maxPackBytes    = 128 << 30
)

var (
	identifier = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
	fileName   = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,119}$`)
	spdxName   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9.+-]{0,79}$`)
	quantName  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.+-]{0,63}$`)
	sha256Hex  = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

type Artifact struct {
	Name   string   `json:"name"`
	Bytes  int64    `json:"bytes"`
	SHA256 string   `json:"sha256"`
	Chunks []string `json:"chunks"`
}

type Resource struct {
	CPUAllowed bool  `json:"cpu_allowed"`
	RAMBytes   int64 `json:"ram_bytes"`
	VRAMBytes  int64 `json:"vram_bytes"`
	KVPerToken int64 `json:"kv_bytes_per_token"`
	Slots      int   `json:"slots"`
}

type Probe struct {
	Prompt    string `json:"prompt"`
	Contains  string `json:"contains"`
	TimeoutMS int    `json:"timeout_ms"`
}

type Manifest struct {
	Schema       int        `json:"schema"`
	Model        string     `json:"model"`
	Version      string     `json:"version"`
	License      string     `json:"license"`
	Quantization string     `json:"quantization"`
	Entry        string     `json:"entry"`
	MaxContext   int        `json:"max_context"`
	Resources    Resource   `json:"resources"`
	Health       Probe      `json:"probe"`
	Files        []Artifact `json:"files"`
}

func ReadManifest(source io.Reader) (Manifest, error) {
	var manifest Manifest
	raw, err := io.ReadAll(io.LimitReader(source, MaxManifestSize+1))
	if err != nil || len(raw) > MaxManifestSize || !utf8.Valid(raw) {
		return manifest, errors.New("manifest exceeds its size limit or is not UTF-8")
	}
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&manifest); err != nil {
		return manifest, fmt.Errorf("decode model manifest: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return manifest, errors.New("model manifest contains trailing data")
	}
	return manifest, manifest.Validate()
}

func (m Manifest) Validate() error {
	if m.Schema != 1 || !identifier.MatchString(m.Model) || !identifier.MatchString(m.Version) ||
		!spdxName.MatchString(m.License) || !quantName.MatchString(m.Quantization) ||
		m.MaxContext < 256 || m.MaxContext > 262144 || len(m.Files) == 0 || len(m.Files) > 128 {
		return errors.New("invalid schema, model identity, license, quantization, or context")
	}
	budget := m.Resources
	if budget.RAMBytes < 1 || budget.RAMBytes > 4*maxPackBytes || budget.VRAMBytes < 0 || budget.VRAMBytes > maxPackBytes ||
		budget.KVPerToken < 1 || budget.KVPerToken > 16<<20 || budget.Slots < 1 || budget.Slots > 64 ||
		(!budget.CPUAllowed && budget.VRAMBytes == 0) {
		return errors.New("invalid resource reservation")
	}
	probe := m.Health
	if len(probe.Prompt) < 1 || len(probe.Prompt) > 1024 || strings.TrimSpace(probe.Contains) == "" || len(probe.Contains) > 128 ||
		probe.TimeoutMS < 100 || probe.TimeoutMS > 60000 {
		return errors.New("invalid readiness probe")
	}
	total := int64(0)
	previous := ""
	entryPresent := false
	for _, file := range m.Files {
		if !fileName.MatchString(file.Name) || file.Name <= previous || strings.HasSuffix(file.Name, ".") ||
			reservedWindowsName(file.Name) || file.Name == "manifest.json" || file.Bytes < 1 || file.Bytes > maxPackBytes ||
			!sha256Hex.MatchString(file.SHA256) || int64(len(file.Chunks)) != (file.Bytes+ChunkSize-1)/ChunkSize {
			return fmt.Errorf("invalid or unordered artifact %q", file.Name)
		}
		for _, chunk := range file.Chunks {
			if !sha256Hex.MatchString(chunk) {
				return fmt.Errorf("invalid chunk digest for %s", file.Name)
			}
		}
		total += file.Bytes
		if total > maxPackBytes {
			return errors.New("model package exceeds 128 GiB")
		}
		previous = file.Name
		entryPresent = entryPresent || (file.Name == m.Entry && strings.HasSuffix(file.Name, ".gguf") && file.Bytes >= 24)
	}
	if !entryPresent {
		return errors.New("a GGUF entry is required")
	}
	return nil
}

func (m Manifest) Digest() (string, []byte, error) {
	if err := m.Validate(); err != nil {
		return "", nil, err
	}
	data, err := json.Marshal(m)
	if err != nil || len(data) > MaxManifestSize {
		return "", nil, errors.New("manifest exceeds its encoded size limit")
	}
	return Digest(data), data, nil
}

func (m Manifest) File(name string) (Artifact, bool) {
	for _, file := range m.Files {
		if file.Name == name {
			return file, true
		}
	}
	return Artifact{}, false
}

func Digest(value []byte) string {
	sum := sha256.Sum256(value)
	return hex.EncodeToString(sum[:])
}

func ValidDigest(value string) bool {
	return sha256Hex.MatchString(value)
}

func ValidID(value string) bool {
	return identifier.MatchString(value)
}

func reservedWindowsName(name string) bool {
	base, _, _ := strings.Cut(name, ".")
	switch base {
	case "con", "prn", "aux", "nul":
		return true
	}
	return len(base) == 4 && (strings.HasPrefix(base, "com") || strings.HasPrefix(base, "lpt")) && base[3] >= '0' && base[3] <= '9'
}
