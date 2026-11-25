package warehouse

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
)

func Describe(ctx context.Context, directory string, manifest Manifest, filenames []string) (Manifest, error) {
	root, err := os.OpenRoot(directory)
	if err != nil {
		return manifest, err
	}
	defer root.Close()
	if len(filenames) == 0 || len(filenames) > 128 {
		return manifest, errors.New("choose between 1 and 128 file names")
	}
	ordered := slices.Clone(filenames)
	slices.Sort(ordered)
	manifest.Files = nil
	buffer := make([]byte, ChunkSize)
	for _, name := range ordered {
		if !fileName.MatchString(name) || reservedWindowsName(name) || strings.HasSuffix(name, ".") || name == "manifest.json" {
			return manifest, errors.New("invalid model artifact name")
		}
		artifact, err := describeFile(ctx, root, name, buffer)
		if err != nil {
			return manifest, err
		}
		manifest.Files = append(manifest.Files, artifact)
	}
	return manifest, manifest.Validate()
}

func describeFile(ctx context.Context, root *os.Root, name string, buffer []byte) (Artifact, error) {
	result := Artifact{Name: name}
	file, err := openRegular(root, name)
	if err != nil {
		return result, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || info.Size() < 1 || info.Size() > maxPackBytes {
		return result, errors.New("invalid model artifact size")
	}
	result.Bytes = info.Size()
	sum := sha256.New()
	for offset := int64(0); offset < result.Bytes; {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		chunk := buffer[:min(int64(len(buffer)), result.Bytes-offset)]
		if _, err := io.ReadFull(file, chunk); err != nil {
			return result, err
		}
		_, _ = sum.Write(chunk)
		result.Chunks = append(result.Chunks, Digest(chunk))
		offset += int64(len(chunk))
	}
	result.SHA256 = hex.EncodeToString(sum.Sum(nil))
	return result, nil
}
