package warehouse

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

func TestStageResumesAndProtectsLoadedPackages(t *testing.T) {
	ctx := context.Background()
	data := make([]byte, 2*ChunkSize+32)
	copy(data, []byte{'G', 'G', 'U', 'F', 3, 0, 0, 0})
	data[ChunkSize] = 1
	data[len(data)-1] = 2
	file := Artifact{Name: "model.gguf", Bytes: int64(len(data)), SHA256: Digest(data),
		Chunks: []string{Digest(data[:ChunkSize]), Digest(data[ChunkSize : 2*ChunkSize]), Digest(data[2*ChunkSize:])}}
	manifest := Manifest{Schema: 1, Model: "test-model", Version: "v1", License: "Apache-2.0", Quantization: "Q4_K_M",
		Entry: file.Name, MaxContext: 512, Files: []Artifact{file},
		Resources: Resource{CPUAllowed: true, RAMBytes: 1 << 30, KVPerToken: 1024, Slots: 1},
		Health:    Probe{Prompt: "Output 4", Contains: "4", TimeoutMS: 1000}}
	root := t.TempDir()
	store, err := OpenStore(root)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	digest, encoded, err := manifest.Digest()
	if err != nil {
		t.Fatal(err)
	}
	source, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if _, err := source.Stage(ctx, manifest, file.Bytes+int64(len(encoded)), func(_ context.Context, _ Artifact, offset int64, into []byte) error {
		copy(into, data[offset:])
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	upstream, artifact, err := source.File(digest, file.Name)
	if err != nil {
		t.Fatal(err)
	}
	defer upstream.Close()
	if artifact.SHA256 != file.SHA256 {
		t.Fatalf("source package hash = %s, want %s", artifact.SHA256, file.SHA256)
	}
	remote := func(_ context.Context, _ Artifact, offset int64, into []byte) error {
		_, err := upstream.ReadAt(into, offset)
		return err
	}
	aborted := errors.New("link lost")
	_, err = store.Stage(ctx, manifest, file.Bytes+int64(len(encoded)), func(ctx context.Context, file Artifact, offset int64, into []byte) error {
		if offset == 2*ChunkSize {
			return aborted
		}
		return remote(ctx, file, offset, into)
	})
	if !errors.Is(err, aborted) {
		t.Fatalf("expected interrupted download, got %v", err)
	}
	if _, err := store.Manifest(digest); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("exposed partial artifact: %v", err)
	}
	partial, err := os.OpenFile(filepath.Join(root, digest, file.Name), os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := partial.WriteAt([]byte{8}, ChunkSize); err != nil {
		partial.Close()
		t.Fatal(err)
	}
	partial.Close()
	estimate := int64(ChunkSize+32) + int64(len(encoded))
	_, err = store.Stage(ctx, manifest, estimate-1, remote)
	var short *DiskShortfall
	if !errors.As(err, &short) || short.Missing != 1 {
		t.Fatalf("expected one missing byte, got %v", err)
	}
	progress, err := store.Stage(ctx, manifest, estimate, func(ctx context.Context, file Artifact, offset int64, into []byte) error {
		if offset < ChunkSize {
			t.Fatalf("destination requested verified bytes at offset %d", offset)
		}
		return remote(ctx, file, offset, into)
	})
	if err != nil || progress.Reused != ChunkSize || progress.Fetched != ChunkSize+32 {
		t.Fatalf("bad resume result %+v, %v", progress, err)
	}
	if err := store.Verify(ctx, manifest); err != nil {
		t.Fatal(err)
	}
	other := manifest
	other.Version = "v2"
	_, otherEncoded, err := other.Digest()
	if err != nil {
		t.Fatal(err)
	}
	otherResult, err := store.Stage(ctx, other, file.Bytes+int64(len(otherEncoded)), remote)
	if err != nil {
		t.Fatal(err)
	}
	reclaimed, err := store.Reclaim(map[string]bool{digest: true})
	if err != nil || reclaimed != otherResult.Digest {
		t.Fatalf("reclaimed %q, %v", reclaimed, err)
	}
	if _, err := store.Manifest(digest); err != nil {
		t.Fatalf("loaded package was lost: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, digest, file.Name), make([]byte, file.Bytes), 0600); err != nil {
		t.Fatal(err)
	}
	if entry, err := store.Entry(ctx, manifest); err == nil || entry != "" {
		t.Fatalf("tampered committed weights were handed to the loader: %q %v", entry, err)
	}
}
