package warehouse

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type Store struct {
	root *os.Root
	mu   sync.Mutex
}

type Progress struct {
	Digest    string `json:"digest"`
	Reused    int64  `json:"reused_bytes"`
	Fetched   int64  `json:"fetched_bytes"`
	Remaining int64  `json:"remaining_bytes"`
}

type Fetch func(ctx context.Context, file Artifact, offset int64, into []byte) error

type DiskShortfall struct {
	Missing int64
}

func (e *DiskShortfall) Error() string {
	return fmt.Sprintf("cache needs %d additional bytes", e.Missing)
}

func OpenStore(directory string) (*Store, error) {
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, err
	}
	return &Store{root: root}, nil
}

func (s *Store) Close() error { return s.root.Close() }

// Reclaim removes one inactive, completed cache entry, retaining resumable partial downloads.
// It is only called by a node that serializes deployment and eviction.
func (s *Store) Reclaim(protected map[string]bool) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries, err := fs.ReadDir(s.root.FS(), ".")
	if err != nil {
		return "", err
	}
	var chosen string
	var oldest time.Time
	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() || !ValidDigest(name) || protected[name] {
			continue
		}
		if _, err := s.root.Lstat(filepath.Join(name, "manifest.json")); errors.Is(err, fs.ErrNotExist) {
			continue
		} else if err != nil {
			return "", err
		}
		info, err := entry.Info()
		if err != nil {
			return "", err
		}
		if chosen == "" || info.ModTime().Before(oldest) {
			chosen, oldest = name, info.ModTime()
		}
	}
	if chosen == "" {
		return "", nil
	}
	return chosen, s.root.RemoveAll(chosen)
}

func (s *Store) Import(ctx context.Context, directory, acceptedLicense string, freeBytes int64) (Manifest, Progress, error) {
	return s.ImportObserved(ctx, directory, acceptedLicense, freeBytes, nil)
}

// ImportObserved reports verified bytes before the final package verification and publication.
func (s *Store) ImportObserved(ctx context.Context, directory, acceptedLicense string, freeBytes int64,
	observe func(Manifest, Progress) error,
) (Manifest, Progress, error) {
	var manifest Manifest
	var progress Progress
	source, err := os.OpenRoot(directory)
	if err != nil {
		return manifest, progress, err
	}
	defer source.Close()
	input, err := openRegular(source, "manifest.json")
	if err != nil {
		return manifest, progress, err
	}
	manifest, err = ReadManifest(input)
	input.Close()
	if err != nil {
		return manifest, progress, err
	}
	if acceptedLicense != manifest.License {
		return manifest, progress, errors.New("explicit license acceptance is required")
	}
	var notify func(Progress) error
	if observe != nil {
		digest, _, err := manifest.Digest()
		if err != nil {
			return manifest, progress, err
		}
		initial := Progress{Digest: digest}
		for _, artifact := range manifest.Files {
			initial.Remaining += artifact.Bytes
		}
		notify = func(progress Progress) error { return observe(manifest, progress) }
		if err := notify(initial); err != nil {
			return manifest, initial, err
		}
	}
	files := make(map[string]*os.File, len(manifest.Files))
	defer func() {
		for _, file := range files {
			file.Close()
		}
	}()
	for _, artifact := range manifest.Files {
		file, err := openRegular(source, artifact.Name)
		if err != nil {
			return manifest, progress, fmt.Errorf("open %s: %w", artifact.Name, err)
		}
		files[artifact.Name] = file
		info, err := file.Stat()
		if err != nil || info.Size() != artifact.Bytes {
			return manifest, progress, fmt.Errorf("source size mismatch for %s", artifact.Name)
		}
	}
	progress, err = s.stage(ctx, manifest, freeBytes, func(ctx context.Context, file Artifact, offset int64, into []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := files[file.Name].ReadAt(into, offset)
		return err
	}, notify)
	return manifest, progress, err
}

// Stage resumes only from chunks that can still be verified against the manifest.
func (s *Store) Stage(ctx context.Context, manifest Manifest, freeBytes int64, fetch Fetch) (Progress, error) {
	return s.stage(ctx, manifest, freeBytes, fetch, nil)
}

func (s *Store) stage(ctx context.Context, manifest Manifest, freeBytes int64, fetch Fetch, notify func(Progress) error) (Progress, error) {
	var progress Progress
	digest, encoded, err := manifest.Digest()
	if err != nil {
		return progress, err
	}
	if freeBytes < 0 || fetch == nil {
		return progress, errors.New("a measured cache budget and fetch source are required")
	}
	progress.Digest = digest
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.root.Lstat(filepath.Join(digest, "manifest.json")); err == nil {
		if err := s.Verify(ctx, manifest); err != nil {
			return progress, err
		}
		for _, file := range manifest.Files {
			progress.Reused += file.Bytes
		}
		if notify != nil {
			return progress, notify(progress)
		}
		return progress, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return progress, err
	}
	if err := s.root.MkdirAll(digest, 0700); err != nil {
		return progress, err
	}
	buffer := make([]byte, ChunkSize)
	offsets := make(map[string]int64, len(manifest.Files))
	for _, file := range manifest.Files {
		if err := ctx.Err(); err != nil {
			return progress, err
		}
		path := filepath.Join(digest, file.Name)
		verified, err := s.verifiedPrefix(ctx, path, file, buffer)
		if err != nil {
			return progress, err
		}
		offsets[file.Name] = verified
		progress.Reused += verified
		progress.Remaining += file.Bytes - verified
	}
	if notify != nil {
		if err := notify(progress); err != nil {
			return progress, err
		}
	}
	available := freeBytes - int64(len(encoded))
	if progress.Remaining > available {
		return progress, &DiskShortfall{Missing: progress.Remaining - available}
	}
	for _, file := range manifest.Files {
		path := filepath.Join(digest, file.Name)
		if err := s.transfer(ctx, path, file, offsets[file.Name], buffer, fetch, &progress, notify); err != nil {
			return progress, fmt.Errorf("transfer %s: %w", file.Name, err)
		}
		if err := verifyFile(ctx, s.root, path, file, file.Name == manifest.Entry, buffer); err != nil {
			return progress, err
		}
	}
	stagedManifest := filepath.Join(digest, ".manifest.partial")
	if err := writeManifest(s.root, stagedManifest, encoded); err != nil {
		return progress, err
	}
	if err := ctx.Err(); err != nil {
		return progress, err
	}
	return progress, s.root.Rename(stagedManifest, filepath.Join(digest, "manifest.json"))
}

func (s *Store) Manifest(digest string) (Manifest, error) {
	if !ValidDigest(digest) {
		return Manifest{}, errors.New("invalid package digest")
	}
	file, err := openRegular(s.root, filepath.Join(digest, "manifest.json"))
	if err != nil {
		return Manifest{}, err
	}
	defer file.Close()
	manifest, err := ReadManifest(file)
	if err != nil {
		return manifest, err
	}
	actual, _, err := manifest.Digest()
	if err != nil || actual != digest {
		return manifest, errors.New("package manifest digest mismatch")
	}
	return manifest, nil
}

func (s *Store) File(digest, name string) (*os.File, Artifact, error) {
	manifest, err := s.Manifest(digest)
	if err != nil {
		return nil, Artifact{}, err
	}
	artifact, ok := manifest.File(name)
	if !ok {
		return nil, Artifact{}, fs.ErrNotExist
	}
	file, err := openRegular(s.root, filepath.Join(digest, artifact.Name))
	return file, artifact, err
}

func (s *Store) Entry(ctx context.Context, manifest Manifest) (string, error) {
	digest, _, err := manifest.Digest()
	if err != nil {
		return "", err
	}
	if err := s.Verify(ctx, manifest); err != nil {
		return "", err
	}
	return filepath.Abs(filepath.Join(s.root.Name(), digest, manifest.Entry))
}

func (s *Store) Verify(ctx context.Context, manifest Manifest) error {
	digest, _, err := manifest.Digest()
	if err != nil {
		return err
	}
	if _, err := s.Manifest(digest); err != nil {
		return err
	}
	buffer := make([]byte, ChunkSize)
	for _, file := range manifest.Files {
		if err := verifyFile(ctx, s.root, filepath.Join(digest, file.Name), file, file.Name == manifest.Entry, buffer); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) verifiedPrefix(ctx context.Context, path string, artifact Artifact, buffer []byte) (int64, error) {
	file, err := openRegular(s.root, path)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer file.Close()
	var offset int64
	for _, expected := range artifact.Chunks {
		if err := ctx.Err(); err != nil {
			return offset, err
		}
		chunk := buffer[:min(int64(ChunkSize), artifact.Bytes-offset)]
		if _, err := io.ReadFull(file, chunk); errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return offset, nil
		} else if err != nil {
			return offset, err
		}
		if Digest(chunk) != expected {
			return offset, nil
		}
		offset += int64(len(chunk))
	}
	return offset, nil
}

func (s *Store) transfer(ctx context.Context, path string, artifact Artifact, offset int64, buffer []byte, fetch Fetch, progress *Progress, notify func(Progress) error) error {
	file, err := s.root.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := file.Truncate(offset); err != nil {
		return err
	}
	for offset < artifact.Bytes {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunk := buffer[:min(int64(ChunkSize), artifact.Bytes-offset)]
		if err := fetch(ctx, artifact, offset, chunk); err != nil {
			return err
		}
		if Digest(chunk) != artifact.Chunks[offset/ChunkSize] {
			return fmt.Errorf("corrupt chunk at byte %d", offset)
		}
		if _, err := file.WriteAt(chunk, offset); err != nil {
			return err
		}
		if err := file.Sync(); err != nil {
			return err
		}
		count := int64(len(chunk))
		offset += count
		progress.Fetched += count
		progress.Remaining -= count
		if notify != nil {
			if err := notify(*progress); err != nil {
				return err
			}
		}
	}
	return nil
}

func verifyFile(ctx context.Context, root *os.Root, path string, artifact Artifact, gguf bool, buffer []byte) error {
	file, err := openRegular(root, path)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || info.Size() != artifact.Bytes {
		return fmt.Errorf("size mismatch for %s", artifact.Name)
	}
	sum := sha256.New()
	for offset := int64(0); offset < artifact.Bytes; {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunk := buffer[:min(int64(ChunkSize), artifact.Bytes-offset)]
		if _, err := io.ReadFull(file, chunk); err != nil {
			return err
		}
		if gguf && offset == 0 {
			version := binary.LittleEndian.Uint32(chunk[4:8])
			if string(chunk[:4]) != "GGUF" || (version != 2 && version != 3) {
				return errors.New("model entry does not contain a supported GGUF header")
			}
		}
		_, _ = sum.Write(chunk)
		offset += int64(len(chunk))
	}
	if hex.EncodeToString(sum.Sum(nil)) != artifact.SHA256 {
		return fmt.Errorf("full digest mismatch for %s", artifact.Name)
	}
	return nil
}

func openRegular(root *os.Root, path string) (*os.File, error) {
	info, err := root.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("expected a regular model artifact")
	}
	file, err := root.Open(path)
	if err != nil {
		return nil, err
	}
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) {
		file.Close()
		return nil, errors.New("artifact changed during open")
	}
	return file, nil
}

func writeManifest(root *os.Root, path string, data []byte) error {
	if err := root.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	file, err := root.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(data)
	return errors.Join(writeErr, file.Sync(), file.Close())
}
