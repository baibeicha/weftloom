package specbundle

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/pkg/cluster/pb"
)

// ComputeHash computes a deterministic SHA-256 hash of all files in the bundle.
func ComputeHash(files map[string][]byte) string {
	keys := make([]string, 0, len(files))
	for k := range files {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	h := sha256.New()
	for _, k := range keys {
		h.Write([]byte(k))
		h.Write([]byte{0})
		h.Write(files[k])
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Pack reads files from disk and packages them into a pb.SpecBundle.
func Pack(specType string, entrypoints []string, filePaths []string) (*pb.SpecBundle, error) {
	files := make(map[string][]byte)

	// Always ensure entrypoints are included in the bundle
	allPaths := append([]string{}, filePaths...)
	for _, ep := range entrypoints {
		found := false
		for _, p := range allPaths {
			if p == ep {
				found = true
				break
			}
		}
		if !found {
			allPaths = append(allPaths, ep)
		}
	}

	for _, p := range allPaths {
		if p == "" {
			continue
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return nil, errors.NewSpecError(fmt.Sprintf("failed to read spec file for bundle: %s", p), err)
		}
		// Store with normalized forward-slash key
		relKey := filepath.ToSlash(filepath.Clean(p))
		files[relKey] = data
	}

	hash := ComputeHash(files)
	return &pb.SpecBundle{
		Files:       files,
		SpecType:    specType,
		Entrypoints: entrypoints,
		SpecHash:    hash,
	}, nil
}

// Validate verifies the cryptographic integrity of the bundle.
func Validate(bundle *pb.SpecBundle) error {
	if bundle == nil {
		return errors.NewSpecError("spec bundle is nil", nil)
	}
	computed := ComputeHash(bundle.Files)
	if computed != bundle.SpecHash {
		return errors.NewSpecError(
			fmt.Sprintf("spec bundle hash mismatch: expected %s, got %s", bundle.SpecHash, computed),
			nil,
		)
	}
	return nil
}

// Unpack verifies the bundle and unpacks all files into targetDir.
// It returns the resolved absolute paths of the bundle's entrypoints.
func Unpack(bundle *pb.SpecBundle, targetDir string) ([]string, error) {
	if err := Validate(bundle); err != nil {
		return nil, err
	}

	if err := os.MkdirAll(targetDir, 0755); err != nil {
		return nil, errors.NewSpecError(fmt.Sprintf("failed to create target dir %s", targetDir), err)
	}

	// Write all files
	for relPath, content := range bundle.Files {
		// Clean and sanitize path to prevent path traversal
		cleanRel := filepath.Clean(filepath.FromSlash(relPath))
		if filepath.IsAbs(cleanRel) || (len(cleanRel) > 2 && cleanRel[1] == ':') {
			// Extract just the filename or relative components if absolute
			cleanRel = filepath.Base(cleanRel)
		}

		destPath := filepath.Join(targetDir, cleanRel)
		if err := os.MkdirAll(filepath.Dir(destPath), 0755); err != nil {
			return nil, errors.NewSpecError(fmt.Sprintf("failed to create parent dir for %s", destPath), err)
		}

		if err := os.WriteFile(destPath, content, 0644); err != nil {
			return nil, errors.NewSpecError(fmt.Sprintf("failed to write spec file %s", destPath), err)
		}
	}

	// Resolve entrypoints
	var resolvedEntrypoints []string
	for _, ep := range bundle.Entrypoints {
		cleanEp := filepath.Clean(filepath.FromSlash(ep))
		if filepath.IsAbs(cleanEp) || (len(cleanEp) > 2 && cleanEp[1] == ':') {
			cleanEp = filepath.Base(cleanEp)
		}
		resolvedEntrypoints = append(resolvedEntrypoints, filepath.Join(targetDir, cleanEp))
	}

	return resolvedEntrypoints, nil
}
