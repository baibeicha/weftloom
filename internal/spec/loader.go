package spec

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/baibeicha/weftloom/internal/errors"
	"github.com/baibeicha/weftloom/internal/spec/model"
	"github.com/baibeicha/weftloom/internal/spec/openapi"
	"github.com/baibeicha/weftloom/internal/spec/proto"
	"github.com/baibeicha/weftloom/internal/spec/ws"
)

// SpecLoader is the universal interface for loading and parsing API specifications.
type SpecLoader interface {
	Load(paths ...string) (*model.Spec, error)
}

// ProtoLoader wraps the proto spec loader.
type ProtoLoader struct{}

func (p *ProtoLoader) Load(paths ...string) (*model.Spec, error) {
	return proto.Load(paths...)
}

// OpenAPILoader wraps the OpenAPI spec loader.
type OpenAPILoader struct{}

func (o *OpenAPILoader) Load(paths ...string) (*model.Spec, error) {
	return openapi.Load(paths...)
}

// WSLoader wraps the WebSocket spec loader.
type WSLoader struct{}

func (w *WSLoader) Load(paths ...string) (*model.Spec, error) {
	return ws.Load(paths...)
}

// UniversalLoader automatically determines the spec type and handles archives (.zip, .tar.gz).
type UniversalLoader struct{}

func NewUniversalLoader() *UniversalLoader {
	return &UniversalLoader{}
}

// Load unpacks archives if needed, detects specification format, and loads the model.Spec.
func (u *UniversalLoader) Load(paths ...string) (*model.Spec, error) {
	if len(paths) == 0 {
		return nil, errors.NewSpecError("no specification paths provided", nil)
	}

	// Step 1: Handle archive extraction
	resolvedPaths, cleanup, err := extractArchivesIfNeeded(paths)
	if err != nil {
		return nil, err
	}
	if cleanup != nil {
		defer cleanup()
	}

	// Step 2: Detect specification type
	loaderType, err := detectSpecType(resolvedPaths)
	if err != nil {
		return nil, err
	}

	var loadedSpec *model.Spec
	switch loaderType {
	case model.TransportGRPC:
		pLoader := &ProtoLoader{}
		loadedSpec, err = pLoader.Load(resolvedPaths...)
	case model.TransportHTTP:
		oLoader := &OpenAPILoader{}
		loadedSpec, err = oLoader.Load(resolvedPaths...)
	case model.TransportWS:
		wLoader := &WSLoader{}
		loadedSpec, err = wLoader.Load(resolvedPaths...)
	default:
		return nil, errors.NewSpecError(fmt.Sprintf("unrecognized specification type for paths: %v", paths), nil)
	}

	if err != nil {
		return nil, err
	}

	// Step 3: Validate and normalize spec
	if _, err := Normalize(loadedSpec); err != nil {
		return nil, err
	}
	return loadedSpec, nil
}

func extractArchivesIfNeeded(paths []string) ([]string, func(), error) {
	var finalPaths []string
	var tempDirs []string

	cleanup := func() {
		for _, dir := range tempDirs {
			_ = os.RemoveAll(dir)
		}
	}

	for _, p := range paths {
		lower := strings.ToLower(p)
		if strings.HasSuffix(lower, ".zip") {
			destDir, err := os.MkdirTemp("", "weftloom_spec_zip_*")
			if err != nil {
				cleanup()
				return nil, nil, errors.NewSpecError("failed to create temp dir for zip extraction", err)
			}
			tempDirs = append(tempDirs, destDir)
			if err := unzip(p, destDir); err != nil {
				cleanup()
				return nil, nil, errors.NewSpecError(fmt.Sprintf("failed to extract zip archive %s", p), err)
			}
			finalPaths = append(finalPaths, destDir)
		} else if strings.HasSuffix(lower, ".tar.gz") || strings.HasSuffix(lower, ".tgz") {
			destDir, err := os.MkdirTemp("", "weftloom_spec_tar_*")
			if err != nil {
				cleanup()
				return nil, nil, errors.NewSpecError("failed to create temp dir for tar extraction", err)
			}
			tempDirs = append(tempDirs, destDir)
			if err := untarGz(p, destDir); err != nil {
				cleanup()
				return nil, nil, errors.NewSpecError(fmt.Sprintf("failed to extract tar.gz archive %s", p), err)
			}
			finalPaths = append(finalPaths, destDir)
		} else {
			finalPaths = append(finalPaths, p)
		}
	}

	return finalPaths, cleanup, nil
}

func detectSpecType(paths []string) (model.TransportType, error) {
	for _, p := range paths {
		if strings.HasPrefix(p, "http://") || strings.HasPrefix(p, "https://") {
			return model.TransportHTTP, nil
		}

		info, err := os.Stat(p)
		if err != nil {
			return "", errors.NewSpecError(fmt.Sprintf("failed to stat spec path: %s", p), err)
		}

		if info.IsDir() {
			var hasProto, hasOpenAPI, hasWS bool
			_ = filepath.Walk(p, func(path string, fi os.FileInfo, err error) error {
				if err != nil || fi.IsDir() {
					return nil
				}
				ext := strings.ToLower(filepath.Ext(path))
				if ext == ".proto" {
					hasProto = true
				} else if ext == ".yaml" || ext == ".yml" || ext == ".json" {
					content, readErr := os.ReadFile(path)
					if readErr == nil {
						s := string(content)
						if strings.Contains(s, "websocket:") {
							hasWS = true
						} else if strings.Contains(s, "openapi:") || strings.Contains(s, "swagger:") || strings.Contains(s, "paths:") {
							hasOpenAPI = true
						}
					}
				}
				return nil
			})
			if hasProto {
				return model.TransportGRPC, nil
			}
			if hasWS {
				return model.TransportWS, nil
			}
			if hasOpenAPI {
				return model.TransportHTTP, nil
			}
		} else {
			ext := strings.ToLower(filepath.Ext(p))
			if ext == ".proto" {
				return model.TransportGRPC, nil
			}
			if ext == ".yaml" || ext == ".yml" || ext == ".json" {
				content, err := os.ReadFile(p)
				if err == nil {
					s := string(content)
					if strings.Contains(s, "websocket:") {
						return model.TransportWS, nil
					}
					if strings.Contains(s, "openapi:") || strings.Contains(s, "swagger:") || strings.Contains(s, "paths:") {
						return model.TransportHTTP, nil
					}
				}
			}
		}
	}

	// Default fallback to gRPC proto if uncertain
	return model.TransportGRPC, nil
}

func unzip(src, dest string) error {
	r, err := zip.OpenReader(src)
	if err != nil {
		return err
	}
	defer r.Close()

	for _, f := range r.File {
		fpath := filepath.Join(dest, f.Name)
		// Check for Zip Slip vulnerability
		if !strings.HasPrefix(fpath, filepath.Clean(dest)+string(os.PathSeparator)) {
			return fmt.Errorf("illegal file path in zip: %s", f.Name)
		}

		if f.FileInfo().IsDir() {
			if err := os.MkdirAll(fpath, os.ModePerm); err != nil {
				return err
			}
			continue
		}

		if err := os.MkdirAll(filepath.Dir(fpath), os.ModePerm); err != nil {
			return err
		}

		outFile, err := os.OpenFile(fpath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, f.Mode())
		if err != nil {
			return err
		}

		rc, err := f.Open()
		if err != nil {
			outFile.Close()
			return err
		}

		_, err = io.Copy(outFile, rc)
		rc.Close()
		outFile.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func untarGz(src, dest string) error {
	file, err := os.Open(src)
	if err != nil {
		return err
	}
	defer file.Close()

	gzr, err := gzip.NewReader(file)
	if err != nil {
		return err
	}
	defer gzr.Close()

	tr := tar.NewReader(gzr)
	for {
		header, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}

		target := filepath.Join(dest, header.Name)
		if !strings.HasPrefix(target, filepath.Clean(dest)+string(os.PathSeparator)) {
			return fmt.Errorf("illegal file path in tar: %s", header.Name)
		}

		switch header.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0755); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
				return err
			}
			outFile, err := os.OpenFile(target, os.O_CREATE|os.O_RDWR|os.O_TRUNC, os.FileMode(header.Mode))
			if err != nil {
				return err
			}
			if _, err := io.Copy(outFile, tr); err != nil {
				outFile.Close()
				return err
			}
			outFile.Close()
		}
	}
	return nil
}
