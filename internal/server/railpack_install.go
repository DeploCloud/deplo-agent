package server

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// The railpack CLI and frontend every build uses: the version Deplo tests, never an app's choice.
const railpackVersion = "0.46.2"

// The frontend and the base images its plans name, each pinned to the digest its tag had when Deplo
// tested it: a warm build then reads them locally instead of asking GHCR, and still builds while GHCR is down.
const railpackFrontend = "ghcr.io/railwayapp/railpack-frontend:v" + railpackVersion +
	"@sha256:89ecf01c32063c9b554e775e6dd47e35bc27f8645edb00350d6ed1caf0585a0a"

// The sha256 of each release archive (its checksums.txt, checked by hand at the bump): a replaced asset never runs as root.
var railpackSHA256 = map[string]string{
	"amd64": "95342c705a29a0bed31108d03726dbdfb9d4e128464926e13430ce2cf3ebca6c",
	"arm64": "0b78b33ae8c3331a8442a0956959dea3b5febda0de1525d8c088c7544c779984",
}

var railpackImageDigests = map[string]string{
	"ghcr.io/railwayapp/railpack-builder:mise-2026.12.12": "sha256:630ec001fcbeef021702450f45eae82988b2f303a46a0d2bc8907ad1824f7497",
	"ghcr.io/railwayapp/railpack-runtime:mise-2026.12.12": "sha256:a7595ce8fa7a552b6326e26655b27107d6594556e788f23111b6fd967e9d3740",
}

func (s *Service) ensureRailpack(ctx context.Context, version string, e *emitter) (string, error) {
	if p, err := exec.LookPath("railpack"); err == nil && railpackBinaryVersion(ctx, p) == version {
		return p, nil
	}

	toolsDir := filepath.Join(s.dataBase, "tools")
	dest := filepath.Join(toolsDir, "railpack-"+version)
	if usableBinary(dest) {
		return dest, nil
	}

	e.log("info", fmt.Sprintf("Installing railpack %s (first use)…", version))
	url, err := railpackDownloadURL(version)
	if err != nil {
		return "", err
	}
	sum, ok := railpackSHA256[runtime.GOARCH]
	if !ok || version != railpackVersion {
		return "", fmt.Errorf("no pinned railpack %s for %s", version, runtime.GOARCH)
	}
	if err := installTarBinary(ctx, url, "railpack", dest, sum); err != nil {
		return "", err
	}
	e.log("info", "railpack installed")
	return dest, nil
}

func railpackBinaryVersion(ctx context.Context, path string) string {
	out, err := exec.CommandContext(ctx, path, "--version").Output()
	if err != nil {
		return ""
	}
	fields := strings.Fields(string(out))
	if len(fields) == 0 {
		return ""
	}
	return strings.TrimPrefix(fields[len(fields)-1], "v")
}

func railpackDownloadURL(version string) (string, error) {
	return railpackAssetURL(version, runtime.GOOS, runtime.GOARCH)
}

func railpackAssetURL(version, goos, goarch string) (string, error) {
	if goos != "linux" {
		return "", fmt.Errorf("railpack auto-install supports linux only (host is %s)", goos)
	}
	var target string
	switch goarch {
	case "amd64":
		target = "x86_64-unknown-linux-musl"
	case "arm64":
		target = "arm64-unknown-linux-musl"
	default:
		return "", fmt.Errorf("railpack auto-install: unsupported arch %s", goarch)
	}
	return fmt.Sprintf(
		"https://github.com/railwayapp/railpack/releases/download/v%s/railpack-v%s-%s.tar.gz",
		version, version, target), nil
}

func usableBinary(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && !fi.IsDir() && fi.Mode()&0o111 != 0
}

// installTarBinary downloads a release archive, refuses it unless its sha256 is wantSHA256 (an empty
// pin matches nothing: a root-run binary is never installed unverified), and installs it at dest.
func installTarBinary(ctx context.Context, url, binary, dest, wantSHA256 string) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return fmt.Errorf("create tools dir: %w", err)
	}
	archive, err := downloadArchive(ctx, url, binary, filepath.Dir(dest), wantSHA256)
	if err != nil {
		return err
	}
	defer os.Remove(archive)
	src, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer src.Close()

	gz, err := gzip.NewReader(src)
	if err != nil {
		return fmt.Errorf("gunzip %s: %w", binary, err)
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return fmt.Errorf("%s binary not found in archive", binary)
		}
		if err != nil {
			return fmt.Errorf("read %s archive: %w", binary, err)
		}
		if hdr.Typeflag != tar.TypeReg || filepath.Base(hdr.Name) != binary {
			continue
		}
		f, err := os.CreateTemp(filepath.Dir(dest), "."+binary+"-*.part")
		if err != nil {
			return err
		}
		tmp := f.Name()
		_, err = io.Copy(f, io.LimitReader(tr, 256<<20))
		if err == nil {
			// Synced: an empty one left by a power cut would pass for installed, and fail every build.
			err = f.Sync()
		}
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			_ = os.Remove(tmp)
			return fmt.Errorf("extract %s: %w", binary, err)
		}
		if err := os.Chmod(tmp, 0o755); err != nil {
			_ = os.Remove(tmp)
			return err
		}
		if err := os.Rename(tmp, dest); err != nil {
			_ = os.Remove(tmp)
			return err
		}
		return nil
	}
}

func downloadArchive(ctx context.Context, url, binary, dir, wantSHA256 string) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(cctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("download %s: %w", binary, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("download %s: HTTP %d from %s", binary, resp.StatusCode, url)
	}
	f, err := os.CreateTemp(dir, "."+binary+"-*.tgz")
	if err != nil {
		return "", err
	}
	h := sha256.New()
	_, err = io.Copy(io.MultiWriter(f, h), io.LimitReader(resp.Body, 512<<20))
	f.Close()
	if err == nil && hex.EncodeToString(h.Sum(nil)) != wantSHA256 {
		err = fmt.Errorf("download %s: checksum mismatch", binary)
	}
	if err != nil {
		_ = os.Remove(f.Name())
		return "", err
	}
	return f.Name(), nil
}
