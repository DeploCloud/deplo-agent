package server

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The download URL must name the per-arch musl asset railpack actually publishes - a wrong shape 404s and the build method is dead on arrival.
func TestRailpackDownloadURL(t *testing.T) {
	for arch, asset := range map[string]string{"amd64": "x86_64-unknown-linux-musl", "arm64": "arm64-unknown-linux-musl"} {
		url, err := railpackAssetURL(railpackVersion, "linux", arch)
		if err != nil {
			t.Fatal(err)
		}
		if want := "https://github.com/railwayapp/railpack/releases/download/v0.43.0/railpack-v0.43.0-" + asset + ".tar.gz"; url != want {
			t.Fatalf("%s: %s, want %s", arch, url, want)
		}
	}
	if _, err := railpackAssetURL(railpackVersion, "linux", "386"); err == nil {
		t.Fatal("an arch railpack does not publish must be refused")
	}
	if !strings.HasPrefix(railpackFrontend, "ghcr.io/railwayapp/railpack-frontend:v0.43.0@sha256:") {
		t.Fatalf("frontend %s does not match the CLI", railpackFrontend)
	}
}

// railpackBinaryVersion parses the bare version out of `railpack --version` ("railpack version 0.35.0"), which is what decides whether an operator's own binary on PATH may be used instead of the pinned one.
func TestRailpackBinaryVersion(t *testing.T) {
	dir := t.TempDir()
	fake := filepath.Join(dir, "railpack")
	if err := os.WriteFile(fake, []byte("#!/bin/sh\necho 'railpack version 0.35.0'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if got := railpackBinaryVersion(context.Background(), fake); got != "0.35.0" {
		t.Fatalf("railpackBinaryVersion = %q; want 0.35.0", got)
	}

	vpfx := filepath.Join(dir, "railpack-v")
	if err := os.WriteFile(vpfx, []byte("#!/bin/sh\necho 'railpack version v0.35.0'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if got := railpackBinaryVersion(context.Background(), vpfx); got != "0.35.0" {
		t.Fatalf("v-prefixed version = %q; want 0.35.0", got)
	}

	if got := railpackBinaryVersion(context.Background(), filepath.Join(dir, "absent")); got != "" {
		t.Fatalf("absent binary = %q; want empty", got)
	}
}

// tarballServer serves a gzipped tarball of these files and answers its sha256.
func tarballServer(t *testing.T, files ...[2]string) (*httptest.Server, string) {
	t.Helper()
	var b bytes.Buffer
	gz := gzip.NewWriter(&b)
	tw := tar.NewWriter(gz)
	for _, f := range files {
		_ = tw.WriteHeader(&tar.Header{Name: f[0], Mode: 0o644, Size: int64(len(f[1])), Typeflag: tar.TypeReg})
		_, _ = tw.Write([]byte(f[1]))
	}
	_ = tw.Close()
	_ = gz.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(b.Bytes()) }))
	t.Cleanup(srv.Close)
	sum := sha256.Sum256(b.Bytes())
	return srv, hex.EncodeToString(sum[:])
}

// installTarBinary extracts the single named executable from a release tarball, creates the tools dir on the way, and leaves it executable.
func TestInstallTarBinary(t *testing.T) {
	srv, sum := tarballServer(t, [2]string{"LICENSE", "MIT"}, [2]string{"railpack", "#!/bin/sh\ntrue\n"})

	dest := filepath.Join(t.TempDir(), "tools", "railpack-0.35.0")
	if err := installTarBinary(context.Background(), srv.URL, "railpack", dest, sum); err != nil {
		t.Fatalf("installTarBinary: %v", err)
	}
	if !usableBinary(dest) {
		t.Fatalf("%s is not a usable executable after install", dest)
	}
	body, err := os.ReadFile(dest)
	if err != nil || !strings.Contains(string(body), "true") {
		t.Fatalf("wrong file extracted: %q (%v)", body, err)
	}

	entries, _ := os.ReadDir(filepath.Dir(dest))
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".part") {
			t.Fatalf("temp file left behind: %s", e.Name())
		}
	}
}

// A binary that runs as root is never installed without a pin: an empty one is refused.
func TestInstallTarBinaryRefusesAnEmptyPin(t *testing.T) {
	srv, _ := tarballServer(t, [2]string{"railpack", "#!/bin/sh\ntrue\n"})
	dest := filepath.Join(t.TempDir(), "tools", "railpack-0.35.0")
	if err := installTarBinary(context.Background(), srv.URL, "railpack", dest, ""); err == nil || usableBinary(dest) {
		t.Fatalf("installed with no sha256 to check (err %v)", err)
	}
}

// A tarball without the requested binary must fail loudly rather than leave a half-installed tool behind.
func TestInstallTarBinaryMissingEntry(t *testing.T) {
	srv, sum := tarballServer(t, [2]string{"README.md", "hi"})

	dest := filepath.Join(t.TempDir(), "tools", "railpack-0.35.0")
	if err := installTarBinary(context.Background(), srv.URL, "railpack", dest, sum); err == nil {
		t.Fatal("want an error when the archive holds no railpack binary")
	}
	if _, err := os.Stat(dest); err == nil {
		t.Fatal("a failed install must not leave the destination behind")
	}
}

func TestRailpackSHA256_coversEveryArchItInstalls(t *testing.T) {
	for _, arch := range []string{"amd64", "arm64"} {
		if _, err := railpackAssetURL(railpackVersion, "linux", arch); err != nil {
			t.Fatalf("%s: %v", arch, err)
		}
		if sum := railpackSHA256[arch]; len(sum) != 64 {
			t.Fatalf("no sha256 pinned for railpack %s on %s", railpackVersion, arch)
		}
	}
}
