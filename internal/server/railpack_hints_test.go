package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func infoWithErrors(msgs ...string) railpackInfo {
	var info railpackInfo
	for _, m := range msgs {
		info.Logs = append(info.Logs, struct {
			Level string
			Msg   string
		}{"error", m})
	}
	return info
}

// A failed prepare reads as railpack's first sentence plus the change that fixes it.
func TestPrepareFailure(t *testing.T) {
	cases := []struct {
		name  string
		code  int
		info  railpackInfo
		token bool
		want  []string
	}{
		{"no start", 1, infoWithErrors("No start command detected. Specify a start command: https://railpack.com/config/file#deploy\n\nhelp"), false,
			[]string{"No start command detected. Set a Start command in Settings -> Build & output."}},
		{"unknown folder", 1, infoWithErrors("Railpack could not determine how to build the app.\n\nThe following languages are supported:\n- Php"), false,
			[]string{"Railpack could not determine how to build the app. Railpack does not recognise this folder: set the Root directory, or add a Dockerfile."}},
		{"python version", 1, infoWithErrors("failed to resolve version 3.99 of python"), false,
			[]string{"python 3.99 is not available: set RAILPACK_PYTHON_VERSION"}},
		{"php version", 1, infoWithErrors("no version available for php 7.1"), false,
			[]string{"PHP 7.1 is not available", `"php": "^8.3"`}},
		{"node version", 1, infoWithErrors("failed to get latest version for package `node` after trying versions: 99, 99.0: failed to run mise command"), false,
			[]string{"Node.js 99 is not available: pin a released Node.js version in Settings -> Build & output."}},
		{"github without a token", 1, infoWithErrors("failed to run mise: HTTP status client error (403 Forbidden) for url (https://api.github.com/repos/x)"), false,
			[]string{"rate limit", "GitHub App"}},
		{"github with a token", 1, infoWithErrors("API rate limit exceeded for https://api.github.com"), true,
			[]string{"deploy again in a few minutes"}},
		{"transient", railpackTransientExit, infoWithErrors("failed to ensure mise is installed: download failed"), false,
			[]string{"failed to ensure mise is installed: download failed.", "passing network problem"}},
		{"no info file", 2, railpackInfo{}, false, []string{"railpack prepare failed (exit 2)"}},
	}
	for _, c := range cases {
		got := prepareFailure(c.code, c.info, c.token, t.TempDir())
		for _, w := range c.want {
			if !strings.Contains(got, w) {
				t.Errorf("%s: %q lacks %q", c.name, got, w)
			}
		}
	}
	if got := prepareFailure(1, infoWithErrors("No start command detected. Specify"), false, t.TempDir()); strings.Contains(got, "https://") {
		t.Errorf("railpack's own link must not crowd the hint: %q", got)
	}
}

// The info file railpack writes even on failure: its logs and the versions it resolved.
func TestReadRailpackInfo(t *testing.T) {
	path := filepath.Join(t.TempDir(), "railpack-info.json")
	mustWrite(t, path, `{"railpackVersion":"0.43.0","resolvedPackages":{"node":{"name":"node","requestedVersion":"lts","resolvedVersion":"24.11.1","source":"railpack default"}},`+
		`"logs":[{"Level":"info","Msg":"Detected Node","DocsPath":""},{"Level":"error","Msg":"boom","DocsPath":""}],"success":false}`)
	info := readRailpackInfo(path)
	if info.major("node") != "24" || info.major("python") != "" {
		t.Fatalf("node major = %q", info.major("node"))
	}
	if errs := info.errors(); len(errs) != 1 || errs[0] != "boom" {
		t.Fatalf("errors = %v", errs)
	}
	if got := readRailpackInfo(filepath.Join(t.TempDir(), "absent.json")); len(got.Logs) != 0 {
		t.Fatalf("absent info = %+v", got)
	}
	_ = os.Remove(path)
}

func TestBuildHint(t *testing.T) {
	gyp := []string{"npm error gyp ERR! build error", "npm error gyp ERR! stack Error: `make` failed"}
	if h := buildHint(gyp, false, "24"); !strings.Contains(h, "pin Node 22") {
		t.Errorf("node-gyp under 24: %q", h)
	}
	if h := buildHint(gyp, false, "22"); h != "" {
		t.Errorf("node-gyp under 22 is not the Node 24 problem: %q", h)
	}
	if h := buildHint([]string{"mise ERROR no precompiled python found for core:python@3.6.0"}, false, ""); !strings.Contains(h, "RAILPACK_PYTHON_VERSION") {
		t.Errorf("precompiled python: %q", h)
	}
	if h := buildHint([]string{"error: 403 Forbidden from https://github.com/oven-sh/bun/releases"}, false, ""); !strings.Contains(h, "rate limit") {
		t.Errorf("github 403: %q", h)
	}
	if h := buildHint([]string{"npm ERR! missing script: build"}, false, "24"); h != "" {
		t.Errorf("an unknown failure must not get a guess: %q", h)
	}
}

func TestLineTailKeepsTheLast(t *testing.T) {
	tail := &lineTail{max: 3}
	for _, l := range []string{"a", "b", "c", "d", "e"} {
		tail.add(l)
	}
	if strings.Join(tail.lines, "") != "cde" {
		t.Fatalf("tail = %v", tail.lines)
	}
}

func TestPrepareFailureNamesWhatHidesTheProject(t *testing.T) {
	info := infoWithErrors("Railpack could not determine how to build the app.")
	write := func(dir, name, body string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if got := prepareFailure(1, info, false, t.TempDir()); !strings.Contains(got, "set the Root directory") {
		t.Fatalf("plain folder: got %q", got)
	}
	quarkus := t.TempDir()
	write(quarkus, ".dockerignore", "*\n!target/*-runner\n")
	write(quarkus, "pom.xml", "<project/>")
	if got := prepareFailure(1, info, false, quarkus); !strings.Contains(got, ".dockerignore leaves out every file") {
		t.Fatalf("hidden by .dockerignore: got %q", got)
	}
	gradle := t.TempDir()
	write(gradle, "settings.gradle", "include 'app'")
	if got := prepareFailure(1, info, false, gradle); !strings.Contains(got, "commit gradlew") {
		t.Fatalf("gradle without wrapper: got %q", got)
	}
	write(gradle, "gradlew", "#!/bin/sh")
	if got := prepareFailure(1, info, false, gradle); strings.Contains(got, "commit gradlew") {
		t.Fatalf("gradle with wrapper: got %q", got)
	}
	logs := t.TempDir()
	write(logs, ".dockerignore", "node_modules\n*.log\n")
	if dockerignoreHidesAll(logs) {
		t.Fatal("*.log hides only logs")
	}
}

func TestBuildHintNamesACopiedFileTheRepositoryLacks(t *testing.T) {
	lines := []string{`ERROR: failed to build: failed to solve: failed to compute cache key: failed to calculate checksum of ref smfbcj0::q3v7: "/dist/shiori_linux_amd64/shiori": not found`}
	got := buildHint(lines, false, "")
	if !strings.Contains(got, "copies dist/shiori_linux_amd64/shiori, which is not in the repository") {
		t.Fatalf("got %q", got)
	}
}

func TestBuildHintNamesANodeTooOldForTheCode(t *testing.T) {
	for _, line := range []string{
		`#27 1.461 You are using Node.js 18.20.8. For Next.js, Node.js version ">=20.9.0" is required.`,
		`error vite@7.1.0: The engine "node" is incompatible with this module. Expected version "^20.19.0 || >=22.12.0". Got "18.20.8"`,
		`You are using Node.js 18.20.8. Vite requires Node.js version 20.19+ or 22.12+. Please upgrade your Node.js version.`,
		"#21 1.685 Your Node version is incompatible with \"registry.npmjs.org/@eslint/js/10.0.1\".\n#21 1.685 \n" +
			"#21 1.685 Expected version: ^20.19.0 || ^22.13.0 || >=24\n#21 1.685 Got: v18.20.8",
	} {
		got := buildHint(strings.Split(line, "\n"), false, "")
		if !strings.Contains(got, "and the build used Node 18.20.8") || !strings.Contains(got, "pick a Node.js version in that range") {
			t.Errorf("%s: got %q", line, got)
		}
	}
}

func TestBuildHintNamesAPrismaClientNeverGenerated(t *testing.T) {
	line := `#21 10.71 src/structures/ConfigCache.ts(2,15): error TS2305: Module '"@prisma/client"' has no exported member 'Config'.`
	if got := buildHint([]string{line}, false, ""); !strings.Contains(got, "npx prisma generate") {
		t.Fatalf("got %q", got)
	}
}

func TestBuildHintNamesAMissingPHPExtension(t *testing.T) {
	lines := []string{
		"0.832     - cron/cron-bundle 3.1.1 requires ext-pcntl * -> it is missing from your system. Install or enable PHP's pcntl extension.",
		"0.833     - acme/queue 1.0 requires ext-pcntl * -> it is missing from your system. Install or enable PHP's pcntl extension.",
		"0.834     - acme/img 2.0 requires ext-gd * -> it is missing from your system. Install or enable PHP's gd extension.",
	}
	if got := buildHint(lines, false, ""); !strings.Contains(got, "RAILPACK_PHP_EXTENSIONS=pcntl,gd") {
		t.Fatalf("got %q", got)
	}
}

func TestBuildHintNamesAStaleLockfile(t *testing.T) {
	for _, line := range []string{
		"#19 17.29 error Your lockfile needs to be updated, but yarn was run with `--frozen-lockfile`.",
		" ERR_PNPM_OUTDATED_LOCKFILE  Cannot install with \"frozen-lockfile\" because pnpm-lock.yaml is not up to date",
		"npm error `npm ci` can only install packages when your package.json and package-lock.json or npm-shrinkwrap.json are in sync.",
	} {
		if got := buildHint([]string{line}, false, ""); !strings.Contains(got, "lockfile does not match its package.json") {
			t.Errorf("%s: got %q", line, got)
		}
	}
}

// A dependency can cap Node too: the hint names the range, never assumes "newer".
func TestBuildHintNamesANodeAboveTheRange(t *testing.T) {
	line := `33.36 error strapi-plugin-populate-deep@1.1.2: The engine "node" is incompatible with this module. Expected version ">=12.x.x <=16.x.x". Got "18.20.8"`
	got := buildHint([]string{line}, false, "")
	if !strings.Contains(got, "needs Node >=12.x.x <=16.x.x and the build used Node 18.20.8") || strings.Contains(got, "newer") {
		t.Fatalf("got %q", got)
	}
}

func TestBuildHintSaysWhyAnImageUnderDeploIsRefused(t *testing.T) {
	for _, line := range []string{
		`ERROR: failed to solve: source "docker-image://docker.io/deplo/web:dpl_1" not allowed by policy: action DENY`,
		`ERROR: failed to solve: deplo/web:dpl_1: source "docker-image://docker.io/deplo/web:dpl_1" denied by policy: source denied by policy`,
	} {
		if got := buildHint([]string{line}, false, ""); !strings.Contains(got, "use an image from a registry") {
			t.Errorf("%s: got %q", line, got)
		}
	}
}
