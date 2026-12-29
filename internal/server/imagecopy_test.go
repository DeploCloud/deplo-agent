package server

import (
	"context"
	"io"
	"path/filepath"
	"strings"
	"testing"
)

// Every ref the image relay handles is the control plane's own `deplo/<deploy key>:<deployment id[:12]>`, and a deploy key is a slug or a preview's `<slug>__pr-<n>` - so the underscore and the double underscore have to pass, or previews could never build on a build server.
func TestValidateImageRefAcceptsWhatTheControlPlaneMints(t *testing.T) {
	for _, ref := range []string{
		"deplo/hub:6f2c91ab4d3e",
		"deplo/my-app__pr-3:0a1b2c3d4e5f",
		"deplo/a.b_c-d:v1.2.3",
	} {
		if err := validateImageRef(ref); err != nil {
			t.Fatalf("validateImageRef(%q) = %v; want nil", ref, err)
		}
	}
}

// The ref reaches `docker save <ref>` / `docker image inspect <ref>` as an argv element.
func TestValidateImageRefRefusesFlagsAndTraversal(t *testing.T) {
	for _, ref := range []string{
		"",
		"-f",
		"--force",
		"deplo/x",
		":latest",
		"deplo/../etc:tag",
		"deplo/x:..",
		"deplo/x:tag extra",
		"deplo/x:tag\nrm",
		"deplo/x:tag;rm -rf /",
		"node:20",
		"ubuntu:latest",
		"registry.example.com/private/app:v1",
		"deplox/app:tag",
		"xdeplo/app:tag",
		"deplo:tag",
	} {
		if err := validateImageRef(ref); err == nil {
			t.Fatalf("validateImageRef(%q) = nil; want an error", ref)
		}
	}
}

// The security decision of ImportImage: `docker load` restores whatever RepoTags the ARCHIVE declares, not the tag the caller announced.
func TestUnexpectedTagsCatchesWhatTheArchiveSmuggled(t *testing.T) {
	got := unexpectedTags(
		tagSet("deplo/other:aaa", "traefik:v3"),
		tagSet("deplo/other:aaa", "traefik:v3", "deplo/app:bbb"),
		"deplo/app:bbb",
	)
	if len(got) != 0 {
		t.Fatalf("clean import flagged %v; want nothing", got)
	}

	got = unexpectedTags(
		tagSet("deplo/other:aaa", "node:20"),
		tagSet("deplo/other:aaa", "node:20", "deplo/app:bbb", "deplo/other:evil", "deplo/third:evil"),
		"deplo/app:bbb",
	)
	want := []string{"deplo/other:evil", "deplo/third:evil"}
	if len(got) != len(want) {
		t.Fatalf("unexpectedTags = %v; want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("unexpectedTags = %v; want %v (sorted, so the message is stable)", got, want)
		}
	}

	got = unexpectedTags(
		tagSet("deplo/other:aaa"),
		tagSet("deplo/other:aaa", "deplo/app:bbb"),
		"deplo/app:bbb",
	)
	if len(got) != 0 {
		t.Fatalf("pre-existing tag flagged %v; want nothing", got)
	}

	got = unexpectedTags(tagSet(), tagSet("deplo/app:bbb"), "deplo/app:bbb")
	if len(got) != 0 {
		t.Fatalf("the declared tag was flagged: %v", got)
	}
}

// tagSet gives every tag an image of its own name, the same before and after a load.
func tagSet(tags ...string) map[string]string {
	m := make(map[string]string)
	for _, t := range tags {
		m[t] = "sha256:" + t
	}
	return m
}

// An archive can also name a tag that is already here: docker load moves it to the archive's image.
func TestUnexpectedTagsCatchesATagTheArchiveMoved(t *testing.T) {
	after := tagSet("deplo/other:aaa", "deplo/app:bbb")
	after["deplo/other:aaa"] = "sha256:evil"
	if got := unexpectedTags(tagSet("deplo/other:aaa"), after, "deplo/app:bbb"); len(got) != 1 || got[0] != "deplo/other:aaa" {
		t.Fatalf("unexpectedTags = %v; want the moved deplo/other:aaa", got)
	}
}

// Outside `deplo/` the agent stays out of it, and that is a deliberate trade, not an oversight: `docker image ls` sees the whole host, so a `docker-image` source pulling a base image on this box WHILE an import runs would otherwise be read as smuggled and deleted - breaking a deploy that did nothing wrong.
func TestUnexpectedTagsLeavesForeignNamespacesAlone(t *testing.T) {
	got := unexpectedTags(
		tagSet("deplo/other:aaa"),
		tagSet("deplo/other:aaa", "deplo/app:bbb", "nginx:latest", "python:3.12",
			"ghcr.io/acme/api:v2", "registry.example.com/x/y:1"),
		"deplo/app:bbb",
	)
	if len(got) != 0 {
		t.Fatalf("unexpectedTags touched foreign namespaces: %v", got)
	}
}

// A load that moved a tag already here puts it back on the image it named, not deletes it.
func TestLoadImageArchive_putsAMovedTagBack(t *testing.T) {
	seen := filepath.Join(t.TempDir(), "seen")
	argv := dockerOnPath(t, `case "$1 $2" in
"image ls") if [ -e `+seen+` ]; then echo "deplo/other:aaa sha256:evil"; echo "deplo/app:bbb sha256:new"
	else touch `+seen+`; echo "deplo/other:aaa sha256:old"; fi ;;
"image load") cat >/dev/null ;;
esac`)
	_, _, err := loadImageArchive(context.Background(), "deplo/app:bbb", func(w io.Writer) error {
		_, err := w.Write([]byte("archive"))
		return err
	})
	if err == nil || !strings.Contains(err.Error(), "deplo/other:aaa") {
		t.Fatalf("want the moved tag refused, got %v", err)
	}
	got := strings.Join(argv(), "\n")
	if !strings.Contains(got, "tag sha256:old deplo/other:aaa") || strings.Contains(got, "rmi") {
		t.Fatalf("the moved tag must go back to its image: %q", got)
	}
}

// An image another App builds here during the load is not the archive's.
func TestLoadImageArchive_leavesAnImageBuiltMeanwhile(t *testing.T) {
	dir := t.TempDir()
	argv := dockerOnPath(t, `case "$1 $2" in
"image ls") echo "deplo/old:aaa sha256:1"; cat `+dir+`/new 2>/dev/null ;;
"image load") cat >/dev/null; printf 'deplo/app:bbb sha256:2\ndeplo/other:ccc sha256:3\n' >`+dir+`/new; echo "Loaded image: deplo/app:bbb" ;;
esac
exit 0`)
	if _, _, err := loadImageArchive(context.Background(), "deplo/app:bbb", func(io.Writer) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(argv(), "\n"); strings.Contains(got, "rmi") {
		t.Fatalf("removed another App's image:\n%s", got)
	}
}
