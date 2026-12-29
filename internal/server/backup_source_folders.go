package server

import (
	"archive/tar"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// sourceFolders names the ./ folders the services of a stack built from its source write: they are in its working
// copy, not in a volume nor in the app's files. None when the app has no working copy.
func (s *Service) sourceFolders(slug, composeYaml string) ([]string, error) {
	root := s.srcDir(slug)
	if _, err := os.Stat(root); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	_, writable, _, err := filesMounts(composeYaml, root)
	if err != nil {
		return nil, err
	}
	var rels []string
	for _, m := range writable {
		rel, _ := filepath.Rel(root, m.path)
		rels = append(rels, filepath.ToSlash(rel))
	}
	slices.Sort(rels)
	var out []string
	for _, rel := range rels {
		if !insideAny(out, rel) {
			out = append(out, rel)
		}
	}
	return out, nil
}

// insideAny: rel is one of these folders or lies in one.
func insideAny(folders []string, rel string) bool {
	return slices.ContainsFunc(folders, func(f string) bool { return f == "." || rel == f || strings.HasPrefix(rel, f+"/") })
}

func (s *Service) archiveSourceFolders(p *pb.ProjectDescriptor, tw *tar.Writer, e *bkEmitter) error {
	root := s.srcDir(p.GetSlug())
	folders, err := s.sourceFolders(p.GetSlug(), p.GetComposeYaml())
	if err != nil {
		return err
	}
	for _, rel := range folders {
		if _, err := os.Stat(filepath.Join(root, rel)); errors.Is(err, os.ErrNotExist) {
			continue
		}
		e.log("info", "Archiving the app's folder ./"+rel)
		n, err := addPathToTar(tw, root, rel, "src")
		if err != nil {
			return err
		}
		e.volumeFiles += n
	}
	return nil
}

// wipeSourceFolder removes one folder or file of the working copy, through an os.Root: a link a container left there
// leads nowhere outside it.
func wipeSourceFolder(root, rel string) error {
	if rel == "." {
		if err := os.RemoveAll(root); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(root, 0o700); err != nil || rel == "." {
		return err
	}
	dir, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.RemoveAll(rel)
}
