package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// mongorestore refuses --oplogReplay next to --nsExclude, and a restore must not bring back the users of the
// server. So the data goes back first, and the oplog the archive holds is replayed on its own right after.
func (s *Service) restoreMongo(ctx context.Context, d *pb.DatabaseDescriptor, rd io.Reader, env, argv []string) (int, error) {
	if err := os.MkdirAll(s.backupStageDir(), 0o700); err != nil {
		return 0, fmt.Errorf("make room for the oplog: %w", err)
	}
	oplog, err := os.CreateTemp(s.backupStageDir(), "oplog-")
	if err != nil {
		return 0, fmt.Errorf("make room for the oplog: %w", err)
	}
	defer os.Remove(oplog.Name())
	defer oplog.Close()

	pr, pw := io.Pipe()
	parsed := make(chan error, 1)
	go func() {
		err := copyMongoOplog(pr, oplog)
		_, _ = io.Copy(io.Discard, pr)
		parsed <- err
	}()
	code, err := restorePipe(ctx, io.TeeReader(rd, pw), env, argv...)
	_ = pw.Close()
	perr := <-parsed
	if err != nil || code != 0 {
		return code, err
	}
	if perr != nil {
		return 0, fmt.Errorf("the data is back, but not the changes made while the backup ran: %w", perr)
	}
	size, err := oplog.Seek(0, io.SeekEnd)
	if err != nil || size == 0 {
		return 0, err
	}
	if _, err := oplog.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	argv = slices.Clone(argv)
	for i, a := range argv {
		if strings.Contains(a, mongoRestoreTool) {
			argv[i] = mongoShell(mongoReplayTool, d.GetPassword() != "")
		}
	}
	code, err = restorePipe(ctx, oplog, env, argv...)
	if err != nil {
		return code, fmt.Errorf("the data is back, but not the changes made while the backup ran: %w", err)
	}
	return code, nil
}

var (
	mongoArchiveMagic = []byte{0x6d, 0xe2, 0x99, 0x81}
	mongoOplogDB      = []byte("\x02db\x00\x01\x00\x00\x00\x00")
	mongoOplogName    = []byte("\x02collection\x00\x06\x00\x00\x00oplog\x00")
)

const maxBSON = 16<<20 + 1<<20

// copyMongoOplog writes the oplog entries of a mongodump archive to w as an oplog.bson. The archive is runs of BSON
// documents, each run closed by 0xffffffff: the first describes the dump, every other opens with the name of its collection.
func copyMongoOplog(r io.Reader, w io.Writer) error {
	br := bufio.NewReaderSize(r, 1<<20)
	magic := make([]byte, 4)
	if _, err := io.ReadFull(br, magic); err != nil || !bytes.Equal(magic, mongoArchiveMagic) {
		return fmt.Errorf("not a mongodump archive")
	}
	prelude, opened, oplog := true, false, false
	var size [4]byte
	for {
		if _, err := io.ReadFull(br, size[:]); err == io.EOF {
			return nil
		} else if err != nil {
			return err
		}
		n := binary.LittleEndian.Uint32(size[:])
		if n == 0xffffffff {
			prelude, opened, oplog = false, false, false
			continue
		}
		if n < 5 || n > maxBSON {
			return fmt.Errorf("a document of %d bytes in the archive", n)
		}
		if opened && !oplog {
			if _, err := br.Discard(int(n) - 4); err != nil {
				return err
			}
			continue
		}
		doc := make([]byte, n)
		copy(doc, size[:])
		if _, err := io.ReadFull(br, doc[4:]); err != nil {
			return err
		}
		switch {
		case prelude:
		case !opened:
			opened = true
			oplog = bytes.Contains(doc, mongoOplogDB) && bytes.Contains(doc, mongoOplogName)
		case !changesMongoUsers(doc):
			if _, err := w.Write(doc); err != nil {
				return err
			}
		}
	}
}

// A user or role changed while the backup ran is not brought back either.
func changesMongoUsers(entry []byte) bool {
	_, rest, ok := bytes.Cut(entry, []byte("\x02ns\x00"))
	return ok && len(rest) > 4 && bytes.HasPrefix(rest[4:], []byte("admin.system."))
}
