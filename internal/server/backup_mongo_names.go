package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// mongoArchiveHolds is what the opening run of a mongodump archive says is in it.
type mongoArchiveHolds struct {
	databases []string // the users' ones, in the archive's order
	oplog     bool     // a dump of the whole server, not of one database
}

// readMongoPrelude reads that run, and gives the archive back whole.
func readMongoPrelude(r io.Reader) (io.Reader, mongoArchiveHolds, error) {
	var holds mongoArchiveHolds
	br := bufio.NewReaderSize(r, 1<<20)
	read := make([]byte, 4)
	if _, err := io.ReadFull(br, read); err != nil || !bytes.Equal(read, mongoArchiveMagic) {
		return nil, holds, errors.New("not a mongodump archive")
	}
	for {
		var size [4]byte
		if _, err := io.ReadFull(br, size[:]); err != nil {
			return nil, holds, err
		}
		read = append(read, size[:]...)
		n := binary.LittleEndian.Uint32(size[:])
		if n == 0xffffffff {
			return io.MultiReader(bytes.NewReader(read), br), holds, nil
		}
		if n < 5 || n > maxBSON {
			return nil, holds, fmt.Errorf("a document of %d bytes in the archive", n)
		}
		doc := make([]byte, n-4)
		if _, err := io.ReadFull(br, doc); err != nil {
			return nil, holds, err
		}
		read = append(read, doc...)
		value, ok := bytes.CutPrefix(doc, []byte("\x02db\x00"))
		if !ok || len(value) < 5 {
			continue // the dump's own header
		}
		name, _, _ := bytes.Cut(value[4:], []byte{0})
		switch db := string(name); db {
		case "":
			holds.oplog = holds.oplog || bytes.Contains(doc, mongoOplogName)
		case "admin", "config", "local":
		default:
			if !slices.Contains(holds.databases, db) {
				holds.databases = append(holds.databases, db)
			}
		}
	}
}

var errNoMongosh = errors.New("this MongoDB has no mongosh")

// mongoEval runs js in the database's container, signed in. The password goes through the environment: argv is readable
// by every user of the server.
func mongoEval(ctx context.Context, d *pb.DatabaseDescriptor, js string) (string, error) {
	env := []string{"MONGO_USER=" + d.GetUser(), "MONGO_PW=" + d.GetPassword()}
	signIn := `if (process.env.MONGO_PW) db.getSiblingDB("admin").auth(process.env.MONGO_USER, process.env.MONGO_PW); `
	res, err := dockercli.RunEnvTail(ctx, 5*time.Minute, execOutputTailBytes, env,
		"exec", "-e", "MONGO_USER", "-e", "MONGO_PW", d.GetContainer(), "mongosh", "--quiet", "--eval", signIn+js)
	if err != nil {
		return "", err
	}
	if res.Code == 126 || res.Code == 127 {
		return "", errNoMongosh
	}
	if res.Code != 0 {
		return "", errors.New(strings.TrimSpace(res.Stderr + " " + res.Stdout))
	}
	return res.Stdout, nil
}

// mongoRenames is the database of the archive to restore under d's own name, "" to restore every one under its own.
// A whole server's dump may hold only a database its App named itself: it takes d's name when it came as a file and
// this server does not know it.
func mongoRenames(ctx context.Context, d *pb.DatabaseDescriptor, holds mongoArchiveHolds, uploaded bool) (string, error) {
	if d.GetDbName() == "" || len(holds.databases) != 1 || holds.databases[0] == d.GetDbName() {
		return "", nil
	}
	from := holds.databases[0]
	if !holds.oplog {
		return from, nil
	}
	if !uploaded {
		return "", nil
	}
	out, err := mongoEval(ctx, d, `print(JSON.stringify(db.adminCommand({listDatabases: 1, nameOnly: true}).databases.map(d => d.name)))`)
	if errors.Is(err, errNoMongosh) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("nothing was changed: the databases on this server could not be listed: %w", err)
	}
	var here []string
	lines := splitLines(strings.TrimSpace(out))
	if len(lines) == 0 || json.Unmarshal([]byte(lines[len(lines)-1]), &here) != nil {
		return "", errors.New("nothing was changed: the databases on this server could not be listed")
	}
	if slices.Contains(here, from) {
		return "", nil
	}
	return from, nil
}

// dropMongoDatabases empties what the archive is about to bring back: mongorestore drops only the collections it holds.
func dropMongoDatabases(ctx context.Context, d *pb.DatabaseDescriptor, names []string) error {
	list, _ := json.Marshal(names)
	_, err := mongoEval(ctx, d, `for (const n of `+string(list)+`) { const r = db.getSiblingDB(n).dropDatabase(); if (!r.ok) throw new Error(JSON.stringify(r)); }`)
	return err
}
