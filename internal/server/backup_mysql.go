package server

import (
	"bufio"
	"errors"
	"io"
	"regexp"
	"strings"
)

// mysqlNamesDatabase is a line of a dump that names its database. A row never starts a line: its line breaks are escaped.
var mysqlNamesDatabase = regexp.MustCompile("^(CREATE DATABASE (?:/\\*!\\d+ IF NOT EXISTS\\*/ |IF NOT EXISTS )?|USE |ALTER DATABASE )(`(?:[^`]|``)+`)")

// retargetMysqlDump restores a dump into target, whatever database it was made of, and empties that one first: the dump
// drops only the tables it holds. Grants on a database outlive it, and the dump makes it again with its charset.
func retargetMysqlDump(r io.Reader, target string) (io.Reader, func()) {
	if target == "" {
		return r, func() {}
	}
	pr, pw := io.Pipe()
	go func() {
		bw := bufio.NewWriterSize(pw, 64<<10)
		err := rewriteMysqlDump(bufio.NewReaderSize(r, 64<<10), bw, "`"+strings.ReplaceAll(target, "`", "``")+"`")
		if ferr := bw.Flush(); err == nil {
			err = ferr
		}
		pw.CloseWithError(err)
	}()
	return pr, func() { _ = pr.Close() }
}

func rewriteMysqlDump(br *bufio.Reader, bw *bufio.Writer, target string) error {
	made, lineStart := "", true
	for {
		chunk, err := br.ReadSlice('\n')
		if lineStart {
			if m := mysqlNamesDatabase.FindSubmatchIndex(chunk[:min(len(chunk), 512)]); m != nil {
				verb, name := string(chunk[:m[3]]), string(chunk[m[4]:m[5]])
				if made == "" && strings.HasPrefix(verb, "CREATE") {
					made = name
					if _, werr := bw.WriteString("DROP DATABASE IF EXISTS " + target + ";\n"); werr != nil {
						return werr
					}
				}
				if name == made {
					if _, werr := bw.WriteString(verb + target); werr != nil {
						return werr
					}
					chunk = chunk[m[5]:]
				}
			}
		}
		if _, werr := bw.Write(chunk); werr != nil {
			return werr
		}
		if err == io.EOF {
			return nil
		}
		if err != nil && !errors.Is(err, bufio.ErrBufferFull) {
			return err
		}
		lineStart = err == nil
	}
}
