package server

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

var errClickhouseSeparate = fmt.Errorf("clickhouse uses the dedicated multi-statement path")

const clickhouseQueryTimeout = 5 * time.Minute

func chClientPrefix(d *pb.DatabaseDescriptor, stdin bool) (argv []string, env []string) {
	a := []string{"exec"}
	if stdin {
		a = append(a, "-i")
	}
	if pw := d.GetPassword(); pw != "" {
		a = append(a, "-e", "CLICKHOUSE_PASSWORD")
		env = []string{"CLICKHOUSE_PASSWORD=" + pw}
	}
	a = append(a, d.GetContainer(), "clickhouse-client")
	if u := d.GetUser(); u != "" {
		a = append(a, "--user", u)
	}
	return a, env
}

func (s *Service) chQuery(ctx context.Context, d *pb.DatabaseDescriptor, query string) (string, error) {
	argv, env := chClientPrefix(d, false)
	// TSVRaw: the default escapes, so a DDL holding a quote came out as \' and could not be run again.
	argv = append(argv, "--query", query+" FORMAT TSVRaw")
	res, err := dockercli.RunEnv(ctx, clickhouseQueryTimeout, env, argv...)
	if err != nil {
		return "", err
	}
	if res.Code != 0 {
		return "", fmt.Errorf("clickhouse query failed: %s", strings.TrimSpace(res.Stderr))
	}
	return res.Stdout, nil
}

func (s *Service) dumpClickhouse(ctx context.Context, d *pb.DatabaseDescriptor, w io.Writer) error {
	db := d.GetDbName()
	if db == "" {
		return fmt.Errorf("clickhouse backup requires a database name")
	}
	// A materialized view with no table of its own to write to keeps its rows in an inner one: they come with the view.
	tables, err := s.chNames(ctx, d, "engine NOT LIKE '%View%' AND engine != 'Dictionary' AND NOT is_temporary "+
		"AND NOT startsWith(name, '.inner.') AND NOT startsWith(name, '.inner_id.') ORDER BY name")
	if err != nil {
		return err
	}
	dictionaries, err := s.chNames(ctx, d, "engine = 'Dictionary' ORDER BY name")
	if err != nil {
		return err
	}
	// The oldest first: a view may read another one.
	views, err := s.chNames(ctx, d, "engine IN ('View', 'MaterializedView') ORDER BY metadata_modification_time, name")
	if err != nil {
		return err
	}

	bw := bufio.NewWriter(w)
	fmt.Fprintf(bw, "%s%q\n", chDumpHeader, db)
	// Gone before the first row goes back in: a live materialized view would count it again.
	for _, view := range slices.Backward(views) {
		fmt.Fprintf(bw, "DROP VIEW IF EXISTS `%s`.`%s`;\n", chQuoteIdent(db), chQuoteIdent(view))
	}
	for _, dict := range dictionaries {
		fmt.Fprintf(bw, "DROP DICTIONARY IF EXISTS `%s`.`%s`;\n", chQuoteIdent(db), chQuoteIdent(dict))
	}
	for _, tbl := range tables {
		fmt.Fprintf(bw, "DROP TABLE IF EXISTS `%s`.`%s`;\n", chQuoteIdent(db), chQuoteIdent(tbl))
		if err := s.dumpClickhouseObject(ctx, d, tbl, true, bw, w); err != nil {
			return err
		}
	}
	for _, dict := range dictionaries {
		if err := s.dumpClickhouseObject(ctx, d, dict, false, bw, w); err != nil {
			return err
		}
	}
	for _, view := range views {
		inner, err := s.chQuery(ctx, d, fmt.Sprintf("SELECT count() FROM system.tables AS i, (SELECT name, toString(uuid) AS id "+
			"FROM system.tables WHERE database='%[1]s' AND name='%[2]s') AS v "+
			"WHERE i.database='%[1]s' AND (i.name = concat('.inner.', v.name) OR i.name = concat('.inner_id.', v.id))", chEscape(db), chEscape(view)))
		if err != nil {
			return fmt.Errorf("read schema for %q: %w", view, err)
		}
		if err := s.dumpClickhouseObject(ctx, d, view, strings.TrimSpace(inner) != "0", bw, w); err != nil {
			return err
		}
	}
	return bw.Flush()
}

func (s *Service) chNames(ctx context.Context, d *pb.DatabaseDescriptor, which string) ([]string, error) {
	out, err := s.chQuery(ctx, d, fmt.Sprintf("SELECT name FROM system.tables WHERE database='%s' AND ", chEscape(d.GetDbName()))+which)
	return splitLines(out), err
}

// dumpClickhouseObject writes how the object is made and, when it holds rows of its own, the rows. bw writes to w.
func (s *Service) dumpClickhouseObject(ctx context.Context, d *pb.DatabaseDescriptor, name string, rows bool, bw *bufio.Writer, w io.Writer) error {
	db := d.GetDbName()
	ddl, err := s.chQuery(ctx, d, fmt.Sprintf(
		"SELECT create_table_query FROM system.tables WHERE database='%s' AND name='%s'",
		chEscape(db), chEscape(name)))
	if err != nil {
		return fmt.Errorf("read schema for %q: %w", name, err)
	}
	ddl = strings.TrimSpace(ddl)
	if rest, ok := strings.CutPrefix(ddl, "CREATE TABLE "); ok {
		ddl = chCreateTable + rest
	}
	fmt.Fprintf(bw, "%s;\n", ddl)
	if err := bw.Flush(); err != nil || !rows {
		return err
	}
	argv, env := chClientPrefix(d, false)
	qdb, qname := chQuoteIdent(db), chQuoteIdent(name)
	argv = append(argv, "--query", fmt.Sprintf(
		"SELECT * FROM `%s`.`%s` SETTINGS output_format_sql_insert_table_name='`%s`.`%s`', "+
			"output_format_sql_insert_include_column_names=1, output_format_sql_insert_max_batch_size=1000 FORMAT SQLInsert",
		qdb, qname, qdb, qname))
	code, err := dockercli.PipeOut(ctx, backupStepTimeout, w, env, argv...)
	if err != nil {
		return fmt.Errorf("dump data for %q: %w", name, err)
	}
	if code != 0 {
		return fmt.Errorf("dump data for %q exited %d", name, code)
	}
	_, err = io.WriteString(w, "\n")
	return err
}

const (
	chDumpHeader = "-- Deplo clickhouse backup 2 of database "
	// An agent before 1.0 wrote the schema as TSV escapes it.
	chEscapedHeader = "-- Deplo clickhouse backup of database "
	chCreateTable   = "CREATE TABLE IF NOT EXISTS "
)

var chUnescape = strings.NewReplacer(`\\`, `\`, `\'`, `'`, `\n`, "\n", `\t`, "\t")

// chDumpDatabase is the database a dump was made of, which every statement in it names; "" when it does not say.
func chDumpDatabase(br *bufio.Reader) string {
	head, _ := br.Peek(512)
	line, _, _ := strings.Cut(string(head), "\n")
	for _, h := range []string{chDumpHeader, chEscapedHeader} {
		if quoted, ok := strings.CutPrefix(line, h); ok {
			name, _ := strconv.Unquote(quoted)
			return name
		}
	}
	return ""
}

// readableClickhouse gives back a dump clickhouse can run: in an older one a quote in a table's schema is escaped,
// and the restore dropped the table before it met it.
func readableClickhouse(r io.Reader) (io.Reader, func()) {
	br := bufio.NewReader(r)
	if head, _ := br.Peek(len(chEscapedHeader)); string(head) != chEscapedHeader {
		return br, func() {}
	}
	pr, pw := io.Pipe()
	go func() {
		for {
			line, err := br.ReadString('\n')
			if strings.HasPrefix(line, chCreateTable) {
				line = chUnescape.Replace(line)
			}
			if _, werr := io.WriteString(pw, line); werr != nil {
				return
			}
			if err != nil {
				if err == io.EOF {
					err = nil
				}
				pw.CloseWithError(err)
				return
			}
		}
	}()
	return pr, func() { _ = pr.Close() }
}

func (s *Service) restoreClickhouse(ctx context.Context, d *pb.DatabaseDescriptor, src *artifactSource, e *rsEmitter) {
	e.log("info", fmt.Sprintf("Restoring clickhouse database %q into container %q from %s", d.GetDbName(), d.GetContainer(), src.label))

	rd, closeSrc, oerr := src.open(ctx)
	if oerr != nil {
		e.result(false, statusMessage(oerr))
		return
	}
	defer closeSrc()

	br := bufio.NewReader(rd)
	if from := chDumpDatabase(br); from != "" && d.GetDbName() != "" && from != d.GetDbName() {
		e.result(false, fmt.Sprintf("nothing was changed: this backup is of the database %q, and every table in it goes back under that name. "+
			"Restore it into a database called %q", from, from))
		return
	}
	dump, stop := readableClickhouse(br)
	defer stop()
	argv, env := chClientPrefix(d, true)
	argv = append(argv, "--multiquery")
	code, rerr := restorePipe(ctx, dump, env, argv...)
	if rerr != nil {
		e.result(false, "restore: "+rerr.Error())
		return
	}
	if code != 0 {
		e.result(false, fmt.Sprintf("clickhouse-client exited %d", code))
		return
	}
	if verr := src.verify(); verr != nil {
		e.result(false, statusMessage(verr))
		return
	}
	e.log("info", "Restore complete")
	e.result(true, "")
}

func chEscape(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, `\`, `\\`), `'`, `\'`)
}

func chQuoteIdent(s string) string {
	return strings.ReplaceAll(s, "`", "``")
}
