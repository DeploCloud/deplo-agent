package server

import (
	"bytes"
	"context"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

// pgRestoreScript replaces the whole database in one transaction: what was made after the backup goes, then the dump
// comes back. A failure on either side of the pipe rolls it all back. /dev/stdout: before 12, -f - is a file named "-".
// Args: user, database, then the statements to run before the dump.
const pgRestoreScript = `u=$1 db=$2
shift 2
{
  cat <<'SQL'
SET client_min_messages = error;
BEGIN;
DO $deplo$
DECLARE r record;
BEGIN
  FOR r IN
    SELECT 1 AS step, format('DROP %s IF EXISTS %I.%I CASCADE', CASE c.relkind WHEN 'v' THEN 'VIEW'
        WHEN 'm' THEN 'MATERIALIZED VIEW' WHEN 'S' THEN 'SEQUENCE' WHEN 'f' THEN 'FOREIGN TABLE' ELSE 'TABLE' END,
        n.nspname, c.relname) AS stmt
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f') AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
        AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e')
    UNION ALL
    SELECT 2, format('DROP %s IF EXISTS %s CASCADE', CASE WHEN current_setting('server_version_num')::int >= 110000 THEN 'ROUTINE'
        WHEN EXISTS (SELECT 1 FROM pg_aggregate a WHERE a.aggfnoid = p.oid) THEN 'AGGREGATE' ELSE 'FUNCTION' END,
        p.oid::regprocedure)
      FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
      WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
        AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_proc'::regclass AND d.objid = p.oid AND d.deptype = 'e')
    UNION ALL
    SELECT 3, format('DROP TYPE IF EXISTS %I.%I CASCADE', n.nspname, t.typname)
      FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace LEFT JOIN pg_class c ON c.oid = t.typrelid
      WHERE (t.typtype IN ('e', 'd', 'r') OR c.relkind = 'c') AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
        AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_type'::regclass AND d.objid = t.oid AND d.deptype = 'e')
    ORDER BY 1
  LOOP
    BEGIN
      EXECUTE r.stmt;
    EXCEPTION WHEN OTHERS THEN
      NULL; -- Something else needs it, or it went with what it belonged to: the dump decides.
    END;
  END LOOP;
END
$deplo$;
SQL
  printf '%s\n' "$@"
  pg_restore --clean --if-exists --single-transaction -f /dev/stdout ||
    printf '\n\\.\n%s\n' 'DO $$BEGIN RAISE EXCEPTION $m$the backup could not be read to its end$m$; END$$;'
} | psql -X -q -v ON_ERROR_STOP=1 -U "$u" -d "$db" >/dev/null`

// pgDumpStart is how much of a dump is read ahead for the roles it names: its table of contents, never the data.
const pgDumpStart = 16 << 20

// restorePostgres first creates the roles the dump names and this database lacks: pg_dump leaves them out, and a GRANT to
// a missing one undoes the whole restore. They cannot sign in: their passwords are in no backup.
func restorePostgres(ctx context.Context, src io.Reader, container string, env, argv []string, e *rsEmitter) (int, error) {
	head, err := readStart(ctx, src, pgDumpStart)
	if err != nil && err != io.EOF {
		return -1, err
	}
	var ddl bytes.Buffer
	if _, lerr := dockercli.PipeThrough(ctx, 2*time.Minute, bytes.NewReader(head), &ddl, nil,
		"exec", "-i", container, "pg_restore", "-s", "-f", "/dev/stdout"); lerr == nil {
		if roles := pgDumpRoles(ddl.String()); len(roles) > 0 {
			e.log("info", "Roles this backup names, created without a password if the database lacks them: "+strings.Join(roles, ", "))
			argv = slices.Clone(argv)
			for _, r := range roles {
				argv = append(argv, pgCreateRole(r))
			}
		}
	}
	whole := io.Reader(bytes.NewReader(head))
	if err == nil {
		whole = io.MultiReader(whole, src)
	}
	return restorePipe(ctx, whole, env, argv...)
}

const pgName = `(?:"(?:[^"]|"")+"|[a-z_][a-z0-9_$]*)`

var (
	pgNamesRoles = regexp.MustCompile(`(?m)^(?:ALTER .* OWNER TO|GRANT .* TO|REVOKE .* FROM|SET SESSION AUTHORIZATION|CREATE POLICY .*? TO|` +
		`ALTER DEFAULT PRIVILEGES .* (?:TO|FROM)|CREATE USER MAPPING FOR) (` + pgName + `(?:, ` + pgName + `)*)`)
	pgDefaultsOf = regexp.MustCompile(`(?m)^ALTER DEFAULT PRIVILEGES FOR ROLE (` + pgName + `)`)
	pgOneName    = regexp.MustCompile(pgName)
)

// pgDumpRoles lists the roles named by a dump's schema, as pg_dump writes it: one statement a line. PUBLIC is no role,
// and pg_ is the server's own.
func pgDumpRoles(ddl string) []string {
	var roles []string
	for _, m := range append(pgNamesRoles.FindAllStringSubmatch(ddl, -1), pgDefaultsOf.FindAllStringSubmatch(ddl, -1)...) {
		for _, name := range pgOneName.FindAllString(m[1], -1) {
			if strings.HasPrefix(name, `"`) {
				name = strings.ReplaceAll(name[1:len(name)-1], `""`, `"`)
			}
			if !strings.HasPrefix(name, "pg_") {
				roles = append(roles, name)
			}
		}
	}
	slices.Sort(roles)
	return slices.Compact(roles)
}

func pgCreateRole(name string) string {
	lit := "'" + strings.ReplaceAll(name, "'", "''") + "'"
	return `DO $deplo$BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = ` + lit + `) THEN
    EXECUTE format('CREATE ROLE %I NOLOGIN', ` + lit + `);
  END IF;
EXCEPTION WHEN insufficient_privilege THEN
  NULL; -- The dump decides.
END$deplo$;`
}
