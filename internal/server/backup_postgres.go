package server

// pgRestoreScript replaces the whole database in one transaction: what was made after the backup goes, then the dump
// comes back. A failure on either side of the pipe rolls it all back. /dev/stdout: before 12, -f - is a file named "-".
// Args: user, database.
const pgRestoreScript = `u=$1 db=$2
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
  pg_restore --clean --if-exists --single-transaction -f /dev/stdout ||
    printf '\n\\.\n%s\n' 'DO $$BEGIN RAISE EXCEPTION $m$the backup could not be read to its end$m$; END$$;'
} | psql -X -q -v ON_ERROR_STOP=1 -U "$u" -d "$db" >/dev/null`
