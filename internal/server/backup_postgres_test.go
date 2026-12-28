package server

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

const pgSchemaWithRoles = `ALTER TABLE public.t OWNER TO app;
ALTER FUNCTION public.f(a integer, b text) OWNER TO "Mixed ""Case""";
CREATE POLICY p ON public.t FOR SELECT TO reader, "two words" USING ((id > 0));
SET SESSION AUTHORIZATION lender;
GRANT SELECT ON TABLE public."odd TO name" TO reader WITH GRANT OPTION;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT ALL ON SCHEMA public TO pg_monitor;
REVOKE ALL ON TABLE public.t FROM app;
ALTER DEFAULT PRIVILEGES FOR ROLE maker IN SCHEMA public GRANT SELECT ON TABLES TO o$1;
CREATE USER MAPPING FOR mapped SERVER s;
-- GRANT ALL TO comment;
`

func TestPgDumpRoles(t *testing.T) {
	got := pgDumpRoles(pgSchemaWithRoles)
	want := []string{`Mixed "Case"`, "app", "lender", "maker", "mapped", "o$1", "reader", "two words"}
	if !slices.Equal(got, want) {
		t.Errorf("got %q\nwant %q", got, want)
	}
	if got := pgCreateRole("o'neil"); strings.Count(got, "'o''neil'") != 2 {
		t.Errorf("the name is not quoted:\n%s", got)
	}
}

// A dump granting to a role the new database never had came back as an empty database.
func TestRestorePostgres_createsTheRolesTheDumpNames(t *testing.T) {
	dir := t.TempDir()
	dockerOnPath(t, `case "$*" in
*" pg_restore -s "*) head -c 10 >/dev/null; cat <<'SQL'
`+pgSchemaWithRoles+`SQL
;;
*"sh -c"*) for a; do printf '%s\n' "$a"; done >`+dir+`/args; cat >`+dir+`/dump ;;
esac`)
	// Longer than what is read ahead: nothing of it may be lost or sent twice.
	dump := []byte(strings.Repeat("0123456789abcdef", pgDumpStart/16+1000))
	for size, b := range map[string][]byte{"long": dump, "short": dump[:4000]} {
		e, result := collectRestore()
		New(t.TempDir(), t.TempDir(), "/", "").restoreDatabase(t.Context(),
			&pb.DatabaseDescriptor{Container: "pg", DbType: "postgres", DbName: "shop", User: "app"}, spooledSource(t, gzipped(t, b)), e)
		if r := result(); r == nil || !r.GetOk() {
			t.Fatalf("%s: %+v", size, r)
		}
		if got, _ := os.ReadFile(filepath.Join(dir, "dump")); string(got) != string(b) {
			t.Errorf("%s: the dump arrived as %d bytes, want %d", size, len(got), len(b))
		}
		args, _ := os.ReadFile(filepath.Join(dir, "args"))
		if n := strings.Count(string(args), "CREATE ROLE %I NOLOGIN"); n != 8 || !strings.Contains(string(args), "rolname = 'reader'") {
			t.Errorf("%s: %d roles created:\n%s", size, n, args)
		}
	}
}
