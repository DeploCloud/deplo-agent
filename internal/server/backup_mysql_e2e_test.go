package server

import (
	"context"
	"strings"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

func TestE2E_MysqlBackupBringsBackRoutinesAndEvents(t *testing.T) {
	for _, engine := range []struct{ dbType, image, client, env string }{
		{"mysql", "mysql:8", "mysql", "MYSQL"},
		{"mariadb", "mariadb:11", "mariadb", "MARIADB"},
	} {
		t.Run(engine.dbType, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
			defer cancel()
			if !dockercli.Available(ctx) {
				t.Skip("docker not available")
			}
			cfg, cleanupMinio := startMinio(t, ctx)
			defer cleanupMinio()
			name := "deplo-e2e-" + engine.dbType
			_, _ = dockercli.Run(ctx, 10*time.Second, "rm", "-f", name)
			res, err := dockercli.Run(ctx, 3*time.Minute, "run", "-d", "--name", name,
				"-e", engine.env+"_ROOT_PASSWORD=secret", "-e", engine.env+"_DATABASE=appdb", engine.image)
			if err != nil || res.Code != 0 {
				t.Skipf("cannot start %s (%v / %s)", engine.dbType, err, res.Stderr)
			}
			defer dockercli.Run(context.Background(), 15*time.Second, "rm", "-f", name)
			sql := func(q string) dockercli.Result {
				r, err := dockercli.Run(ctx, 30*time.Second, "exec", name, engine.client, "-h127.0.0.1", "-uroot", "-psecret", "-N", "-B", "-e", q, "appdb")
				if err != nil {
					t.Fatal(err)
				}
				return r
			}
			for i := 0; sql("SELECT 1").Code != 0; i++ {
				if i == 60 {
					t.Skip(engine.dbType + " did not become ready")
				}
				time.Sleep(2 * time.Second)
			}
			must := func(q string) string {
				r := sql(q)
				if r.Code != 0 {
					t.Fatalf("%s: %s", q, r.Stderr)
				}
				return strings.TrimSpace(r.Stdout)
			}
			must("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)")
			must("INSERT INTO t VALUES (1, 'it''s')")
			must("CREATE FUNCTION twice(n INT) RETURNS INT DETERMINISTIC RETURN n * 2")
			must("CREATE PROCEDURE add_one() INSERT INTO t VALUES (2, 'two')")
			must("CREATE EVENT nightly ON SCHEDULE EVERY 1 DAY DO DELETE FROM t WHERE id = 99")

			d := &pb.DatabaseDescriptor{Container: name, DbType: engine.dbType, DbName: "appdb", User: "root", Password: "secret"}
			target := &pb.S3Target{
				Endpoint: cfg.Endpoint, Region: cfg.Region, Bucket: cfg.Bucket,
				AccessKey: cfg.AccessKey, SecretKey: cfg.SecretKey,
				ObjectKey: "deplo/team/database/" + engine.dbType + "/e2e.sql.gz", PathStyle: true, AllowPrivateEndpoint: true,
			}
			svc := New(t.TempDir(), t.TempDir(), "/", "")
			bs := &fakeBackupStream{}
			if err := svc.Backup(&pb.BackupRequest{Kind: pb.BackupKind_BACKUP_KIND_DATABASE, S3: target, Database: d}, bs); err != nil {
				t.Fatal(err)
			}
			if r := bs.lastResult(t); !r.GetOk() {
				t.Fatalf("backup failed: %s", r.GetError())
			}
			must("CREATE TABLE later (id INT)")
			restore := func(db string) {
				into := &pb.DatabaseDescriptor{Container: name, DbType: engine.dbType, DbName: db, User: "root", Password: "secret"}
				rs := &fakeRestoreStream{}
				if err := svc.Restore(&pb.RestoreRequest{Kind: pb.BackupKind_BACKUP_KIND_DATABASE, S3: target, Database: into}, rs); err != nil {
					t.Fatal(err)
				}
				if r := rs.lastResult(t); !r.GetOk() {
					t.Fatalf("restore into %s failed: %s", db, r.GetError())
				}
			}
			restore("appdb")
			if got := must("SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'later'"); got != "0" {
				t.Error("a table made after the backup is still there")
			}
			must("DELETE FROM t")
			restore("other")
			if got := must("SELECT (SELECT COUNT(*) FROM other.t), (SELECT COUNT(*) FROM t)"); got != "1\t0" {
				t.Errorf("rows in the other database and in the first = %q, want 1 and 0", got)
			}
			restore("appdb")
			must("CALL add_one()")
			if got := must("SELECT GROUP_CONCAT(name ORDER BY id), twice(4) FROM t"); got != "it's,two\t8" {
				t.Errorf("got %q after the restore", got)
			}
			if got := must("SELECT COUNT(*) FROM information_schema.events WHERE event_schema = 'appdb'"); got != "1" {
				t.Errorf("%s events after the restore, want 1", got)
			}
		})
	}
}
