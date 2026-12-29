package server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
	"github.com/DeploCloud/deplo-agent/internal/dockercli"
)

func execWithSecretEnv(pw, name string, flags ...string) (argv []string, env []string) {
	a := append([]string{"exec"}, flags...)
	if pw != "" {
		a = append(a, "-e", name)
		env = []string{name + "=" + pw}
	}
	return a, env
}

const (
	mongoRestoreTool = "mongorestore --archive --drop"
	mongoReplayTool  = "mongorestore --oplogReplay"
)

// A replica set dumps with its oplog (one point in time); a standalone, which a database not yet
// converted still is, keeps the per-database dump.
func mongoShell(tool string, withPassword bool) string {
	auth, pre := ` ${2:+-u "$2" --authenticationDatabase=admin}`, ""
	if withPassword {
		// A tool that reads a config file gets the password in a 0600 one: argv is readable by every user of the server.
		bin, _, _ := strings.Cut(tool, " ")
		pre = "cfg= legacy=\nif " + bin + ` --help 2>/dev/null | grep -q -e --config; then
  umask 077; cfg=$(mktemp) || exit 1; trap 'rm -f "$cfg"' EXIT
  printf "password: '%s'\n" "$(printf %s "$MONGO_PW" | sed "s/'/''/g")" >"$cfg" || exit 1
else legacy=1; fi
`
		auth += ` ${cfg:+--config="$cfg"} ${legacy:+-p "$MONGO_PW"}`
	}
	switch tool {
	case mongoReplayTool:
		return pre + `umask 077; dir=$(mktemp -d) || exit 1; trap 'rm -rf "$dir" "$cfg"' EXIT
cat >"$dir/oplog.bson" || exit 1
` + tool + auth + ` "$dir"`
	case mongoRestoreTool:
		// $3 and $4: the archive's database, and the name to restore it under.
		return pre + tool + ` --nsExclude='admin.*' --nsExclude='config.*' ${3:+--nsFrom="$3.*"} ${4:+--nsTo="$4.*"}` + auth
	}
	// hello answers before any sign-in, so the probe needs no password.
	probe := `mongosh --quiet --eval 'quit(db.hello().setName?0:3)' >/dev/null 2>&1`
	return pre + "if " + probe + "; then " + tool + " --oplog" + auth + "; else " +
		tool + ` ${1:+--db="$1"}` + auth + "; fi"
}

func mysqlClient(dbType, kind string) string {
	if dbType == "mariadb" {
		if kind == "dump" {
			return "mariadb-dump"
		}
		return "mariadb"
	}
	if kind == "dump" {
		return "mysqldump"
	}
	return "mysql"
}

// One consistent snapshot without blocking writers; the binlog position goes in as a comment when the
// binary log is on (a database without one must still back up). Args: dump tool, client, user, database.
const mysqlDumpScript = `tool=$1 cli=$2 u=$3 db=$4
flags="--single-transaction --add-drop-table --routines --events --max-allowed-packet=1G"
if [ "$($cli -u "$u" -N -B -e 'SELECT @@log_bin' 2>/dev/null)" = 1 ]; then
  if $tool --help 2>/dev/null | grep -q -e --source-data; then flags="$flags --source-data=2"; else flags="$flags --master-data=2"; fi
fi
exec $tool -u "$u" $flags --databases "$db"`

func dumpArgv(d *pb.DatabaseDescriptor) (argv []string, env []string, err error) {
	c, user, db := d.GetContainer(), d.GetUser(), d.GetDbName()
	pw := d.GetPassword()
	dbType := strings.ToLower(d.GetDbType())
	switch dbType {
	case "postgres":
		a, env := execWithSecretEnv(pw, "PGPASSWORD")
		a = append(a, c, "pg_dump", "-U", user, "-Fc", db)
		return a, env, nil
	case "mysql", "mariadb":
		a, env := execWithSecretEnv(pw, "MYSQL_PWD")
		a = append(a, c, "sh", "-c", mysqlDumpScript, "sh", mysqlClient(dbType, "dump"), mysqlClient(dbType, "shell"), user, db)
		return a, env, nil
	case "mongodb":
		a, env := execWithSecretEnv(pw, "MONGO_PW")
		a = append(a, c, "sh", "-c", mongoShell("mongodump --archive", pw != ""), "sh", db, user)
		return a, env, nil
	case "redis":
		a, env := redisCliPrefix(c, pw)
		return append(a, "--rdb", "-"), env, nil
	case "clickhouse":
		return nil, nil, errClickhouseSeparate
	default:
		return nil, nil, fmt.Errorf("unsupported database engine %q", d.GetDbType())
	}
}

func restoreArgv(d *pb.DatabaseDescriptor) (argv []string, env []string, err error) {
	c, user, db := d.GetContainer(), d.GetUser(), d.GetDbName()
	pw := d.GetPassword()
	dbType := strings.ToLower(d.GetDbType())
	switch dbType {
	case "postgres":
		a, env := execWithSecretEnv(pw, "PGPASSWORD", "-i")
		a = append(a, c, "sh", "-c", pgRestoreScript, "sh", user, db)
		return a, env, nil
	case "mysql", "mariadb":
		a, env := execWithSecretEnv(pw, "MYSQL_PWD", "-i")
		a = append(a, c, mysqlClient(dbType, "shell"), "--max-allowed-packet=1G", "-u", user)
		return a, env, nil
	case "mongodb":
		a, env := execWithSecretEnv(pw, "MONGO_PW", "-i")
		a = append(a, c, "sh", "-c", mongoShell(mongoRestoreTool, pw != ""), "sh", "", user)
		return a, env, nil
	case "redis":
		return nil, nil, errRedisRestoreSeparate
	case "clickhouse":
		return nil, nil, errClickhouseSeparate
	default:
		return nil, nil, fmt.Errorf("unsupported database engine %q", d.GetDbType())
	}
}

// holdDatabase lets backups of a database run beside each other, and a restore alone. A restore outlives the call that
// asked for it, so whoever comes second is told at once instead of waiting.
func (s *Service) holdDatabase(container string, restore bool) (release func(), err error) {
	s.dbMu.Lock()
	defer s.dbMu.Unlock()
	switch n := s.dbBusy[container]; {
	case n < 0:
		return nil, errors.New("a restore of this database is still running: try again when it ends")
	case n > 0 && restore:
		return nil, errors.New("a backup of this database is still running, so nothing was changed: try again when it ends")
	}
	if s.dbBusy == nil {
		s.dbBusy = map[string]int{}
	}
	step := 1
	if restore {
		step = -1
	}
	s.dbBusy[container] += step
	return func() {
		s.dbMu.Lock()
		defer s.dbMu.Unlock()
		if s.dbBusy[container] -= step; s.dbBusy[container] == 0 {
			delete(s.dbBusy, container)
		}
	}, nil
}

func (s *Service) backupDatabase(ctx context.Context, d *pb.DatabaseDescriptor, dest *artifactDestination, e *bkEmitter) {
	if d == nil || d.GetContainer() == "" {
		e.fail("database backup request missing descriptor / container")
		return
	}
	if err := assertDatabaseOwned(ctx, d); err != nil {
		e.fail(statusMessage(err))
		return
	}
	release, err := s.holdDatabase(d.GetContainer(), false)
	if err != nil {
		e.fail(err.Error())
		return
	}
	defer release()
	e.log("info", fmt.Sprintf("Dumping %s database %q from container %q", d.GetDbType(), d.GetDbName(), d.GetContainer()))

	var produce func(w io.Writer) error
	switch strings.ToLower(d.GetDbType()) {
	case "clickhouse":
		produce = func(w io.Writer) error { return s.dumpClickhouse(ctx, d, w) }
	default:
		argv, env, err := dumpArgv(d)
		if err != nil {
			e.fail(err.Error())
			return
		}
		produce = func(w io.Writer) error {
			rdb := &rdbWriter{w: w}
			if strings.ToLower(d.GetDbType()) == "redis" {
				w = rdb
			}
			code, derr := dockercli.PipeOut(ctx, backupStepTimeout, w, env, argv...)
			if derr != nil {
				return derr
			}
			if code != 0 {
				return fmt.Errorf("dump exited %d", code)
			}
			return rdb.finish()
		}
	}

	written, werr := s.writeArtifact(ctx, dest, produce)
	if werr != nil {
		e.fail(statusMessage(werr))
		return
	}
	e.log("info", fmt.Sprintf("Wrote %s (%d bytes)", dest.label, written.size))
	e.done(dest.key, written)
}

func (s *Service) restoreDatabase(ctx context.Context, d *pb.DatabaseDescriptor, src *artifactSource, e *rsEmitter) {
	if d == nil || d.GetContainer() == "" {
		e.result(false, "database restore request missing descriptor / container")
		return
	}
	if err := assertDatabaseOwned(ctx, d); err != nil {
		e.result(false, statusMessage(err))
		return
	}
	release, err := s.holdDatabase(d.GetContainer(), true)
	if err != nil {
		e.result(false, err.Error())
		return
	}
	defer release()
	argv, env, err := restoreArgv(d)
	if err != nil {
		switch err {
		case errRedisRestoreSeparate:
			s.restoreRedis(ctx, d, src, e)
		case errClickhouseSeparate:
			s.restoreClickhouse(ctx, d, src, e)
		default:
			e.result(false, err.Error())
		}
		return
	}
	e.log("info", fmt.Sprintf("Restoring %s database %q into container %q from %s", d.GetDbType(), d.GetDbName(), d.GetContainer(), src.label))

	rd, closeSrc, err := src.open(ctx)
	if err != nil {
		e.result(false, statusMessage(err))
		return
	}
	defer closeSrc()
	var code int
	var rerr error
	switch strings.ToLower(d.GetDbType()) {
	case "mongodb":
		code, rerr = s.restoreMongo(ctx, d, rd, src.configUntrusted, env, argv, e)
	case "mysql", "mariadb":
		dump, stop := retargetMysqlDump(rd, d.GetDbName())
		defer stop()
		code, rerr = restorePipe(ctx, dump, env, argv...)
	default:
		code, rerr = restorePostgres(ctx, rd, d.GetContainer(), env, argv, e)
	}
	if rerr != nil {
		msg := "restore: " + rerr.Error()
		if strings.Contains(msg, "other objects depend on it") {
			msg = "nothing was changed: the database holds tables or other objects made after this backup that depend on what it brings back. Remove them, or wipe the database, and restore again. " + msg
		}
		e.result(false, msg)
		return
	}
	if code != 0 {
		e.result(false, fmt.Sprintf("restore tool exited %d", code))
		return
	}
	if verr := src.verify(); verr != nil {
		e.result(false, statusMessage(verr))
		return
	}
	e.log("info", "Restore complete")
	e.result(true, "")
}

var errRedisRestoreSeparate = fmt.Errorf("redis restore uses the dedicated file-swap path")

func (s *Service) restoreRedis(ctx context.Context, d *pb.DatabaseDescriptor, src *artifactSource, e *rsEmitter) {
	c, pw := d.GetContainer(), d.GetPassword()
	e.log("info", fmt.Sprintf("Restoring redis %q into container %q from %s", d.GetDbName(), c, src.label))

	cliArgv, cliEnv := redisCliPrefix(c, pw)
	cli := func(args ...string) []string { return append(cliArgv, args...) }

	dir := cmp.Or(redisConfig(ctx, c, pw, "dir"), "/data")
	rdbPath := dir + "/" + cmp.Or(redisConfig(ctx, c, pw, "dbfilename"), "dump.rdb")

	// Opened first: a missing or undecryptable artifact must fail before FLUSHALL empties redis.
	rd, closeSrc, oerr := src.open(ctx)
	if oerr != nil {
		e.result(false, statusMessage(oerr))
		return
	}
	defer closeSrc()
	// A restore that fails before the flush leaves redis saving as it did. After it, saving would write
	// the emptied dataset over the files the next start reloads the old data from.
	save, serr := readRedisConfig(ctx, c, pw, "save")
	if serr != nil {
		e.result(false, serr.Error())
		return
	}
	aof := redisConfig(ctx, c, pw, "appendonly")
	flushed := false
	defer func() {
		if flushed {
			return
		}
		bg := context.WithoutCancel(ctx)
		_, _ = dockercli.RunEnvTail(bg, 15*time.Second, execOutputTailBytes, cliEnv, cli("CONFIG", "SET", "save", save)...)
		if aof != "" {
			_, _ = dockercli.RunEnvTail(bg, 15*time.Second, execOutputTailBytes, cliEnv, cli("CONFIG", "SET", "appendonly", aof)...)
		}
	}()
	if res, err := dockercli.RunEnvTail(ctx, 15*time.Second, execOutputTailBytes, cliEnv, cli("CONFIG", "SET", "save", "")...); err != nil || res.Code != 0 {
		e.result(false, "redis CONFIG SET save: "+combineErr(err, res.Stderr))
		return
	}
	// Append-only stays off from here: the next start must load the snapshot written below, not the
	// append-only file, which still holds the data being replaced.
	if res, err := dockercli.RunEnvTail(ctx, 15*time.Second, execOutputTailBytes, cliEnv, cli("CONFIG", "SET", "appendonly", "no")...); err != nil || res.Code != 0 {
		e.result(false, "redis CONFIG SET appendonly: "+combineErr(err, res.Stderr))
		return
	}
	flushed = true
	if res, err := dockercli.RunEnvTail(ctx, 30*time.Second, execOutputTailBytes, cliEnv, cli("FLUSHALL")...); err != nil || res.Code != 0 {
		e.result(false, "redis FLUSHALL: "+combineErr(err, res.Stderr))
		return
	}
	rdb, stop := readableRDB(rd)
	defer stop()
	if code, werr := restorePipe(ctx, rdb, nil,
		"exec", "-i", c, "sh", "-c", "cat > "+shellQuote(rdbPath)); werr != nil {
		e.result(false, "write RDB into container: "+werr.Error())
		return
	} else if code != 0 {
		e.result(false, fmt.Sprintf("write RDB into container exited %d", code))
		return
	}

	aofName, aofDir := redisConfig(ctx, c, pw, "appendfilename"), redisConfig(ctx, c, pw, "appenddirname")
	if code, rerr := dockercli.RunTail(ctx, 30*time.Second, execOutputTailBytes, "exec", c, "sh", "-c",
		redisSwapScript, "sh", dir, rdbPath, cmp.Or(aofName, "appendonly.aof"), aofDir, aof); rerr != nil || code.Code != 0 {
		e.result(false, "replace the append-only file: "+combineErr(rerr, code.Stderr))
		return
	}

	e.log("info", "Reloading redis from the restored snapshot")
	_, _ = dockercli.RunEnvTail(ctx, 15*time.Second, execOutputTailBytes, cliEnv, cli("SHUTDOWN", "NOSAVE")...)

	if !waitRedisReady(ctx, c, pw, 60*time.Second) {
		e.result(false, "redis did not come back after SHUTDOWN NOSAVE - ensure the container has a restart policy")
		return
	}
	if verr := src.verify(); verr != nil {
		e.result(false, statusMessage(verr))
		return
	}
	e.log("info", "Restore complete")
	e.result(true, "")
}

// A redis told to append from its start reads the append-only files alone and ignores a snapshot next to them: the
// snapshot goes in as their base, which since redis 7 needs its folder and manifest. Args: folder, snapshot, file, folder of the files, yes|no.
const redisSwapScript = `rm -rf "$1/appendonlydir" "$1/appendonly.aof" "$1/$3" || exit 1
[ -z "$4" ] || rm -rf "$1/$4" || exit 1
[ "$5" = yes ] || exit 0
[ -n "$4" ] || exec mv "$2" "$1/$3"
mkdir -p "$1/$4" && mv "$2" "$1/$4/$3.1.base.rdb" && echo "file $3.1.base.rdb seq 1 type b" >"$1/$4/$3.manifest"`

func redisCliPrefix(container, pw string) (argv []string, env []string) {
	argv, env = execWithSecretEnv(pw, "REDISCLI_AUTH")
	return append(argv, container, "redis-cli"), env
}

func redisConfig(ctx context.Context, container, pw, key string) string {
	value, _ := readRedisConfig(ctx, container, pw, key)
	return value
}

func readRedisConfig(ctx context.Context, container, pw, key string) (string, error) {
	argv, env := redisCliPrefix(container, pw)
	res, err := dockercli.RunEnvTail(ctx, 10*time.Second, execOutputTailBytes, env, append(argv, "CONFIG", "GET", key)...)
	if err != nil || res.Code != 0 {
		return "", fmt.Errorf("redis CONFIG GET %s: %s", key, combineErr(err, res.Stderr))
	}
	lines := strings.Split(strings.TrimSpace(res.Stdout), "\n")
	if len(lines) >= 2 {
		return strings.TrimSpace(lines[1]), nil
	}
	return "", nil
}

// redisLoadMax bounds how long a redis may say it is still loading what was restored.
const redisLoadMax = time.Hour

func waitRedisReady(ctx context.Context, container, pw string, timeout time.Duration) bool {
	deadline, giveUp := time.Now().Add(timeout), time.Now().Add(redisLoadMax)
	argv, env := redisCliPrefix(container, pw)
	ping := append(argv, "PING")
	for time.Now().Before(deadline) && time.Now().Before(giveUp) {
		res, err := dockercli.RunEnvTail(ctx, 5*time.Second, execOutputTailBytes, env, ping...)
		if err == nil && res.Code == 0 && strings.Contains(strings.ToUpper(res.Stdout), "PONG") {
			return true
		}
		// It is back and reading its data in, which takes minutes for a large one.
		if err == nil && strings.Contains(res.Stdout+res.Stderr, "LOADING") {
			deadline = time.Now().Add(timeout)
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(2 * time.Second):
		}
	}
	return false
}
