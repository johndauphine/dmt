package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	_ "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "github.com/microsoft/go-mssqldb"
)

// engine is one database server the probe migrates between. Each engine's
// defaults match the disposable containers from `make matrix-probe-up`; the
// MATRIX_PROBE_<ENGINE>_{HOST,PORT,USER,PASSWORD} variables override them.
type engine struct {
	name     string // dmt driver name and catalog file name
	host     string
	port     int
	user     string
	password string
}

// defaultPassword is the documented password of the disposable test
// containers (see CLAUDE.md); never a real credential.
const defaultPassword = "TestPass2024"

var engineDefaults = map[string]engine{
	"mssql":      {name: "mssql", host: "127.0.0.1", port: 14331, user: "sa"},
	"postgres":   {name: "postgres", host: "127.0.0.1", port: 54321, user: "postgres"},
	"mysql":      {name: "mysql", host: "127.0.0.1", port: 33061, user: "root"},
	"clickhouse": {name: "clickhouse", host: "127.0.0.1", port: 19001, user: "default"},
}

func newEngine(name string) (engine, error) {
	e, ok := engineDefaults[name]
	if !ok {
		return engine{}, fmt.Errorf("unknown engine %q (want mssql, postgres, mysql or clickhouse)", name)
	}
	prefix := "MATRIX_PROBE_" + strings.ToUpper(name) + "_"
	if v := os.Getenv(prefix + "HOST"); v != "" {
		e.host = v
	}
	if v := os.Getenv(prefix + "PORT"); v != "" {
		port, err := strconv.Atoi(v)
		if err != nil {
			return engine{}, fmt.Errorf("%sPORT: %w", prefix, err)
		}
		e.port = port
	}
	if v := os.Getenv(prefix + "USER"); v != "" {
		e.user = v
	}
	e.password = defaultPassword
	if v, ok := os.LookupEnv(prefix + "PASSWORD"); ok {
		e.password = v
	}
	return e, nil
}

// passwordEnv names the variable the dmt config reads this engine's password
// from, so the generated config files never contain it.
func (e engine) passwordEnv() string {
	return "MATRIX_PROBE_DMT_" + strings.ToUpper(e.name) + "_PASSWORD"
}

// open connects to database db, or to the server's default database when db
// is empty.
func (e engine) open(db string) (*sql.DB, error) {
	addr := fmt.Sprintf("%s:%d", e.host, e.port)
	switch e.name {
	case "postgres":
		if db == "" {
			db = "postgres"
		}
		u := url.URL{Scheme: "postgres", User: url.UserPassword(e.user, e.password), Host: addr, Path: "/" + db, RawQuery: "sslmode=disable"}
		return sql.Open("pgx", u.String())
	case "mssql":
		q := url.Values{"encrypt": {"disable"}}
		if db != "" {
			q.Set("database", db)
		}
		u := url.URL{Scheme: "sqlserver", User: url.UserPassword(e.user, e.password), Host: addr, RawQuery: q.Encode()}
		return sql.Open("sqlserver", u.String())
	case "mysql":
		cfg := mysql.NewConfig()
		cfg.User, cfg.Passwd, cfg.Net, cfg.Addr, cfg.DBName = e.user, e.password, "tcp", addr, db
		// Compare TIMESTAMP values in UTC. Scan temporal values as text so the
		// check parses MySQL's own spelling, including TIME beyond 24 hours.
		cfg.Params = map[string]string{"time_zone": "'+00:00'"}
		cfg.Loc = time.UTC
		return sql.Open("mysql", cfg.FormatDSN())
	case "clickhouse":
		if db == "" {
			db = "default"
		}
		u := url.URL{Scheme: "clickhouse", User: url.UserPassword(e.user, e.password), Host: addr, Path: "/" + db}
		return sql.Open("clickhouse", u.String())
	}
	return nil, fmt.Errorf("unknown engine %q", e.name)
}

// resetDatabase drops and recreates database db.
func (e engine) resetDatabase(ctx context.Context, admin *sql.DB, db string) error {
	var stmts []string
	switch e.name {
	case "postgres":
		stmts = []string{"DROP DATABASE IF EXISTS " + db + " WITH (FORCE)", "CREATE DATABASE " + db}
	case "mssql":
		stmts = []string{
			"IF DB_ID('" + db + "') IS NOT NULL BEGIN ALTER DATABASE " + db + " SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE " + db + " END",
			"CREATE DATABASE " + db,
		}
	case "mysql":
		stmts = []string{"DROP DATABASE IF EXISTS " + db, "CREATE DATABASE " + db + " CHARACTER SET utf8mb4"}
	case "clickhouse":
		stmts = []string{"DROP DATABASE IF EXISTS " + db + " SYNC", "CREATE DATABASE " + db}
	}
	for _, stmt := range stmts {
		if _, err := admin.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("%s: %s: %w", e.name, stmt, err)
		}
	}
	return nil
}

// dropDatabase removes database db, ignoring a database that does not exist.
func (e engine) dropDatabase(ctx context.Context, admin *sql.DB, db string) error {
	stmt := "DROP DATABASE IF EXISTS " + db
	switch e.name {
	case "postgres":
		stmt += " WITH (FORCE)"
	case "mssql":
		stmt = "IF DB_ID('" + db + "') IS NOT NULL BEGIN ALTER DATABASE " + db + " SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE " + db + " END"
	case "clickhouse":
		stmt += " SYNC"
	}
	_, err := admin.ExecContext(ctx, stmt)
	return err
}

// qualified names a probe table in database db for the harness's own queries.
func (e engine) qualified(db, table string) string {
	switch e.name {
	case "mssql":
		return "dbo." + table
	case "clickhouse":
		return db + "." + table
	}
	return table
}

// createTable creates and fills one probe table in database db.
func (e engine) createTable(ctx context.Context, conn *sql.DB, db string, t probeTable) error {
	name := e.qualified(db, t.Name)
	var ddl string
	switch e.name {
	case "clickhouse":
		ddl = fmt.Sprintf("CREATE TABLE %s (id Int32, v %s) ENGINE = MergeTree ORDER BY id", name, t.Type)
	case "postgres":
		ddl = fmt.Sprintf("CREATE TABLE %s (id integer PRIMARY KEY, v %s)", name, t.Type)
	default:
		ddl = fmt.Sprintf("CREATE TABLE %s (id int PRIMARY KEY, v %s NULL)", name, t.Type)
	}
	if _, err := conn.ExecContext(ctx, ddl); err != nil {
		return fmt.Errorf("%s: creating %s: %w", e.name, t.Name, err)
	}
	rows := make([]string, len(t.Values))
	for i, v := range t.Values {
		rows[i] = fmt.Sprintf("(%d, %s)", i+1, v)
	}
	insert := fmt.Sprintf("INSERT INTO %s (id, v) VALUES %s", name, strings.Join(rows, ", "))
	if _, err := conn.ExecContext(ctx, insert); err != nil {
		return fmt.Errorf("%s: filling %s: %w", e.name, t.Name, err)
	}
	return nil
}

// readValues returns column v of a probe table keyed by id.
func (e engine) readValues(ctx context.Context, conn *sql.DB, db, table string) (map[int64]any, error) {
	rows, err := conn.QueryContext(ctx, "SELECT id, v FROM "+e.qualified(db, table)+" ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := map[int64]any{}
	for rows.Next() {
		var id int64
		var v any
		if err := rows.Scan(&id, &v); err != nil {
			return nil, err
		}
		values[id] = v
	}
	return values, rows.Err()
}

// columnType reports the declared type of column v in a target table, or ""
// when the table does not exist.
func (e engine) columnType(ctx context.Context, conn *sql.DB, db, table string) (string, error) {
	var query string
	var args []any
	switch e.name {
	case "postgres":
		query = `SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a
			JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = 'public' AND c.relname = $1 AND a.attname = 'v'`
		args = []any{table}
	case "mssql":
		query = `SELECT CASE
				WHEN t.name IN ('decimal', 'numeric') THEN t.name + '(' + CAST(c.precision AS varchar) + ',' + CAST(c.scale AS varchar) + ')'
				WHEN t.name IN ('datetime2', 'datetimeoffset', 'time') THEN t.name + '(' + CAST(c.scale AS varchar) + ')'
				WHEN t.name IN ('char', 'varchar', 'binary', 'varbinary') THEN t.name + '(' + CASE WHEN c.max_length = -1 THEN 'max' ELSE CAST(c.max_length AS varchar) END + ')'
				WHEN t.name IN ('nchar', 'nvarchar') THEN t.name + '(' + CASE WHEN c.max_length = -1 THEN 'max' ELSE CAST(c.max_length / 2 AS varchar) END + ')'
				ELSE t.name END
			FROM sys.columns c JOIN sys.types t ON t.user_type_id = c.user_type_id
			WHERE c.object_id = OBJECT_ID(@p1) AND c.name = 'v'`
		args = []any{"dbo." + table}
	case "mysql":
		query = "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = 'v'"
		args = []any{db, table}
	case "clickhouse":
		query = "SELECT type FROM system.columns WHERE database = ? AND table = ? AND name = 'v'"
		args = []any{db, table}
	}
	var typ string
	err := conn.QueryRowContext(ctx, query, args...).Scan(&typ)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return typ, err
}

// endpoint renders this engine as a dmt source or target config entry.
func (e engine) endpoint(db string) string {
	common := fmt.Sprintf(`type: %s, host: %s, port: %d, user: "%s", password: "${env:%s}", database: %s`,
		e.name, e.host, e.port, e.user, e.passwordEnv(), db)
	switch e.name {
	case "postgres":
		return "{" + common + ", schema: public, ssl_mode: disable}"
	case "mssql":
		return "{" + common + ", schema: dbo, encrypt: false, trust_server_cert: true}"
	case "mysql":
		return "{" + common + ", ssl_mode: disable}"
	case "clickhouse":
		return "{" + common + ", schema: " + db + ", ssl_mode: disable}"
	}
	return "{" + common + "}"
}
