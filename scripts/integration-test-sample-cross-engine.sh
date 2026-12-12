#!/usr/bin/env bash
# Runs against disposable PostgreSQL, MySQL, and ClickHouse services on
# loopback. DMT_BIN selects a built CLI. Override the *_PORT and *_USER
# variables and set PGPASSWORD, MYSQL_PWD, and CLICKHOUSE_PASSWORD as needed.
set -euo pipefail
umask 077

dmt_bin=$(realpath "${DMT_BIN:-./dmt}")
work_dir=$(mktemp -d)
prefix="dmt_sample_$(date +%s)_$$"
pg_port=${PGPORT:-5432}
pg_user=${PGUSER:-postgres}
my_port=${MYSQL_PORT:-3306}
my_user=${MYSQL_USER:-root}
ch_port=${CLICKHOUSE_PORT:-9000}
ch_user=${CLICKHOUSE_USER:-default}
pg() { psql -X -qAt -v ON_ERROR_STOP=1 -h 127.0.0.1 -p "$pg_port" -U "$pg_user" -d "$1" -c "$2"; }
my() { mysql --no-defaults -N -B -h 127.0.0.1 -P "$my_port" -u "$my_user" "$@"; }
ch() {
    local args=(--host 127.0.0.1 --port "$ch_port" --user "$ch_user")
    if [[ -n ${CLICKHOUSE_PASSWORD:-} ]]; then args+=(--password "$CLICKHOUSE_PASSWORD"); fi
    clickhouse-client "${args[@]}" --query "$1"
}

pg_dbs=()
my_dbs=()
ch_dbs=()
cleanup() {
    for db in "${pg_dbs[@]}"; do pg postgres "DROP DATABASE IF EXISTS $db" >/dev/null || true; done
    for db in "${my_dbs[@]}"; do my -e "DROP DATABASE IF EXISTS $db" >/dev/null || true; done
    for db in "${ch_dbs[@]}"; do ch "DROP DATABASE IF EXISTS $db SYNC" >/dev/null || true; done
    rm -r -- "$work_dir"
}
trap cleanup EXIT
new_db() {
    case "$1" in
        pg) pg postgres "CREATE DATABASE $2"; pg_dbs+=("$2") ;;
        my) my -e "CREATE DATABASE $2"; my_dbs+=("$2") ;;
        ch) ch "CREATE DATABASE $2"; ch_dbs+=("$2") ;;
    esac
}

export SAMPLE_PG_PASSWORD="${PGPASSWORD:-}"
export SAMPLE_MY_PASSWORD="${MYSQL_PWD:-}"
export SAMPLE_CH_PASSWORD="${CLICKHOUSE_PASSWORD:-}"
export DMT_SECRETS_FILE="$work_dir/no-secrets.yaml"

endpoint() {
    case "$1" in
        pg) printf '{type: postgres, host: 127.0.0.1, port: %s, user: "%s", database: %s, ssl_mode: disable, password: "${env:SAMPLE_PG_PASSWORD}"}' "$pg_port" "$pg_user" "$2" ;;
        my) printf '{type: mysql, host: 127.0.0.1, port: %s, user: "%s", database: %s, ssl_mode: disable, password: "${env:SAMPLE_MY_PASSWORD}"}' "$my_port" "$my_user" "$2" ;;
        ch) printf '{type: clickhouse, host: 127.0.0.1, port: %s, user: "%s", database: %s, schema: %s, ssl_mode: disable, password: "${env:SAMPLE_CH_PASSWORD}"}' "$ch_port" "$ch_user" "$2" "$2" ;;
    esac
}

for src in pg my ch; do
    source_db="${prefix}_${src}_src"
    new_db "$src" "$source_db"
    case "$src" in
        pg)
            pg "$source_db" "CREATE TABLE items(id integer PRIMARY KEY, amount numeric(20,4), label varchar(16), flag boolean);
                INSERT INTO items VALUES(1,9007199254740993.1250,'same',true)" ;;
        my)
            my "$source_db" -e "CREATE TABLE items(id integer PRIMARY KEY, amount decimal(20,4), label varchar(16), flag boolean);
                INSERT INTO items VALUES(1,9007199254740993.1250,'same',true);
                CREATE TABLE bytes_test(id integer PRIMARY KEY, v VARBINARY(16));
                INSERT INTO bytes_test VALUES(1,NULL),(2,X''),(3,X'0041');" ;;
        ch)
            ch "CREATE TABLE $source_db.items(id Int32, amount Decimal(20,4), label String, flag Bool) ENGINE=MergeTree ORDER BY id"
            ch "INSERT INTO $source_db.items VALUES(1,9007199254740993.1250,'same',true)" ;;
    esac

    for tgt in pg my ch; do
        [[ "$tgt" != "$src" ]] || continue
        target_db="${prefix}_${src}_${tgt}"
        new_db "$tgt" "$target_db"
        config="$work_dir/$src-$tgt.yaml"
        printf 'source: %s\ntarget: %s\nmigration:\n  data_dir: "%s"\n  runtime_tuning: false\n  sample_validation: true\n' \
            "$(endpoint "$src" "$source_db")" "$(endpoint "$tgt" "$target_db")" \
            "$work_dir/state-$src-$tgt" > "$config"
        if [[ "$src-$tgt" == my-ch ]]; then
            printf '  include_tables: [items]\n' >> "$config"
        fi
        if ! "$dmt_bin" --config "$config" run > "$work_dir/run.log" 2>&1; then
            cat "$work_dir/run.log"; exit 1
        fi
        grep -E 'items +sample_row +1 sampled rows; all values match' "$work_dir/run.log"
        case "$tgt" in
            pg)
                [[ $(pg "$target_db" "SELECT count(*) FROM items WHERE amount=9007199254740993.1250 AND label='same' AND flag") == 1 ]]
                if [[ "$src" == my ]]; then
                    [[ $(pg "$target_db" "SELECT count(*) FROM bytes_test WHERE (id=1 AND v IS NULL) OR (id=2 AND octet_length(v)=0) OR (id=3 AND encode(v,'hex')='0041')") == 3 ]]
                    pg "$target_db" "UPDATE bytes_test SET v=NULL WHERE id=2"
                fi
                pg "$target_db" 'UPDATE items SET amount=9007199254740993.1251 WHERE id=1' ;;
            my)
                [[ $(my "$target_db" -e "SELECT count(*) FROM items WHERE amount=9007199254740993.1250 AND label='same' AND flag=1") == 1 ]]
                my "$target_db" -e 'UPDATE items SET amount=9007199254740993.1251 WHERE id=1' ;;
            ch)
                [[ $(ch "SELECT count() FROM $target_db.items WHERE amount=CAST('9007199254740993.1250','Decimal(20,4)') AND label='same' AND flag") == 1 ]]
                ch "ALTER TABLE $target_db.items UPDATE amount=CAST('9007199254740993.1251','Decimal(20,4)') WHERE id=1 SETTINGS mutations_sync=2" ;;
        esac
        # The PostgreSQL check above consumes the binary fixture. Drop it
        # before standalone validation of the MySQL-to-ClickHouse fixture.
        if [[ "$src-$tgt" == my-ch ]]; then
            my "$source_db" -e 'DROP TABLE bytes_test'
        fi
        status=0
        "$dmt_bin" --config "$config" validate > "$work_dir/validate.log" 2>&1 || status=$?
        if [[ "$status" != 3 ]] || ! grep -Eq 'FAIL items +sample_row.*1 value-mismatch' "$work_dir/validate.log"; then
            cat "$work_dir/validate.log"; exit 1
        fi
        if [[ "$src-$tgt" == my-pg ]]; then
            grep -E 'FAIL bytes_test +sample_row.*1 value-mismatch' "$work_dir/validate.log"
        fi
        printf '%s -> %s: exact values verified, changed values rejected\n' "$src" "$tgt"
    done
done
