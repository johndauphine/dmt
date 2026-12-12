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

# Exercise existing target types as well as targets generated by DMT.
fixture_config() {
    printf 'source: %s\ntarget: %s\nmigration:\n  data_dir: "%s"\n  runtime_tuning: false\n  sample_validation: true\n  target_mode: %s\n' \
        "$(endpoint "$1" "$2")" "$(endpoint "$3" "$4")" "$work_dir/state-$4" "$5" \
        > "$work_dir/review.yaml"
}
expect_sample_difference() {
    local status=0
    "$dmt_bin" --config "$work_dir/review.yaml" validate > "$work_dir/validate.log" 2>&1 || status=$?
    if [[ "$status" != 3 ]] || ! grep -Eq 'FAIL items +sample_row.*1 value-mismatch' "$work_dir/validate.log"; then
        cat "$work_dir/validate.log"; return 1
    fi
}

review_my="${prefix}_review_my"
review_pg="${prefix}_review_pg"
review_ch="${prefix}_review_ch"
review_fixed="${prefix}_review_fixed"
new_db my "$review_my"
new_db pg "$review_pg"
new_db ch "$review_ch"
new_db ch "$review_fixed"
my "$review_my" -e "CREATE TABLE items(id INT PRIMARY KEY, flag BOOLEAN, ordinary SMALLINT);
    INSERT INTO items VALUES (1,TRUE,7),(2,FALSE,2),(3,2,8)"
pg "$review_pg" 'CREATE TABLE items(id INT PRIMARY KEY, flag SMALLINT, ordinary SMALLINT);
    INSERT INTO items VALUES(1,0,0)'
fixture_config my "$review_my" pg "$review_pg" upsert
"$dmt_bin" --config "$work_dir/review.yaml" run > "$work_dir/review.log" 2>&1 || { cat "$work_dir/review.log"; exit 1; }
[[ $(pg "$review_pg" "SELECT string_agg(flag || ':' || ordinary, ',' ORDER BY id) FROM items") == '1:7,0:2,2:8' ]]
pg "$review_pg" 'UPDATE items SET flag=0 WHERE id=1'
expect_sample_difference
printf 'MySQL -> existing PostgreSQL SMALLINT: flags and ordinary integers verified\n'

my "$review_my" -e "DROP TABLE items; CREATE TABLE items(id INT PRIMARY KEY, label CHAR(4), payload JSON);
    INSERT INTO items VALUES(1,'a',JSON_OBJECT('n',7)),(2,_utf8mb4'猫猫猫猫',JSON_OBJECT('n',8))"
fixture_config my "$review_my" ch "$review_ch" drop_recreate
"$dmt_bin" --config "$work_dir/review.yaml" run > "$work_dir/review.log" 2>&1 || { cat "$work_dir/review.log"; exit 1; }
[[ $(ch "SELECT count() FROM $review_ch.items WHERE (id=1 AND label='a' AND JSONExtractInt(payload,'n')=7) OR (id=2 AND label='猫猫猫猫' AND JSONExtractInt(payload,'n')=8)") == 2 ]]
my "$review_my" -e 'DELETE FROM items WHERE id=2'
ch "CREATE TABLE $review_fixed.items(id Int32, label FixedString(4), payload String) ENGINE=MergeTree ORDER BY id"
ch "INSERT INTO $review_fixed.items VALUES(1,'a','{\"n\": 7}')"
fixture_config my "$review_my" ch "$review_fixed" drop_recreate
"$dmt_bin" --config "$work_dir/review.yaml" validate > "$work_dir/review.log" 2>&1 || { cat "$work_dir/review.log"; exit 1; }
[[ $(ch "SELECT hex(label) FROM $review_fixed.items") == 61000000 ]]
ch "ALTER TABLE $review_fixed.items UPDATE label='b' WHERE id=1 SETTINGS mutations_sync=2"
expect_sample_difference
printf 'MySQL -> ClickHouse: Unicode CHAR, JSON, and existing FixedString padding verified\n'

review_wide="${prefix}_review_wide"
review_keep="${prefix}_review_keep"
new_db ch "$review_wide"
new_db my "$review_keep"
my "$review_keep" -e 'CREATE TABLE items(id INT PRIMARY KEY, sentinel INT); INSERT INTO items VALUES(1,42)'
for shape in 'Decimal(38,31)' 'Decimal(76,35)'; do
    ch "CREATE TABLE $review_wide.items(id Int32, amount $shape) ENGINE=MergeTree ORDER BY id"
    fixture_config ch "$review_wide" my "$review_keep" drop_recreate
    if "$dmt_bin" --config "$work_dir/review.yaml" run --confirm-backup > "$work_dir/review.log" 2>&1 ||
        ! grep -q 'cannot be represented losslessly in MySQL DECIMAL' "$work_dir/review.log"; then
        cat "$work_dir/review.log"; exit 1
    fi
    [[ $(my "$review_keep" -e 'SELECT sentinel FROM items WHERE id=1') == 42 ]]
    ch "DROP TABLE $review_wide.items SYNC"
done
printf 'Unrepresentable ClickHouse decimals rejected before changing MySQL target\n'


review_keys="${prefix}_review_keys"
review_int="${prefix}_review_int"
review_bool="${prefix}_review_bool"
new_db my "$review_keys"
new_db pg "$review_int"
new_db pg "$review_bool"
my "$review_keys" -e "CREATE TABLE single_key(flag BOOLEAN PRIMARY KEY, value INT);
    INSERT INTO single_key VALUES (FALSE,10),(TRUE,11);
    CREATE TABLE compound_key(flag BOOLEAN, id INT, value INT, PRIMARY KEY(flag,id));
    INSERT INTO compound_key VALUES (TRUE,7,12),(FALSE,7,13)"
pg "$review_int" 'CREATE TABLE single_key(flag SMALLINT PRIMARY KEY, value INT);
    CREATE TABLE compound_key(flag SMALLINT, id INT, value INT, PRIMARY KEY(flag,id))'
fixture_config my "$review_keys" pg "$review_int" upsert
"$dmt_bin" --config "$work_dir/review.yaml" run > "$work_dir/review.log" 2>&1 || { cat "$work_dir/review.log"; exit 1; }
[[ $(pg "$review_int" "SELECT string_agg(flag || ':' || value, ',' ORDER BY flag) FROM single_key") == '0:10,1:11' ]]
[[ $(pg "$review_int" "SELECT string_agg(flag || ':' || id || ':' || value, ',' ORDER BY flag) FROM compound_key") == '0:7:13,1:7:12' ]]
fixture_config my "$review_keys" pg "$review_bool" drop_recreate
"$dmt_bin" --config "$work_dir/review.yaml" run > "$work_dir/review.log" 2>&1 || { cat "$work_dir/review.log"; exit 1; }
[[ $(pg "$review_bool" 'SELECT count(*) FROM compound_key WHERE flag AND id=7 AND value=12') == 1 ]]
pg "$review_bool" 'UPDATE compound_key SET value=99 WHERE flag AND id=7'
status=0
"$dmt_bin" --config "$work_dir/review.yaml" validate > "$work_dir/validate.log" 2>&1 || status=$?
if [[ "$status" != 3 ]] || ! grep -Eq 'FAIL compound_key +sample_row.*1 value-mismatch' "$work_dir/validate.log"; then
    cat "$work_dir/validate.log"; exit 1
fi
printf 'MySQL boolean primary keys sampled on generated PostgreSQL BOOLEAN and existing SMALLINT targets\n'

evolve_ch="${prefix}_evolve_ch"
evolve_my="${prefix}_evolve_my"
new_db ch "$evolve_ch"
new_db my "$evolve_my"
ch "CREATE TABLE $evolve_ch.items(id Int32, amount Decimal(20,4)) ENGINE=MergeTree ORDER BY id"
ch "INSERT INTO $evolve_ch.items VALUES (1,9007199254740993.1250)"
fixture_config ch "$evolve_ch" my "$evolve_my" drop_recreate
printf '  schema_contract: {data_type: evolve}\n' >> "$work_dir/review.yaml"
evolve_run() {
    "$dmt_bin" --config "$work_dir/review.yaml" run > "$work_dir/review.log" 2>&1 || { cat "$work_dir/review.log"; exit 1; }
}
evolve_run
fixture_config ch "$evolve_ch" my "$evolve_my" upsert
printf '  schema_contract: {data_type: evolve}\n' >> "$work_dir/review.yaml"
ch "ALTER TABLE $evolve_ch.items MODIFY COLUMN amount Decimal(24,6) SETTINGS mutations_sync=2"
ch "INSERT INTO $evolve_ch.items VALUES (2,9007199254740993.125001)"
evolve_run
[[ $(my "$evolve_my" -e "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA='$evolve_my' AND TABLE_NAME='items' AND COLUMN_NAME='amount'") == 'decimal(24,6)' ]]
ch "ALTER TABLE $evolve_ch.items MODIFY COLUMN amount Nullable(Decimal(24,6)) SETTINGS mutations_sync=2"
ch "INSERT INTO $evolve_ch.items VALUES (3,NULL)"
evolve_run
[[ $(my "$evolve_my" -e 'SELECT COUNT(*) FROM items WHERE (id=2 AND amount=9007199254740993.125001) OR (id=3 AND amount IS NULL)') == 2 ]]
ch "ALTER TABLE $evolve_ch.items MODIFY COLUMN amount Nullable(Decimal(24,7)) SETTINGS mutations_sync=2"
if "$dmt_bin" --config "$work_dir/review.yaml" run > "$work_dir/review.log" 2>&1 ||
    ! grep -q 'type_changed_lossy' "$work_dir/review.log"; then
    cat "$work_dir/review.log"; exit 1
fi
[[ $(my "$evolve_my" -e "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA='$evolve_my' AND TABLE_NAME='items' AND COLUMN_NAME='amount'") == 'decimal(24,6)' ]]
printf 'ClickHouse -> MySQL: DMT evolved widening and nullability, and blocked a lossy shape change\n'
