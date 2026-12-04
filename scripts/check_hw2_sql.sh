#!/usr/bin/env bash
# Проверка проектной схемы в новой временной БД, без сокетов/демона.
set -euo pipefail
project_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
pgdir=$(mktemp -d /tmp/hw2-postgres-check.XXXXXX)
initdb -D "$pgdir/data" -A trust --no-locale >/dev/null
postgres --single -j -D "$pgdir/data" postgres < "$project_dir/db/postgres.sql" > "$pgdir/validation.log" 2>&1
if grep -E 'ERROR|FATAL|PANIC' "$pgdir/validation.log"; then exit 1; fi
printf "SELECT count(*) FROM information_schema.tables WHERE table_schema='public';\n\n" |
  postgres --single -j -D "$pgdir/data" postgres > "$pgdir/count.log" 2>&1
if ! grep -q 'count = "20"' "$pgdir/count.log"; then cat "$pgdir/count.log"; exit 1; fi
printf 'SQL OK: 20 таблиц и PREPARE; журнал %s/validation.log\n' "$pgdir"
