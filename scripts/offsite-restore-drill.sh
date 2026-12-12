#!/usr/bin/env bash
# Restore drill: pull ONE database dump from the off-site copy and load it
# into a SCRATCH database, to prove the copy is restorable.
#
#   offsite-restore-drill.sh --object <key in lab-backups> --scratch-db scratch_drill_2026_12 \
#       [--job <sync-job-id> | --addr pi-sf:22 --user backup-offsite --path /repo] [--keep]
#
# Needs backup-stack (with BACKUP_STACK_RESTIC and BACKUP_STACK_OFFSITE_* set
# as in docs/offsite-backups.md) and the PostgreSQL client tools; the
# database server comes from the standard PG* environment (PGHOST, PGUSER,
# PGPASSWORD or ~/.pgpass) — nothing secret is read or stored by this script.
#
# Safety: the database name MUST start with scratch_; an existing database is
# never touched; only the database this run created is dropped (unless --keep).
set -euo pipefail

OBJECT='' SCRATCH='' JOB='' ADDR='' RUSER='' RPATH='' KEEP=0 BIN=${BACKUP_STACK_BIN:-backup-stack}
die() { echo "restore-drill: $*" >&2; exit 1; }
while [ $# -gt 0 ]; do
  case "$1" in
    --object) OBJECT=${2:?}; shift 2 ;;
    --scratch-db) SCRATCH=${2:?}; shift 2 ;;
    --job) JOB=${2:?}; shift 2 ;;
    --addr) ADDR=${2:?}; shift 2 ;;
    --user) RUSER=${2:?}; shift 2 ;;
    --path) RPATH=${2:?}; shift 2 ;;
    --keep) KEEP=1; shift ;;
    -h|--help) sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
done

[[ $SCRATCH =~ ^scratch_[a-z0-9_]{1,50}$ ]] || die "--scratch-db must match ^scratch_[a-z0-9_]+\$ (refusing to touch '$SCRATCH')"
[ -n "$OBJECT" ] || die "--object is required"
case $OBJECT in /*|*..*) die "--object must be a relative key without .." ;; esac
if [ -z "$JOB" ] && { [ -z "$ADDR" ] || [ -z "$RUSER" ] || [ -z "$RPATH" ]; }; then
  die "give --job, or --addr, --user and --path"
fi
command -v "$BIN" >/dev/null || die "$BIN not found (set BACKUP_STACK_BIN)"
for t in psql createdb dropdb; do command -v "$t" >/dev/null || die "$t not found"; done

if psql -X -tAc "select 1 from pg_database where datname='$SCRATCH'" postgres | grep -q 1; then
  die "database $SCRATCH already exists; pick a new scratch name (this script never overwrites)"
fi

WORK=$(mktemp -d)
CREATED=0
# shellcheck disable=SC2329 # invoked by the EXIT trap
cleanup() {
  rm -rf "$WORK"
  if [ "$CREATED" = 1 ] && [ "$KEEP" = 0 ]; then dropdb --if-exists "$SCRATCH" && echo "dropped $SCRATCH"; fi
}
trap cleanup EXIT

target=(--job "$JOB")
[ -z "$JOB" ] && target=(--addr "$ADDR" --user "$RUSER" --path "$RPATH")
echo "restoring $OBJECT from the off-site copy (latest snapshot) ..."
"$BIN" offsite restore "${target[@]}" --include "$OBJECT" --target "$WORK/out" >/dev/null
FILE="$WORK/out/$OBJECT"
[ -f "$FILE" ] || die "$OBJECT was not in the latest snapshot"
echo "restored $(wc -c <"$FILE") bytes"

createdb "$SCRATCH"; CREATED=1
case $OBJECT in
  *.sql.gz) gunzip -c "$FILE" | psql -X -q -v ON_ERROR_STOP=1 -d "$SCRATCH" >/dev/null ;;
  *.sql)    psql -X -q -v ON_ERROR_STOP=1 -d "$SCRATCH" -f "$FILE" >/dev/null ;;
  *.dump|*.pgdump|*.custom) pg_restore --no-owner --exit-on-error -d "$SCRATCH" "$FILE" ;;
  *) die "do not know how to load $OBJECT (expected .sql, .sql.gz or .dump)" ;;
esac
tables=$(psql -X -tAc "select count(*) from information_schema.tables where table_schema not in ('pg_catalog','information_schema')" "$SCRATCH")
[ "$tables" -gt 0 ] || die "restored into $SCRATCH but it has no tables"
echo "OK: $OBJECT restored into $SCRATCH ($tables tables)"
[ "$KEEP" = 1 ] && echo "kept $SCRATCH; drop it with: dropdb $SCRATCH"
exit 0
