#!/bin/bash
# One backup of FetchM on the second disk: genome database, site database, saved labels and start files.
# The previous backup is removed only after the new one has been checked. Restore: see README.txt beside the backup.
set -euo pipefail; umask 077
P=$HOME/Work/FetchM_WEB/fetchm_webapp; R=/mnt/storage/fetchm_backup; N=$R/new; C=$R/current
S=$P/data/backup_status.json   # shown to administrators on the site
status() { python3 - "$S" "$@" <<'PY'
import json,os,sys,datetime
p,kind,*rest=sys.argv[1:]; d=json.load(open(p)) if os.path.exists(p) else {}; now=datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds')
d.update({'finished_at':now,'size':rest[0],'failed_at':None} if kind=='done' else {'failed_at':now})
json.dump(d,open(p+'.tmp','w')); os.replace(p+'.tmp',p); os.chmod(p,0o644)
PY
}
trap 'status failed; rm -rf $HOME/fetchm_ops/work; echo "FAILED $(date "+%F %T")"' ERR
mkdir -p "$R"; exec 9>"$R/.lock"; flock -n 9 || { echo "a backup is already running"; exit 1; }
mountpoint -q /mnt/storage || { echo "second disk is not there"; false; }
[ "$(df --output=avail -BG /mnt/storage | tail -1 | tr -dc 0-9)" -gt 90 ] || { echo "less than 90 GB free on the second disk"; false; }
rm -rf "$N"; mkdir -p "$N"; echo "start $(date '+%F %T')"
val() { sed -n "s/^$1=//p" "$P/.env" | tail -1 | tr -d "\"'"; }
export PGPASSWORD="$(val FETCHM_WEBAPP_DATASET_DB_PASSWORD)"
pg() { docker run --rm --network fetchm_webapp_default --user "$(id -u):$(id -g)" -e PGPASSWORD -v "$R":/b postgres:16-alpine "$@"; }
sql() { pg psql -h fetchm-dataset-db -U fetchm_dataset -d fetchm_dataset -At -c "$1"; }
sql "select 'assembly_master',count(*) from assembly_master union all select 'assembly_standardization',count(*) from assembly_standardization union all select 'bacterial_inventory_membership',count(*) from bacterial_inventory_membership union all select 'assembly_taxonomy_lineage',count(*) from assembly_taxonomy_lineage order by 1" > "$N/row_counts.txt"
pg pg_dump -h fetchm-dataset-db -U fetchm_dataset -d fetchm_dataset -Fd -j 6 -Z 1 --lock-wait-timeout=120s -f /b/new/genomes
echo "genome database written $(date +%T)"
W=$HOME/fetchm_ops/work; rm -rf "$W"; mkdir -p "$W"   # checked on the fast disk, then packed onto the second disk
python3 - "$P/data/fetchm_webapp.db" "$W/site.db" <<'PY'
import sqlite3,sys
a=sqlite3.connect(f'file:{sys.argv[1]}?mode=ro',uri=True,timeout=120); b=sqlite3.connect(sys.argv[2]); a.backup(b,pages=200000,sleep=0.01)
assert b.execute('pragma quick_check').fetchone()[0]=='ok'
t=[r[0] for r in b.execute("select name from sqlite_master where type='table' and name not like 'sqlite_%'")]
open(sys.argv[2].replace('site.db','site_row_counts.txt'),'w').write(''.join(f"{n}|{b.execute(f'select count(*) from {n}').fetchone()[0]}\n" for n in sorted(t)))
b.execute('pragma journal_mode=delete'); b.close()
PY
mv "$W/site_row_counts.txt" "$N/"; zstd -q -T8 -3 "$W/site.db" -o "$N/site.db.zst"; [ "$(zstd -dc "$N/site.db.zst" | sha256sum)" = "$(sha256sum < "$W/site.db")" ]; rm -rf "$W"; echo "site database written $(date +%T)"
cp -a "$P/data/label_archives" "$N/labels"; mkdir "$N/start"; cp -a "$HOME"/Work/dulab206/fetchm-*.yml "$HOME"/Work/dulab206/FetchM_WEB-biweekly-worker/fetchm_webapp/docker-compose.yml "$N/start/"; sed -E 's/^([A-Z0-9_]*(SECRET|PASSWORD|KEY|KEYS|URL))=.*/\1=/' "$P/.env" > "$N/start/env-without-secrets.txt"
pg pg_restore -l /b/new/genomes | grep -c "TABLE DATA" > "$N/tables_in_dump.txt"; [ "$(cat "$N/tables_in_dump.txt")" -ge 10 ]; grep -q '^assembly_standardization|[1-9][0-9]\{6\}' "$N/row_counts.txt"
[ "$(find "$N/genomes" -name '*.dat.gz' -print0 | xargs -0 -P 6 -n 1 sh -c 'gzip -t "$0" || echo bad' | wc -l)" = 0 ]
cat > "$N/README.txt" <<TXT
FetchM backup of $(date '+%F %H:%M').
genomes/      genome database: createdb, then pg_restore -j 6 -d fetchm_dataset genomes
site.db.zst   site database (accounts, jobs, settings): zstd -d site.db.zst, then use it as data/fetchm_webapp.db
labels/       saved copies of earlier labels
start/        start files; passwords and keys are left out
Not included: users' sequence files (kept 7 days), prepared reports and program images (both can be made again).
TXT
rm -rf "$R/old"; [ -d "$C" ] && mv "$C" "$R/old"; mv "$N" "$C"; rm -rf "$R/old"; status done "$(du -sh "$C" | cut -f1)"; echo "done $(date '+%F %T') $(du -sh "$C" | cut -f1)"
