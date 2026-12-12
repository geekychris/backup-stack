# Off-site encrypted backups to pi-sf (BACKS-2)

Every other copy lives in Belmont. This adds one in San Felipe: a nightly,
encrypted, deduplicated copy of the `lab-backups` bucket on **pi-sf**
(Raspberry Pi 5, 2 TB NVMe, its own internet exit).

## What is copied

The whole `lab-backups` bucket on wopr's MinIO (the `primary` sink): database
dumps, Kubernetes manifests (Secrets age-encrypted or excluded, per BACKS-1),
and the cloud-stack-config mirror. Include/exclude rules on the job (`filters`)
narrow that if needed.

Everything is encrypted **on spark, before it leaves Belmont**, by
[restic](https://restic.net) (AES-256 + Poly1305). pi-sf only ever stores
ciphertext, so losing or compromising pi-sf does not expose the data. restic
also deduplicates and compresses, so a nightly run uploads only what changed.

## How it works

A restic destination is a new kind of sync job, `s3 -> restic`; it shows up in
the same list, history, API, CLI and UI as the other sync jobs.

1. Reach the repository (fails fast on a wrong password or unreachable host; a
   *missing* repository is initialised, a wrong password never is).
2. Mirror the bucket into a persistent staging volume (`/staging/<job id>`),
   fetching only new or changed objects (size and LastModified) and removing
   ones deleted from the bucket. Refuses to run on an **empty bucket**
   (`allowEmpty` overrides) and when the staging volume lacks free space.
3. `restic backup` the staging directory over SFTP.
4. `restic forget` with the retention policy.
5. Once a week (first run, then every 7 days): `forget --prune` and
   `restic check --read-data-subset=5%`. Such a run is recorded with method
   `restic+maintenance` in the run history. A failed check fails the run.

Why a staging mirror and not a straight stream: restic needs real files to
make snapshots you can restore by key, and re-downloading the whole bucket
every night would waste the link.

### Schedule

Set the job's cron `schedule` (e.g. `0 2 * * *`, 02:00 server time). The
scheduler and the "Run now" button behave as for other sync jobs. Weekly
maintenance needs no separate schedule.

### Retention

Per job, in `destConfig`: `keepDaily` 14, `keepWeekly` 8, `keepMonthly` 12 (the
defaults). Note restic also always keeps the oldest snapshot of the oldest
kept week/month. Prune (which frees disk) happens in the weekly maintenance
run, not nightly, because pruning over a slow link is expensive.
Note the weekly check is a **sample** (5% of pack data), so a given corrupt
pack is found only with some probability in any one week; over several weeks
the whole repository is covered statistically. A deeper check — `restic check --read-data` reads everything — is a manual
job (see below), not scheduled.

### Bandwidth and progress

While the repository has no snapshots (the first full copy) uploads are
limited to `firstRunLimitKiBps` (default **2048 KiB/s**); later runs use
`limitUploadKiBps` (default unlimited). Live progress (percent, bytes, files)
appears on the job in the UI (progress bar) and as `progress` in
`GET /v1/sync-jobs[/{id}]` while a run is in flight.

### Failures

A failed run is in the job's history (`lastRunState`/`lastRunError`, red badge
in the UI) like any job, and a redacted `off-site copy failed` line goes to
the log. backup-stack has no push-alert channel; watch the job in the UI, or
poll `GET /v1/sync-jobs`.

## Security model

- Repository password: only in the Kubernetes Secret `backup/backup-stack-offsite`
  (key `password`), mounted as a file; restic reads it with `--password-file`.
  Never in argv, environment, the database, API responses, or logs. A job
  config that carries a password, key path or `insecureSkipHostKeyCheck` is
  **rejected**. cloud-stack-config `SECRETS.md` records only the *location*
  (see the line at the end).
- SSH: its own key (`id_ed25519` in the same Secret, **not** the lab ssh key),
  host key pinned in the Secret's `known_hosts` with `StrictHostKeyChecking=yes`.
- pi-sf account `backup-offsite`: key-only, no password, `nologin` shell, no
  sudo, `restrict,command="internal-sftp"` in a root-owned authorized_keys, and
  an sshd `ChrootDirectory` so it sees only its repository directory. It cannot
  get a shell, forward ports, or read anything else on pi-sf.
- Anything printed is passed through a redactor (password, key bytes, secret
  file paths) and truncated.

## Setup (all person-approved; see the list at the end)

### 1. Make the secrets (on a trusted machine, nothing committed)

```sh
umask 077; d=$(mktemp -d); cd "$d"
head -c 32 /dev/urandom | base64 > password                  # the repository password
ssh-keygen -t ed25519 -N '' -C backup-stack-offsite -f id_ed25519
```

Keep a copy of `password` somewhere other than Belmont (a password manager):
**without it the off-site copy is unreadable**, which is the point.

### 2. Onboard pi-sf (a person, with sudo, on pi-sf)

```sh
sudo scripts/onboard-pi-sf.sh --pubkey-file id_ed25519.pub        # --dry-run first
```

It checks free disk (default ≥ 100 GiB), creates the account and
`/srv/backup-offsite/repo`, installs the restricted key, adds the sshd drop-in
(`sshd -t` before reload, rolled back on error) and prints pi-sf's host key.
Verify the fingerprint out of band, then build `known_hosts`:

```
[pi-sf-address]:22 ssh-ed25519 AAAA...
```

### 3. Create the Secret and deploy (a person)

```sh
kubectl -n backup create secret generic backup-stack-offsite \
  --from-file=password --from-file=id_ed25519 --from-file=known_hosts
scripts/deploy-spark.sh        # image with restic, staging PVC, env, mounts
shred -u password id_ed25519 ; rm -rf "$d"   # after storing the password safely
```

### 4. Create the job

```sh
curl -s -H "Authorization: Bearer $TOKEN" -X POST http://spark.local:30922/v1/sync-jobs -d '{
  "name": "offsite-pi-sf",
  "sourceConfig": {"type": "s3", "sink": "primary"},
  "destConfig":   {"type": "restic", "addr": "pi-sf-address:22", "user": "backup-offsite", "path": "/repo"},
  "schedule": "0 2 * * *", "enabled": true }'
```

(or in the UI: Add sync job → destination "An encrypted off-site repository").
`path` is `/repo` because the account is chrooted to `/srv/backup-offsite`.
Run it once by hand and watch the progress bar; expect hours for the first copy
at the default 2 MiB/s cap (raise `firstRunLimitKiBps` if the link allows).

Staging needs room for the whole bucket: the PVC is 20 Gi — size it to your
bucket plus headroom before the first run (a run fails with a clear message
if it does not fit).

## Restore

You need three things: the password, the off-site SSH key, pi-sf's host key.

### One object, from the running service

```sh
kubectl -n backup exec deploy/backup-stack -- backup-stack offsite snapshots --job <job id>
kubectl -n backup exec deploy/backup-stack -- backup-stack offsite restore --job <job id> \
    --include db/app.sql.gz --target /staging/restore-1          # latest; add --snapshot <id>
```

`--target` must be empty or missing (restore never overwrites). `--include` is
the object key in the bucket, repeatable; without it everything restores.

### From any machine (Belmont lost)

With only restic, the password and key — no backup-stack, no database:

```sh
export RESTIC_PASSWORD_FILE=password
restic -r sftp:backup-offsite@pi-sf-address:/repo \
  -o sftp.command="ssh -i id_ed25519 -o IdentitiesOnly=yes -o UserKnownHostsFile=known_hosts backup-offsite@pi-sf-address -s sftp" \
  snapshots
# then: restore latest --target ./out   (or SNAPSHOT:/staging/<job id> to start at the bucket root)
```

The same works through backup-stack's CLI anywhere it can run:
`backup-stack offsite restore --addr pi-sf-address:22 --user backup-offsite --path /repo --target ./out`
with `BACKUP_STACK_RESTIC` and `BACKUP_STACK_OFFSITE_{PASSWORD_FILE,KEY,KNOWN_HOSTS}` pointing at your files.

### Restore drill (do this after setup, then quarterly)

Restores one database dump into a **scratch** database and checks it has tables:

```sh
PGHOST=... PGUSER=... scripts/offsite-restore-drill.sh \
   --object <key of a dump in lab-backups> --scratch-db scratch_drill_$(date +%Y%m) --job <job id>
```

The script refuses any database name not starting `scratch_`, never touches an
existing database, and drops the scratch database afterwards (`--keep` to
inspect it). Record the date and result in the lab notes. Run it where
`backup-stack` can reach pi-sf (the pod or a laptop with the three files).

### Deeper verification (manual)

```sh
restic ... check --read-data     # reads all data over the link; schedule it for a quiet weekend
```

## Rotate the repository password

restic repositories hold several password "keys"; add the new one before
removing the old so the nightly job never sees a gap.

```sh
# 1. on a machine with the old password file (restic command as in "From any machine"):
restic ... key add                    # prompts for the NEW password; note its key id
# 2. update the Secret with the new password (job reads the file each run):
kubectl -n backup create secret generic backup-stack-offsite --dry-run=client -o yaml \
   --from-file=password=<new> --from-file=id_ed25519 --from-file=known_hosts | kubectl apply -f -
#    wait ~1 min for the mount to refresh, then run the job once (must succeed)
# 3. remove the old key (authenticate with the NEW password):
restic ... key list ; restic ... key remove <old key id>
# 4. update the copy in your password manager.
```

Note: changing the password does not re-encrypt data (the repository master
key is unchanged). If the *old password may have been exposed to someone who
could also read pi-sf's disk*, start a fresh repository (`path` + new password)
and delete the old one after the first copy completes.

To rotate the SSH key instead: new key pair, re-run
`onboard-pi-sf.sh --pubkey-file new.pub` (it rewrites the authorized key),
update the Secret.

## Operations notes

- Stale locks from a killed pod are cleared (`restic unlock`) before each run.
- `restic` missing from the image or the Secret not mounted fails only restic
  jobs, with a message saying which setting is absent.
- Rolling back to a build without this feature fails only the restic job (its
  endpoint type is unknown); there is no schema change.
- Tests: the restic-backed tests (incremental, retention, weekly check,
  restore, wrong password, secret leakage) **skip** under plain `go test ./...`
  when `restic` is not on PATH (the skip is listed with `-v`). Run
  `make test-offsite` (set `RESTIC=/path` if needed) to make a missing binary a
  failure (`BACKUP_TEST_REQUIRE_RESTIC=1`). `.github/workflows/ci.yml` installs
  the pinned restic (sha256-checked) and runs that target.

## Person-approved steps (nothing here is done by this change)

Note: the staging volume (PVC `backup-stack-offsite-staging`) is a required
volume of the Deployment, so the pod stays Pending until it binds, even if no
off-site job is configured. Check the storage class first.

1. Review and merge the change (it gets an independent security review).
2. Generate the repository password and SSH key pair (above); store the password
   off Belmont.
3. On pi-sf, run `sudo scripts/onboard-pi-sf.sh --pubkey-file id_ed25519.pub`
   (try `--dry-run` first); confirm the host key fingerprint out of band.
4. Create the Secret `backup/backup-stack-offsite`.
5. Build/push the image and deploy: `scripts/deploy-spark.sh` (applies the
   staging PVC — check its size against the bucket).
6. Create the `offsite-pi-sf` job and run it once by hand; watch progress.
7. Run the restore drill and record the result.
8. Add the pointer line to cloud-stack-config `SECRETS.md`:

   ```
   backup-stack off-site: restic repository password + SSH key (backup-offsite@pi-sf) + known_hosts — k8s Secret backup/backup-stack-offsite on spark (copy of the password in <password manager>); repo sftp://backup-offsite@pi-sf:/repo. Rotate: docs/offsite-backups.md in backup-stack.
   ```
