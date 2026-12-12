#!/usr/bin/env bash
# Onboard pi-sf (or any Debian-family host) as the lab's off-site backup
# target: a key-only SFTP account, chrooted to the repository directory, with
# no shell and no sudo.
#
# A person runs this ON pi-sf with sudo. backup-stack never runs it.
#
#   sudo ./onboard-pi-sf.sh --pubkey-file backup-offsite.pub
#   ./onboard-pi-sf.sh --pubkey-file backup-offsite.pub --dry-run   # no changes, any user
#
# What it does (idempotent; safe to re-run):
#   1. checks free disk space under the base directory
#   2. creates the system account (no password, nologin shell, no sudo)
#   3. creates BASE (root-owned, as ChrootDirectory requires) and BASE/repo
#   4. installs the public key as `restrict,command="internal-sftp" <key>` in a
#      root-owned authorized_keys file the account cannot edit
#   5. adds an sshd drop-in: ChrootDirectory + ForceCommand internal-sftp,
#      no passwords, no forwarding, no tty; runs `sshd -t` before reloading and
#      rolls the drop-in back if the check fails
#   6. prints the host key fingerprint and the known_hosts line to put in the
#      backup-stack-offsite Secret
set -euo pipefail

USER_NAME=backup-offsite
BASE=/srv/backup-offsite
REPO_DIR=repo
MIN_FREE_GB=100
PUBKEY_FILE=
PUBKEY=
DRY_RUN=0

usage() { sed -n '2,24p' "$0" | sed 's/^# \{0,1\}//'; exit "${1:-0}"; }

while [ $# -gt 0 ]; do
  case "$1" in
    --pubkey-file) PUBKEY_FILE=${2:?}; shift 2 ;;
    --pubkey) PUBKEY=${2:?}; shift 2 ;;
    --user) USER_NAME=${2:?}; shift 2 ;;
    --base) BASE=${2:?}; shift 2 ;;
    --repo-dir) REPO_DIR=${2:?}; shift 2 ;;
    --min-free-gb) MIN_FREE_GB=${2:?}; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage 0 ;;
    *) echo "unknown argument: $1" >&2; usage 2 ;;
  esac
done

die() { echo "onboard-pi-sf: $*" >&2; exit 1; }
say() { echo "onboard-pi-sf: $*"; }

# act DESCRIPTION CMD...: run CMD, or only say what would run with --dry-run.
act() {
  local desc=$1; shift
  if [ "$DRY_RUN" = 1 ]; then say "[dry-run] would: $desc"; else say "$desc"; "$@"; fi
}

[[ $USER_NAME =~ ^[a-z_][a-z0-9_-]{0,31}$ ]] || die "bad --user"
[[ $BASE =~ ^/[A-Za-z0-9._/-]+$ && $BASE != / ]] || die "bad --base (absolute path, plain characters)"
[[ $REPO_DIR =~ ^[A-Za-z0-9._-]+$ ]] || die "bad --repo-dir"
[[ $MIN_FREE_GB =~ ^[0-9]+$ ]] || die "bad --min-free-gb"
if [ "$DRY_RUN" = 0 ] && [ "$(id -u)" -ne 0 ]; then die "run with sudo (or use --dry-run)"; fi

# ---- the public key ----
if [ -n "$PUBKEY_FILE" ]; then
  [ -r "$PUBKEY_FILE" ] || die "cannot read $PUBKEY_FILE"
  PUBKEY=$(cat "$PUBKEY_FILE")
fi
[ -n "$PUBKEY" ] || die "give --pubkey-file or --pubkey (the PUBLIC half of the key in the backup-stack-offsite Secret)"
[ "$(printf '%s\n' "$PUBKEY" | grep -c .)" = 1 ] || die "the public key must be exactly one line"
case $PUBKEY in
  ssh-ed25519\ *|ecdsa-sha2-nistp*\ *|ssh-rsa\ *|sk-ssh-ed25519@openssh.com\ *) ;;
  *) die "that is not a bare public key line (must start with ssh-ed25519, ecdsa-sha2-… or ssh-rsa; options are added by this script)" ;;
esac
case $PUBKEY in *PRIVATE*) die "that looks like a PRIVATE key; pass only the .pub half" ;; esac
# type + base64 + optional comment; drop anything that could smuggle options.
PUBKEY=$(printf '%s' "$PUBKEY" | awk '{print $1" "$2" "$3}' | sed 's/ *$//')

# ---- disk check ----
probe=$BASE
while [ ! -e "$probe" ]; do probe=$(dirname "$probe"); done
free_kb=$(df -Pk "$probe" | awk 'NR==2{print $4}')
free_gb=$((free_kb / 1024 / 1024))
say "free space under $probe: ${free_gb} GiB (want at least ${MIN_FREE_GB} GiB)"
df -h "$probe" | sed 's/^/    /'
if [ "$free_gb" -lt "$MIN_FREE_GB" ]; then
  if [ "$DRY_RUN" = 1 ]; then say "[dry-run] would STOP here: not enough free space"; else die "not enough free space under $probe (override with --min-free-gb)"; fi
fi

# ---- account ----
if id "$USER_NAME" >/dev/null 2>&1; then
  say "account $USER_NAME exists"
else
  act "create system account $USER_NAME (no password, nologin shell)" \
    useradd --system --user-group --home-dir "$BASE" --no-create-home --shell /usr/sbin/nologin "$USER_NAME"
fi
if id "$USER_NAME" >/dev/null 2>&1; then
  # '*' (not '!') so key auth works even with sshd "UsePAM no"; still no password login.
  act "set password field to '*' (key-only)" usermod -p '*' "$USER_NAME"
  groups=$(id -nG "$USER_NAME")
  for g in sudo wheel adm root; do
    case " $groups " in *" $g "*) die "$USER_NAME is in group $g; remove it: gpasswd -d $USER_NAME $g" ;; esac
  done
fi
if [ -d /etc/sudoers.d ] && grep -rqs "^[^#]*\b$USER_NAME\b" /etc/sudoers /etc/sudoers.d 2>/dev/null; then
  die "a sudoers entry mentions $USER_NAME; this account must have no sudo"
fi

# ---- directories (the chroot root must be root-owned and not group/world writable) ----
act "create $BASE (root:root 0755) and $BASE/$REPO_DIR ($USER_NAME 0700)" bash -c "
  install -d -o root -g root -m 0755 '$BASE'
  install -d -o '$USER_NAME' -g '$USER_NAME' -m 0700 '$BASE/$REPO_DIR'"

# ---- authorized key, root-owned ----
AK=/etc/ssh/$USER_NAME.authorized_keys
LINE="restrict,command=\"internal-sftp\" $PUBKEY"
if [ -f "$AK" ] && [ "$(cat "$AK")" = "$LINE" ]; then
  say "$AK is up to date"
else
  act "write $AK (root:root 0644)" bash -c "printf '%s\n' \"\$1\" > '$AK' && chown root:root '$AK' && chmod 0644 '$AK'" _ "$LINE"
fi

# ---- sshd drop-in ----
DROPIN=/etc/ssh/sshd_config.d/50-$USER_NAME.conf
CONF=$(cat <<CONF_EOF
# Managed by onboard-pi-sf.sh: the lab's off-site backup account.
Match User $USER_NAME
    ChrootDirectory $BASE
    ForceCommand internal-sftp
    AuthorizedKeysFile $AK
    PasswordAuthentication no
    KbdInteractiveAuthentication no
    PubkeyAuthentication yes
    AllowTcpForwarding no
    AllowAgentForwarding no
    X11Forwarding no
    PermitTTY no
    PermitTunnel no
CONF_EOF
)
if [ "$DRY_RUN" = 0 ] && ! grep -qsE '^\s*Include\s+/etc/ssh/sshd_config\.d/' /etc/ssh/sshd_config; then
  die "/etc/ssh/sshd_config has no 'Include /etc/ssh/sshd_config.d/*.conf'; add it (at the top) and re-run"
fi
if [ -f "$DROPIN" ] && [ "$(cat "$DROPIN")" = "$CONF" ]; then
  say "$DROPIN is up to date"
elif [ "$DRY_RUN" = 1 ]; then
  say "[dry-run] would write $DROPIN:"; printf '%s\n' "$CONF" | sed 's/^/    /'
  say "[dry-run] would run sshd -t, roll the drop-in back if it fails, then reload sshd"
else
  say "write $DROPIN"
  prev=
  [ -f "$DROPIN" ] && prev=$(cat "$DROPIN")
  printf '%s\n' "$CONF" > "$DROPIN"; chmod 0644 "$DROPIN"
  if ! sshd -t; then
    if [ -n "$prev" ]; then printf '%s\n' "$prev" > "$DROPIN"; else rm -f "$DROPIN"; fi
    die "sshd -t rejected the configuration; the drop-in was rolled back and sshd was not reloaded"
  fi
  if systemctl reload ssh 2>/dev/null || systemctl reload sshd 2>/dev/null; then say "sshd reloaded"; else die "could not reload sshd; do it by hand"; fi
fi

# ---- what to record ----
HK=/etc/ssh/ssh_host_ed25519_key.pub
if [ -r "$HK" ]; then
  say "host key (verify out of band, then put the line below into the Secret's known_hosts):"
  ssh-keygen -lf "$HK" | sed 's/^/    /'
  printf '    <host-or-ip>[:port] %s\n' "$(cut -d' ' -f1,2 "$HK")"
else
  say "no $HK found; show the host key with: ssh-keyscan -t ed25519 <host>"
fi
say "done. Check from Belmont: sftp -i <key> -o IdentitiesOnly=yes $USER_NAME@<host>  (should list '$REPO_DIR' and nothing else; ssh to a shell must be refused)"
