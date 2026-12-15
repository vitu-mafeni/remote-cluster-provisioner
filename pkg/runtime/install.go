package runtime

import (
	"fmt"
	"regexp"
	"strings"

	"dcn.ssu.ac.kr/infra/pkg/safety"
	sshhelper "dcn.ssu.ac.kr/infra/pkg/ssh"
)

var (
	registryRE   = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?(:[0-9]{1,5})?$`)
	repositoryRE = regexp.MustCompile(`^[a-z0-9]+([._-][a-z0-9]+)*(/[a-z0-9]+([._-][a-z0-9]+)*)*$`)
	versionTagRE = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._+-]{0,127}$`)
	osSuffixRE   = regexp.MustCompile(`-ubuntu[0-9]+$`)
	orasVersion  = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+([.-][A-Za-z0-9.]+)?$`)
)

// Validate checks (after defaults are applied) that every value interpolated
// into install scripts has a strict, injection-free shape. The scripts also
// shell-quote every value, so this is defence in depth that additionally turns
// typos into a clear error instead of a broken pull.
func (c Config) Validate() error {
	switch c.OSVariant {
	case "", OSVariantAuto:
	default:
		return fmt.Errorf("runtime osVariant %q is not supported (use %q or leave empty)", c.OSVariant, OSVariantAuto)
	}
	if c.OSVariant == OSVariantAuto {
		// The default version predates per-OS variants, so it has no -ubuntuNN tag.
		if c.Version == "" {
			return fmt.Errorf("runtime osVariant %q requires an explicit base version (e.g. 1.0.2)", OSVariantAuto)
		}
		if osSuffixRE.MatchString(c.Version) {
			return fmt.Errorf("runtime version %q already has an OS suffix; with osVariant %q give the base version only", c.Version, OSVariantAuto)
		}
	}
	c.ApplyDefaults()
	if !registryRE.MatchString(c.Registry) {
		return fmt.Errorf("runtime registry %q is not a valid registry host[:port]", c.Registry)
	}
	if !repositoryRE.MatchString(c.Repository) {
		return fmt.Errorf("runtime repository %q is not a valid OCI repository name", c.Repository)
	}
	if !versionTagRE.MatchString(c.Version) {
		return fmt.Errorf("runtime version %q is not a valid OCI tag", c.Version)
	}
	if !orasVersion.MatchString(c.OrasVersion) {
		return fmt.Errorf("ORAS version %q is not a valid version", c.OrasVersion)
	}
	return nil
}

// InstallSteps returns an ordered list of shell commands for SSH-based
// provisioners (each executed via sshhelper.Run in its own SSH session).
//
// Security: cfg.Token is embedded (shell-quoted) in the second step's command
// string. SSH exec does not write to bash history, and callers must never
// include a step's command text in errors or logs (see sshhelper.StepError,
// which reports only the step label and scrubbed output).
func InstallSteps(cfg Config) []string {
	cfg.ApplyDefaults()
	if cfg.PreserveHost {
		return []string{
			installOrasCmd(cfg),
			installRuntimeCmd(cfg),
			configureDropInsCmdPreserve(),
			strings.ReplaceAll(CNIPluginsInstallScript(), "--no-same-owner", "--no-same-owner --skip-old-files"),
		}
	}
	return []string{
		installOrasCmd(cfg),
		installRuntimeCmd(cfg),
		configureDropInsCmd(),
		CNIPluginsInstallScript(),
	}
}

// orasInstallSnippet returns bash that installs ORAS (idempotent) with the
// release tarball verified against the release's published sha256 checksums
// file. It fails closed: a missing/mismatching checksum aborts the install.
// Expects ORAS_VER and ARCH to be set. Commands use sudo (a no-op wrapper on
// cloud-init, which runs as root).
const orasInstallSnippet = `INSTALLED=$(oras version 2>/dev/null | awk '/Version:/{print $2}' | head -1 || true)
if [ "$INSTALLED" = "$ORAS_VER" ]; then
  echo "[cnlab-runtime] ORAS $ORAS_VER already installed"
else
  ORAS_TMP=$(mktemp -d)
  ORAS_TARBALL="oras_${ORAS_VER}_linux_${ARCH}.tar.gz"
  ORAS_BASE="https://github.com/oras-project/oras/releases/download/v${ORAS_VER}"
  curl -fsSL "${ORAS_BASE}/${ORAS_TARBALL}" -o "${ORAS_TMP}/${ORAS_TARBALL}"
  curl -fsSL "${ORAS_BASE}/oras_${ORAS_VER}_checksums.txt" -o "${ORAS_TMP}/checksums.txt"
  ( cd "$ORAS_TMP" && grep -F "  ${ORAS_TARBALL}" checksums.txt > expected.sha256 && [ -s expected.sha256 ] && sha256sum -c expected.sha256 ) || {
    echo "[cnlab-runtime] ORAS tarball checksum verification FAILED" >&2
    rm -rf "$ORAS_TMP"
    exit 1
  }
  mkdir -p "${ORAS_TMP}/x"
  tar -xzf "${ORAS_TMP}/${ORAS_TARBALL}" -C "${ORAS_TMP}/x"
  sudo install -m 0755 "${ORAS_TMP}/x/oras" /usr/local/bin/oras
  rm -rf "$ORAS_TMP"
  echo "[cnlab-runtime] ORAS $ORAS_VER installed"
fi
oras version`

// InstallScript returns a single bash block for embedding in a cloud-init
// template. It references $CNLAB_REGISTRY_USER and $CNLAB_REGISTRY_TOKEN
// which must be exported by the caller before this block runs.
func InstallScript(cfg Config) string {
	cfg.ApplyDefaults()
	cnlabInstall := fmt.Sprintf(`
# -----------------------------------------------------------------------------
# cnlab-runtime OCI artifact install
# -----------------------------------------------------------------------------
CNLAB_REF=%[1]s
CNLAB_VERSION=%[2]s
CNLAB_REGISTRY=%[3]s
CNLAB_ORAS_VER=%[4]s
%[6]s
report "Installing cnlab-runtime ${CNLAB_VERSION} via ORAS"
CNLAB_ARCH=$(dpkg --print-architecture 2>/dev/null || uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')
case "$CNLAB_ARCH" in
  amd64|arm64) ;;
  *) echo "[cnlab-runtime] unsupported architecture: $CNLAB_ARCH" >&2; exit 1 ;;
esac

# Install ORAS (idempotent, checksum-verified)
ORAS_VER="$CNLAB_ORAS_VER"
ARCH="$CNLAB_ARCH"
%[5]s
report "ORAS $CNLAB_ORAS_VER ready"

# Idempotency: skip if already at the requested version AND crio binary is present.
# Checking only the version is insufficient: dpkg --remove keeps config files
# (including /etc/cnlab/runtime-release.yaml) but removes binaries, so the
# version check can pass while /usr/local/bin/crio is gone.
CNLAB_HAVE=$(cnlab-runtime version 2>/dev/null | head -1 || true)
if echo "$CNLAB_HAVE" | grep -qF "$CNLAB_VERSION" && command -v crio >/dev/null 2>&1; then
  report "cnlab-runtime $CNLAB_VERSION already installed, skipping"
else
  # cloud-init runs without a user environment; oras needs $HOME for its config store.
  export HOME="${HOME:-/root}"
  # Registry credentials live only in a private (0700) temp directory that is
  # removed on every exit path (success, failure, signal) so the token never
  # lingers in ~/.docker/config.json. The auth FILE is a path inside it that
  # does not exist yet: oras creates it on login, and would reject an existing
  # empty file ("invalid config format").
  CNLAB_AUTH_DIR=$(mktemp -d)
  trap 'rm -rf "$CNLAB_AUTH_DIR"' EXIT
  CNLAB_AUTH_ARGS=(--registry-config "$CNLAB_AUTH_DIR/config.json")
  # Login only when credentials are provided; omit for public registries.
  if [ -n "${CNLAB_REGISTRY_TOKEN:-}" ]; then
    printf '%%s' "$CNLAB_REGISTRY_TOKEN" | oras login "$CNLAB_REGISTRY" "${CNLAB_AUTH_ARGS[@]}" \
      --username "$CNLAB_REGISTRY_USER" --password-stdin
  fi
  CNLAB_WORK="${TMPDIR:-/tmp}/cnlab-runtime"
  rm -rf "$CNLAB_WORK"
  mkdir -p "$CNLAB_WORK"
  oras pull "${CNLAB_AUTH_ARGS[@]}" "$CNLAB_REF" -o "$CNLAB_WORK"
  rm -rf "$CNLAB_AUTH_DIR"
  trap - EXIT
  (cd "$CNLAB_WORK/artifact" && sha256sum -c SHA256SUMS) || {
    echo "[cnlab-runtime] checksum verification FAILED" >&2
    rm -rf "$CNLAB_WORK"
    exit 1
  }
  # "|| true": with pipefail a no-match ls would abort the script (set -e) before
  # the friendly error below could be printed.
  CNLAB_DEB=$(ls "$CNLAB_WORK"/artifact/cnlab-runtime_*_${CNLAB_ARCH}.deb 2>/dev/null | head -1 || true)
  if [ -z "$CNLAB_DEB" ]; then
    echo "[cnlab-runtime] no .deb found in pulled artifact" >&2
    ls "$CNLAB_WORK/artifact/" >&2 || true
    rm -rf "$CNLAB_WORK"
    exit 1
  fi
  echo "[cnlab-runtime] installing $CNLAB_DEB"
  if ! DEBIAN_FRONTEND=noninteractive apt-get install -y -o Dpkg::Options::=--force-overwrite "$CNLAB_DEB"; then
    rm -rf "$CNLAB_WORK"
    exit 1
  fi
  rm -f /var/cache/apt/archives/cnlab-runtime_*.deb
  cnlab-runtime version
  rm -rf "$CNLAB_WORK"
  report "cnlab-runtime $CNLAB_VERSION installed"
fi
`, sshhelper.ShellQuote(cfg.ImageRef()), sshhelper.ShellQuote(cfg.Version),
		sshhelper.ShellQuote(cfg.Registry), sshhelper.ShellQuote(cfg.OrasVersion), orasInstallSnippet,
		osVariantSnippet(cfg, "CNLAB_VERSION", "CNLAB_REF"))
	return cnlabInstall + `
# -----------------------------------------------------------------------------
# Standard CNI plugins (portmap is required by flannel's conflist)
# -----------------------------------------------------------------------------
` + CNIPluginsInstallScript() + "\n"
}

// installOrasCmd installs or upgrades ORAS to cfg.OrasVersion.
func installOrasCmd(cfg Config) string {
	keep := ""
	if cfg.PreserveHost {
		keep = `if command -v oras >/dev/null 2>&1; then echo "[cnlab-runtime] ORAS is already present on this host: left as it is"; oras version; exit 0; fi
`
	}
	return "set -euo pipefail\n" + keep + fmt.Sprintf(`ORAS_VER=%s
ARCH=$(dpkg --print-architecture 2>/dev/null || uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')
%s`, sshhelper.ShellQuote(cfg.OrasVersion), orasInstallSnippet)
}

// installRuntimeCmd pulls the cnlab-runtime OCI artifact and installs the deb.
// When cfg.Token is non-empty it is embedded (shell-quoted) in the command
// string for oras login; callers must never surface the command text (see
// InstallSteps). When empty the pull is attempted without authentication,
// suitable for public registries. Credentials are kept in a private temp auth
// directory removed on every exit path, never in ~/.docker/config.json.
func installRuntimeCmd(cfg Config) string {
	var loginBlock string
	if cfg.Token != "" {
		loginBlock = fmt.Sprintf(
			"CNLAB_TOKEN=%s\n"+
				"printf '%%s' \"$CNLAB_TOKEN\" | oras login \"$REGISTRY\" \"${AUTH_ARGS[@]}\" --username %s --password-stdin\n"+
				"unset CNLAB_TOKEN",
			sshhelper.ShellQuote(cfg.Token), sshhelper.ShellQuote(cfg.Username))
	}

	guard, installBlock := "", installBlockStandard
	if cfg.PreserveHost {
		guard, installBlock = safety.AptGuardFunc(), preserveVars(cfg)+installBlockPreserve
	}

	return fmt.Sprintf(`set -euo pipefail
%[6]sREF=%[1]s
VERSION=%[2]s
REGISTRY=%[3]s
%[5]s
ARCH=$(dpkg --print-architecture 2>/dev/null || uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')
case "$ARCH" in
  amd64|arm64) ;;
  *) echo "[cnlab-runtime] unsupported architecture: $ARCH" >&2; exit 1 ;;
esac
HAVE=$(cnlab-runtime version 2>/dev/null | head -1 || true)
if echo "$HAVE" | grep -qF "$VERSION"; then
  echo "[cnlab-runtime] version $VERSION already installed, skipping"
  exit 0
fi
# Private 0700 dir removed on every exit path; the auth FILE is a path inside it
# that does not exist yet (oras creates it on login and rejects an existing
# empty file with "invalid config format").
AUTH_DIR=$(mktemp -d)
trap 'rm -rf "$AUTH_DIR"' EXIT
AUTH_ARGS=(--registry-config "$AUTH_DIR/config.json")
%[4]s
WORK="${TMPDIR:-/tmp}/cnlab-runtime"
rm -rf "$WORK"
mkdir -p "$WORK"
oras pull "${AUTH_ARGS[@]}" "$REF" -o "$WORK"
rm -rf "$AUTH_DIR"
(cd "$WORK/artifact" && sha256sum -c SHA256SUMS) || {
  echo "[cnlab-runtime] checksum verification FAILED" >&2
  rm -rf "$WORK"
  exit 1
}
# "|| true": under set -e + pipefail a no-match ls would abort before the message.
DEB=$(ls "$WORK"/artifact/cnlab-runtime_*_${ARCH}.deb 2>/dev/null | head -1 || true)
if [ -z "$DEB" ]; then
  echo "[cnlab-runtime] no .deb found in pulled artifact" >&2
  ls "$WORK/artifact/" >&2 || true
  rm -rf "$WORK"
  exit 1
fi
%[7]s
sudo rm -f /var/cache/apt/archives/cnlab-runtime_*.deb
cnlab-runtime version
rm -rf "$WORK"
echo "[cnlab-runtime] version $VERSION installed"`,
		sshhelper.ShellQuote(cfg.ImageRef()), sshhelper.ShellQuote(cfg.Version),
		sshhelper.ShellQuote(cfg.Registry), loginBlock, osVariantSnippet(cfg, "VERSION", "REF"), guard, installBlock)
}

// preserveVars defines the excluded paths for installBlockPreserve: the collision check skips them and
// dpkg does not extract them. The paths were validated (plain absolute paths) by pkg/safety.
func preserveVars(cfg Config) string {
	if len(cfg.PathExclude) == 0 {
		return ""
	}
	return "CNLAB_EXCLUDES=" + sshhelper.ShellQuote(" "+strings.Join(cfg.PathExclude, " ")+" ") + "\n"
}

// installBlockStandard installs the pulled deb, overwriting files other
// packages own (the historical behaviour).
const installBlockStandard = `echo "[cnlab-runtime] installing $DEB"
if ! sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -o Dpkg::Options::=--force-overwrite "$DEB"; then
  rm -rf "$WORK"
  exit 1
fi`

// installBlockPreserve refuses to install when any file of the deb already
// exists on the host and is not owned by cnlab-runtime itself (that would be
// overwritten, for example Docker's runc), then installs through the apt plan
// guard, which also refuses removals and upgrades of installed packages. No
// --force-overwrite.
const installBlockPreserve = `echo "[cnlab-runtime] installing $DEB (PreserveExisting: no package removed or upgraded; CRI-O and CRIU are the runtime's own whatever the host has, runc is installed privately, and everything replaced is backed up first)"
CNLAB_STATE="${CNLAB_DIR:-/var/lib/cnlab-provisioner}"
sudo mkdir -p "$CNLAB_STATE/backup"
# Back up the CRI-O, containers, CNI and CRIU configuration and the runtimes that are already on the host, once,
# before anything is written. A re-run (the files are then ours) does not back up again.
if [ ! -e "$CNLAB_STATE/backup/.taken" ]; then
  BK_LIST=""
  # CNLAB_BACKUP_PATHS overrides the list (tests only).
  for B in ${CNLAB_BACKUP_PATHS-/etc/crio /etc/containers /etc/cni/net.d /etc/criu /etc/crictl.yaml /usr/bin/crio /usr/local/bin/crio /usr/bin/crun /usr/local/bin/crun /usr/bin/conmon /usr/local/bin/conmon /usr/bin/runc /usr/sbin/runc /usr/local/sbin/runc /usr/sbin/criu /usr/bin/criu /usr/local/sbin/criu /usr/local/bin/criu /usr/lib/systemd/system/crio.service /etc/systemd/system/crio.service /usr/local/libexec/crio /usr/libexec/crio}; do
    if [ -e "$B" ] || [ -L "$B" ]; then BK_LIST="$BK_LIST $B"; fi
  done
  if [ -n "$BK_LIST" ]; then
    BK="$CNLAB_STATE/backup/$(date +%Y%m%d-%H%M%S)"
    sudo mkdir -p "$BK"
    if ! sudo tar -czpf "$BK/existing-runtime.tgz" $BK_LIST; then
      echo "[cnlab-runtime] could not back up the existing runtime files; refusing to continue" >&2
      rm -rf "$WORK"
      exit 1
    fi
    { dpkg -S $BK_LIST 2>/dev/null || true; } | sudo tee "$BK/owners.txt" >/dev/null
    echo "[cnlab-runtime] existing runtime files backed up to $BK/existing-runtime.tgz (restore: sudo tar -xzpf $BK/existing-runtime.tgz -C /):$BK_LIST"
  fi
  sudo touch "$CNLAB_STATE/backup/.taken"
fi
# runc is never left out of the runtime and never installed at /usr/bin/runc: Docker's containerd.io (or any later
# package) owns that path, so the runtime's runc always goes to /opt/cnlab/bin/runc and CRI-O is pointed there. A
# runc exclusion in the spec is therefore ignored.
case "${CNLAB_EXCLUDES:-}" in
  *" /usr/bin/runc "*)
    CNLAB_EXCLUDES="${CNLAB_EXCLUDES/ \/usr\/bin\/runc / }"
    echo "[cnlab-runtime] /usr/bin/runc is not excluded from the runtime: the runtime always installs its own runc (privately)"
    ;;
esac
CLASH=0
AUTOEX=""
MOVEASIDE=""
DIVERT=""
RELOCATE_RUNC=0
while IFS= read -r P; do
  [ -n "$P" ] || continue
  case "$P" in */) continue ;; esac
  if [ "$P" = "/usr/bin/runc" ]; then
    echo "[cnlab-runtime] the runtime's runc is installed at /opt/cnlab/bin/runc, never at /usr/bin/runc (a host runc is not touched)"
    RELOCATE_RUNC=1
    continue
  fi
  case "${CNLAB_EXCLUDES:-}" in *" $P "*) continue ;; esac # not installed (taken out of the package below)
  if [ -e "$P" ] || [ -L "$P" ]; then
    OWNER=$(dpkg -S "$P" 2>/dev/null | head -1 | cut -d: -f1 || true)
    OWNER1="${OWNER%%,*}"
    if [ "$OWNER" != "cnlab-runtime" ]; then
      case "$P" in
        /etc/crio/*|/etc/criu/*|/usr/bin/crio*|/usr/local/bin/crio*|/usr/libexec/crio/*|/usr/local/libexec/crio/*|\
        /usr/sbin/criu|/usr/bin/criu|/usr/local/sbin/criu|/usr/local/bin/criu|\
        /usr/lib/systemd/system/crio*|/etc/systemd/system/crio*)
          # CRI-O and CRIU are customised in the runtime package: they are ours whatever the host has. The host's
          # file is in the backup; one that no package owns is replaced, one that another package owns is
          # diverted (dpkg-divert keeps it as <file>.distrib and gives it back when the runtime is removed).
          if [ -z "$OWNER" ]; then
            echo "[cnlab-runtime] $P exists on this host (no package): backed up, then replaced by the runtime's file"
            MOVEASIDE="$MOVEASIDE $P"
          else
            echo "[cnlab-runtime] $P belongs to $OWNER1: backed up and diverted so the runtime's file is installed"
            DIVERT="$DIVERT $P"
          fi
          continue
          ;;
        /etc/containers/*|/etc/crictl.yaml|/etc/cni/net.d/*)
          if [ -z "$OWNER" ]; then
            echo "[cnlab-runtime] $P exists on this host (no package): backed up, then replaced by the runtime's file"
            MOVEASIDE="$MOVEASIDE $P"
          else
            echo "[cnlab-runtime] $P belongs to $OWNER1: kept (backed up) and excluded from the runtime package"
            AUTOEX="$AUTOEX $P"
          fi
          continue
          ;;
      esac
      if [ -n "$OWNER1" ] && grep -qxF "pkg $OWNER1" "${CNLAB_DIR:-/var/lib/cnlab-provisioner}/ledger" 2>/dev/null; then
        # a package this provisioner installed itself earlier (a dependency of skopeo, for example): not the host's file
        echo "[cnlab-runtime] $P belongs to $OWNER1, installed earlier by this provisioner: it is kept and excluded from the runtime package"
        AUTOEX="$AUTOEX $P"
      else
        echo "SAFETY-COLLISION: $P already exists on this host (owner: ${OWNER:-none}); refusing to overwrite it" >&2
        CLASH=1
      fi
    fi
  fi
done < <(dpkg-deb --fsys-tarfile "$DEB" | tar -tf - | sed 's#^\.##')
if [ "$CLASH" = 1 ]; then
  rm -rf "$WORK"
  exit 1
fi
for X in $MOVEASIDE; do sudo rm -f -- "$X"; done # already in the backup
for X in $DIVERT; do
  if ! sudo dpkg-divert --package cnlab-runtime --rename --add "$X"; then
    echo "[cnlab-runtime] could not divert $X (owned by another package); refusing to continue" >&2
    rm -rf "$WORK"
    exit 1
  fi
  echo "$X" | sudo tee -a "$CNLAB_STATE/diverts" >/dev/null
done
EXLIST=$(echo $AUTOEX ${CNLAB_EXCLUDES:-})
if [ -n "$EXLIST" ] || [ "$RELOCATE_RUNC" = 1 ]; then
  # dpkg --path-exclude does not skip dpkg's overwrite check (dpkg 1.21 still stops on a file that belongs to
  # another package), so the excluded files are taken out of the package itself. This runs as root: the
  # repacked package keeps every mode, owner and setuid bit of the original.
  REPACK="$WORK/repack"
  sudo rm -rf "$REPACK"
  if ! sudo dpkg-deb -R "$DEB" "$REPACK"; then
    sudo rm -rf "$REPACK"
    rm -rf "$WORK"
    exit 1
  fi
  if [ "$RELOCATE_RUNC" = 1 ]; then
    if [ ! -e "$REPACK/usr/bin/runc" ] && [ ! -L "$REPACK/usr/bin/runc" ]; then
      echo "[cnlab-runtime] the runtime package has no /usr/bin/runc to relocate" >&2
      sudo rm -rf "$REPACK"
      rm -rf "$WORK"
      exit 1
    fi
    sudo mkdir -p "$REPACK/opt/cnlab/bin"
    sudo mv "$REPACK/usr/bin/runc" "$REPACK/opt/cnlab/bin/runc"
    if [ -f "$REPACK/DEBIAN/md5sums" ]; then
      sudo sed -E 's#^([0-9a-f]+  )usr/bin/runc$#\1opt/cnlab/bin/runc#' "$REPACK/DEBIAN/md5sums" | sudo tee "$REPACK/DEBIAN/md5sums.new" >/dev/null
      sudo mv "$REPACK/DEBIAN/md5sums.new" "$REPACK/DEBIAN/md5sums"
    fi
    echo /opt/cnlab/bin/runc | sudo tee "$CNLAB_STATE/runc-path" >/dev/null
  fi
  for X in $EXLIST; do
    sudo rm -f "$REPACK$X"
    if [ -f "$REPACK/DEBIAN/md5sums" ]; then
      awk -v p="${X#/}" '{ f=$0; sub(/^[0-9a-f]+  /, "", f); if (f != p) print }' "$REPACK/DEBIAN/md5sums" | sudo tee "$REPACK/DEBIAN/md5sums.new" >/dev/null
      sudo mv "$REPACK/DEBIAN/md5sums.new" "$REPACK/DEBIAN/md5sums"
    fi
    if [ -f "$REPACK/DEBIAN/conffiles" ]; then
      { grep -vxF -- "$X" "$REPACK/DEBIAN/conffiles" || true; } | sudo tee "$REPACK/DEBIAN/conffiles.new" >/dev/null
      sudo mv "$REPACK/DEBIAN/conffiles.new" "$REPACK/DEBIAN/conffiles"
    fi
    echo "[cnlab-runtime] $X is left as it is on this host: it is not part of the installed runtime package"
  done
  if ! sudo dpkg-deb --root-owner-group -b "$REPACK" "$WORK/repacked.deb" >/dev/null; then
    sudo rm -rf "$REPACK"
    rm -rf "$WORK"
    exit 1
  fi
  sudo rm -rf "$REPACK"
  DEB="$WORK/repacked.deb"
fi
if ! cnlab_apt_install "$DEB"; then
  rm -rf "$WORK"
  exit 1
fi
# The private runc should be at least as new as the host's own (Docker's, for example): warn when it is older.
if [ "$RELOCATE_RUNC" = 1 ]; then
  PRIV="${CNLAB_PRIVATE_RUNC:-/opt/cnlab/bin/runc}"
  HOSTRUNC=""
  # CNLAB_HOST_RUNC overrides the candidates (tests only).
  for R in ${CNLAB_HOST_RUNC-/usr/bin/runc /usr/sbin/runc /usr/local/sbin/runc}; do
    if [ -x "$R" ] && [ "$R" != "$PRIV" ]; then HOSTRUNC="$R"; break; fi
  done
  if [ -x "$PRIV" ] && [ -n "$HOSTRUNC" ]; then
    OURV=$("$PRIV" --version 2>/dev/null | sed -n 's/^runc version //p' | head -1 || true)
    HOSTV=$("$HOSTRUNC" --version 2>/dev/null | sed -n 's/^runc version //p' | head -1 || true)
    OURV="${OURV%%[-+]*}"
    HOSTV="${HOSTV%%[-+]*}"
    if [ -n "$OURV" ] && [ -n "$HOSTV" ] && [ "$OURV" != "$HOSTV" ] && [ "$(printf '%s\n%s\n' "$OURV" "$HOSTV" | sort -V | head -1)" = "$OURV" ]; then
      echo "WARNING: the runtime's runc $OURV ($PRIV) is older than the host's runc $HOSTV ($HOSTRUNC); continuing, but containers that need a newer runc may fail on CRI-O" >&2
    else
      echo "[cnlab-runtime] runc $OURV at $PRIV (host runc ${HOSTV:-unknown} at $HOSTRUNC)"
    fi
  fi
fi`

// osVariantSnippet returns bash that resolves the per-OS artifact variant on the
// node when cfg.OSVariant is OSVariantAuto (empty otherwise, so scripts for
// explicit versions are unchanged). It appends -ubuntu20 / -ubuntu22 / -ubuntu26 to
// versionVar and rewrites the tag of refVar to match, so everything after it
// (the "already installed" check and the oras pull) uses the resolved tag.
//
// Ubuntu 20.x/21.x get the ubuntu20 build, 22.x-25.x the ubuntu22 build, and
// 26.x and newer the ubuntu26 build. Unsupported systems fail before the
// registry is contacted. The os-release path can be overridden through
// CNLAB_OS_RELEASE_FILE, which the tests use.
func osVariantSnippet(cfg Config, versionVar, refVar string) string {
	if cfg.OSVariant != OSVariantAuto {
		return ""
	}
	return strings.NewReplacer("@VERSION@", versionVar, "@REF@", refVar).Replace(`# Pick the runtime variant that matches this node's OS (osVariant: auto).
CNLAB_OSR="${CNLAB_OS_RELEASE_FILE:-/etc/os-release}"
CNLAB_OS_ID=$(. "$CNLAB_OSR" 2>/dev/null && printf '%s' "${ID:-}" || true)
CNLAB_OS_VID=$(. "$CNLAB_OSR" 2>/dev/null && printf '%s' "${VERSION_ID:-}" || true)
CNLAB_OS_MAJOR="${CNLAB_OS_VID%%.*}"
if [ "$CNLAB_OS_ID" != "ubuntu" ] || ! [[ "$CNLAB_OS_MAJOR" =~ ^[0-9]+$ ]]; then
  echo "[cnlab-runtime] osVariant auto needs Ubuntu; found ID='${CNLAB_OS_ID}' VERSION_ID='${CNLAB_OS_VID}'" >&2
  exit 1
elif [ "$CNLAB_OS_MAJOR" -ge 26 ]; then
  CNLAB_OS_TAG=ubuntu26
elif [ "$CNLAB_OS_MAJOR" -ge 22 ]; then
  CNLAB_OS_TAG=ubuntu22
elif [ "$CNLAB_OS_MAJOR" -ge 20 ]; then
  CNLAB_OS_TAG=ubuntu20
else
  echo "[cnlab-runtime] Ubuntu ${CNLAB_OS_VID} is not supported (Ubuntu 20.04 or newer required)" >&2
  exit 1
fi
@VERSION@="${@VERSION@}-${CNLAB_OS_TAG}"
@REF@="${@REF@%:*}:${@VERSION@}"
echo "[cnlab-runtime] node is Ubuntu ${CNLAB_OS_VID}: using runtime ${@VERSION@}"`)
}

// configureDropInsCmdPreserve is configureDropInsCmd for a host that already
// runs other workloads. The CRI-O and CRIU configuration is the runtime's own
// whatever the host has: a file of that set that the runtime package did not
// install is replaced by ours (the install step already backed it up), so the
// fallbacks below are written and the CRIU allow-uprobes edit applies to our
// file, never to the host's.
func configureDropInsCmdPreserve() string {
	return `set -euo pipefail
# Host copies of the files below were backed up by the install step; only the ones the runtime package did not
# install are replaced (a re-run recreates identical fallbacks).
for F in /etc/crictl.yaml /etc/crio/crio.conf.d/10-paths.conf /etc/crio/crio.conf.d/999-runc.conf \
         /etc/crio/crio.conf.d/9991-cnlab-runc.conf /etc/crio/crio.conf.d/9999-nvidia.conf /etc/criu/runc.conf /etc/criu/default.conf; do
  if [ -e "$F" ] && [ "$(dpkg -S "$F" 2>/dev/null | head -1 | cut -d: -f1 || true)" != "cnlab-runtime" ]; then
    sudo rm -f -- "$F"
  fi
done
` + strings.TrimPrefix(configureDropInsCmd(), "set -euo pipefail\n")
}

// configureDropInsCmd checks whether each CRI-O / CRIU config file already
// exists (installed by cnlab-runtime deb) and only writes the fallback if it
// does not. This preserves any config the deb provides while still covering
// nodes where the deb omits a file.
func configureDropInsCmd() string {
	return `set -euo pipefail
sudo mkdir -p /etc/crio/crio.conf.d /etc/containers /etc/cni/net.d /opt/cni/bin /etc/criu

# crictl endpoint config
if [ ! -f /etc/crictl.yaml ]; then
  printf 'runtime-endpoint: unix:///var/run/crio/crio.sock\nimage-endpoint: unix:///var/run/crio/crio.sock\ntimeout: 30\ndebug: false\n' \
    | sudo tee /etc/crictl.yaml > /dev/null
fi

# CRI-O socket + conmon path
if [ ! -f /etc/crio/crio.conf.d/10-paths.conf ]; then
  printf '[crio.runtime]\nlisten = "/var/run/crio/crio.sock"\nconmon = "/usr/local/bin/conmon"\n' \
    | sudo tee /etc/crio/crio.conf.d/10-paths.conf > /dev/null
fi

# Container image pull policy
if [ ! -f /etc/containers/policy.json ]; then
  printf '{"default":[{"type":"insecureAcceptAnything"}]}\n' \
    | sudo tee /etc/containers/policy.json > /dev/null
fi

# Unqualified image registry
if [ ! -f /etc/containers/registries.conf ]; then
  sudo tee /etc/containers/registries.conf >/dev/null <<'REGEOF'
unqualified-search-registries = ["docker.io"]

[[registry]]
location = "docker.io"
REGEOF
fi

# Default OCI runtime drop-in. The install step records a private runc path when the host's
# /usr/bin/runc belongs to something else (for example Docker's containerd.io).
CNLAB_RUNC=/usr/bin/runc
if [ -s "${CNLAB_DIR:-/var/lib/cnlab-provisioner}/runc-path" ]; then
  CNLAB_RUNC=$(head -1 "${CNLAB_DIR:-/var/lib/cnlab-provisioner}/runc-path")
fi
if [ ! -f /etc/crio/crio.conf.d/999-runc.conf ]; then
  sudo tee /etc/crio/crio.conf.d/999-runc.conf >/dev/null <<RUNCEOF
[crio]

  [crio.runtime]
    default_runtime = "runc"

    [crio.runtime.runtimes]
      [crio.runtime.runtimes.runc]
        runtime_path = "$CNLAB_RUNC"
        runtime_type = "oci"

      [crio.runtime.runtimes.nvidia]
        runtime_path = "/usr/bin/nvidia-container-runtime"
        runtime_type = "oci"
RUNCEOF
fi
# A drop-in that sorts after 999-runc.conf wins, so a pre-existing one that names /usr/bin/runc is overridden.
if [ "$CNLAB_RUNC" != /usr/bin/runc ]; then
  sudo tee /etc/crio/crio.conf.d/9991-cnlab-runc.conf >/dev/null <<RUNCEOF
[crio.runtime]
  default_runtime = "runc"

  [crio.runtime.runtimes]
    [crio.runtime.runtimes.runc]
      runtime_path = "$CNLAB_RUNC"
      runtime_type = "oci"
RUNCEOF
fi

# NVIDIA handler override (GPU Operator installs the actual binary at runtime)
if [ ! -f /etc/crio/crio.conf.d/9999-nvidia.conf ]; then
  sudo tee /etc/crio/crio.conf.d/9999-nvidia.conf >/dev/null <<'NVEOF'
[crio.runtime]
  [crio.runtime.runtimes]
    [crio.runtime.runtimes.nvidia]
      runtime_path = "/usr/local/nvidia/toolkit/nvidia-container-runtime"
      runtime_type = "oci"
    [crio.runtime.runtimes.nvidia-cdi]
      runtime_path = "/usr/local/nvidia/toolkit/nvidia-container-runtime.cdi"
      runtime_type = "oci"
NVEOF
fi

# CRIU runtime configuration
if [ ! -f /etc/criu/runc.conf ]; then
  printf 'tcp-close\nskip-in-flight\nlog-file /tmp/criu.log\nghost-limit 100M\nenable-external-masters\nexternal mnt[]\nirmap-scan-path /home/jovyan\nirmap-scan-path /usr\nirmap-scan-path /opt/conda\nirmap-scan-path /opt/remote-dev\nallow-uprobes\n' \
    | sudo tee /etc/criu/runc.conf > /dev/null
fi
# Pre-existing runc.conf (older provisioning): make sure allow-uprobes is set.
grep -qx 'allow-uprobes' /etc/criu/runc.conf || echo 'allow-uprobes' | sudo tee -a /etc/criu/runc.conf > /dev/null
if [ ! -f /etc/criu/default.conf ]; then
  sudo cp -f /etc/criu/runc.conf /etc/criu/default.conf
fi
grep -qx 'allow-uprobes' /etc/criu/default.conf || echo 'allow-uprobes' | sudo tee -a /etc/criu/default.conf > /dev/null`
}
