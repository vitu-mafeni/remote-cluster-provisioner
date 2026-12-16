#!/usr/bin/env bash
# Manually deploy the Nginx HTTPS edge proxy + platform TLS on a control-plane host,
# exactly as remote-cluster-provisioner does over SSH (NginxConfigVersion 2, platform TLS v2):
#
#   1. install Nginx, write /etc/nginx/conf.d/remote-cluster-provisioner.conf,
#      create the platform CA + server certificate in /etc/nginx/tls, start Nginx
#   2. open 80, 443, 8443-8448, 8450 in UFW (only if UFW is active)
#   3. install /usr/local/libexec/cnlab-platform-tls/renew.sh + cnlab-platform-tls.timer
#      (renews every 6h) and run the first pass: Let's Encrypt IP cert if the site IP is public
#   4. (--sync-k8s) write the platform-ca ConfigMaps + node-trust DaemonSet with kubectl
#
# Run it ON the control-plane host as a user with sudo. Re-running it is safe.
#
# Usage:
#   ./deploy-nginx-edge-proxy.sh --site-ip <userFacingIP> [--node-ip <control-plane node IP>]
#        [--public-tls auto|staging|disabled] [--no-firewall] [--sync-k8s] [--dry-run]
#
#   --site-ip     the user-facing IP (spec.userFacingIP); certificate SAN and server_name
#   --node-ip     where the NodePorts are reached (default: this node's Kubernetes InternalIP,
#                 else the first address of `hostname -I`)
#   --public-tls  auto (default): Let's Encrypt when --site-ip is public; staging: LE staging CA;
#                 disabled: platform CA only
#   --dry-run     print the final scripts instead of running them
#
# Generated from pkg/kubeadm (nginx.go, platform_tls.go). Regenerate it when those change.
set -euo pipefail

SITE_IP="" NODE_IP="" PUBLIC_TLS=auto FIREWALL=1 SYNC_K8S=0 DRY_RUN=0
while [ $# -gt 0 ]; do
  case "$1" in
    --site-ip) SITE_IP=$2; shift 2 ;;
    --node-ip) NODE_IP=$2; shift 2 ;;
    --public-tls) PUBLIC_TLS=$2; shift 2 ;;
    --no-firewall) FIREWALL=0; shift ;;
    --sync-k8s) SYNC_K8S=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done

is_ipv4() {
  local IFS=. a b c d
  [[ $1 =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$ ]] || return 1
  read -r a b c d <<<"$1"
  for o in $a $b $c $d; do [ "$o" -le 255 ] || return 1; done
}
ip2int() { local IFS=. a b c d; read -r a b c d <<<"$1"; echo $(( (a<<24) | (b<<16) | (c<<8) | d )); }
# Same ranges as pkg/kubeadm nonPublicNets: a public CA can never validate these.
is_public_ipv4() {
  local ip n net bits
  ip=$(ip2int "$1")
  for n in 0.0.0.0/8 10.0.0.0/8 100.64.0.0/10 127.0.0.0/8 169.254.0.0/16 172.16.0.0/12 192.0.0.0/24 \
           192.0.2.0/24 192.168.0.0/16 198.18.0.0/15 198.51.100.0/24 203.0.113.0/24 224.0.0.0/3; do
    net=$(ip2int "${n%/*}"); bits=${n#*/}
    [ $(( (ip ^ net) >> (32 - bits) )) -ne 0 ] || return 1
  done
}

is_ipv4 "$SITE_IP" || { echo "ERROR: --site-ip must be an IPv4 address (got '$SITE_IP')" >&2; exit 2; }
if [ -z "$NODE_IP" ]; then
  if command -v kubectl >/dev/null 2>&1; then
    NODE_IP=$(kubectl get node "$(hostname)" \
      -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}' 2>/dev/null | awk '{print $1}' || true)
  fi
  [ -n "$NODE_IP" ] || NODE_IP=$(hostname -I | awk '{print $1}')
fi
is_ipv4 "$NODE_IP" || { echo "ERROR: --node-ip must be an IPv4 address (got '$NODE_IP')" >&2; exit 2; }

case "$PUBLIC_TLS" in
  auto) if is_public_ipv4 "$SITE_IP"; then ACME_URL=https://acme-v02.api.letsencrypt.org/directory; else ACME_URL=""; fi ;;
  staging) ACME_URL=https://acme-staging-v02.api.letsencrypt.org/directory ;;
  disabled) ACME_URL="" ;;
  *) echo "ERROR: --public-tls must be auto, staging or disabled" >&2; exit 2 ;;
esac
if [ "$PUBLIC_TLS" = staging ] && ! is_public_ipv4 "$SITE_IP"; then
  echo "WARNING: $SITE_IP is not public; Let's Encrypt cannot validate it" >&2
fi

echo "site IP:    $SITE_IP"
echo "node IP:    $NODE_IP"
echo "public TLS: ${ACME_URL:-disabled (platform CA only)}"

# The step bodies below are the provisioner's own scripts, rendered with placeholder
# addresses (198.51.100.231 = site, 198.51.100.232 = node) that are substituted here.
render() {
  local acme_flag=1
  [ -n "$ACME_URL" ] || acme_flag=0
  "step_$1" | sed \
    -e "s/198\.51\.100\.231/$SITE_IP/g" \
    -e "s/198\.51\.100\.232/$NODE_IP/g" \
    -e "s|^PT_ACME=1\$|PT_ACME=$acme_flag|" \
    -e "s|https://acme\.sentinel\.invalid/directory|$ACME_URL|g"
}
run() {
  echo
  echo "==> $2"
  if [ "$DRY_RUN" = 1 ]; then
    echo "----- $1 -----"; render "$1"; return
  fi
  render "$1" | bash -s
}

step_install() {
cat <<'CNLAB_STEP_EOF'
set -eu
INSTALL_MARKER=/var/lib/cnlab-provisioner/nginx-edge-proxy-managed
CONFIG='/etc/nginx/conf.d/remote-cluster-provisioner.conf'
if [ ! -e "$INSTALL_MARKER" ]; then
  if command -v nginx >/dev/null 2>&1 || [ -d /etc/nginx ]; then
    echo "ERROR: Nginx is already installed; refusing to replace host proxy configuration" >&2
    exit 1
  fi
  for port in 80 443 8443 8444 8445 8446 8447 8448 8450; do
    if sudo ss -H -ltn "sport = :$port" | grep -q .; then
      echo "ERROR: TCP port $port is already in use; refusing to configure the HTTPS proxy" >&2
      exit 1
    fi
  done
  sudo install -d -m 755 /var/lib/cnlab-provisioner
  sudo touch "$INSTALL_MARKER"
fi

sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y nginx openssl ca-certificates
sudo install -d -m 755 /etc/nginx/conf.d
sudo install -d -m 700 /etc/nginx/tls

# --- platform TLS, managed by remote-cluster-provisioner ---
TLS_DIR=/etc/nginx/tls
CERT=$TLS_DIR/platform.crt
KEY=$TLS_DIR/platform.key
CERT_MARKER=$TLS_DIR/.remote-cluster-provisioner-selfsigned
CA_CRT=$TLS_DIR/platform-ca.crt
CA_KEY=$TLS_DIR/platform-ca.key
CA_MARKER=$TLS_DIR/.remote-cluster-provisioner-ca
ISS_CRT=$TLS_DIR/platform-issuing-ca.crt
ISS_KEY=$TLS_DIR/platform-issuing-ca.key
PT_SITE_IP=198.51.100.231
PT_RENEW_SECS=2592000
PT_LEAF_DAYS=365
PT_CA_DAYS=3650
PT_CA_ROTATE_SECS=34128000
# Publicly trusted certificate (Let's Encrypt, IP address, ~6 days) when the site IP is public:
# browsers then need no import at all. Any ACME failure only means the platform-CA certificate stays.
PT_ACME=0
PT_ACME_SERVER=''
PT_ACME_RENEW_SECS=259200
CNLAB_DIR=/var/lib/cnlab-provisioner
ACME_DIR=$CNLAB_DIR/acme
ACME_WEBROOT=$CNLAB_DIR/acme-webroot
PUBLIC_DIR=$CNLAB_DIR/public
ACME_CRT=$ACME_DIR/certificates/$PT_SITE_IP.crt
ACME_KEY=$ACME_DIR/certificates/$PT_SITE_IP.key
LEGO=/usr/local/libexec/cnlab-platform-tls/lego-v4.35.2
RENEWED=${RENEWED:-0}

# Checks only below (they run in if-conditions, where set -e is off).
pt_fp() { local f; f=$(sudo openssl x509 -in "$1" -noout -fingerprint -sha256 2>/dev/null) || return 1; echo "${f#*=}"; }
pt_own_ca() {
  sudo test -s "$CA_CRT" && sudo test -s "$CA_KEY" && sudo test -s "$CA_MARKER" &&
    [ "$(sudo awk 'NR==1{print $1}' "$CA_MARKER")" = "$(pt_fp "$CA_CRT")" ]
}
# The provisioner may write the CA when there is none, or when its own earlier write was interrupted.
pt_may_create_ca() {
  { ! sudo test -e "$CA_CRT" && ! sudo test -e "$CA_KEY"; } ||
    { sudo test -e "$CA_MARKER" && { ! sudo test -e "$CA_CRT" || ! sudo test -e "$CA_KEY"; }; }
}
pt_own_ca_fits() {
  [ "$(sudo awk 'NR==1{print $2}' "$CA_MARKER")" = "$PT_SITE_IP" ] &&
    sudo openssl x509 -in "$CA_CRT" -noout -checkend "$PT_CA_ROTATE_SECS" >/dev/null 2>&1
}
pt_own_leaf() { sudo test -s "$CERT_MARKER" && [ "$(sudo cat "$CERT_MARKER")" = "$(pt_fp "$CERT")" ]; }
pt_has_issuing() { sudo test -s "$ISS_CRT" && sudo test -s "$ISS_KEY"; }
pt_checkip() { sudo openssl x509 -in "$CERT" -noout -checkip "$PT_SITE_IP" 2>/dev/null | grep -q 'does match'; }
pt_valid_for() { sudo openssl x509 -in "$1" -noout -checkend "$2" >/dev/null 2>&1; }
pt_signed_by_own_ca() { sudo openssl verify -CAfile "$CA_CRT" "$CERT" >/dev/null 2>&1; }
# A Let's Encrypt certificate that covers the site IP, matches its key and is valid for another day.
pt_acme_usable() {
  [ "$PT_ACME" = 1 ] && sudo test -s "$ACME_CRT" && sudo test -s "$ACME_KEY" &&
    pt_valid_for "$ACME_CRT" 86400 &&
    sudo openssl x509 -in "$ACME_CRT" -noout -checkip "$PT_SITE_IP" 2>/dev/null | grep -q 'does match' &&
    [ "$(sudo openssl x509 -in "$ACME_CRT" -noout -pubkey 2>/dev/null)" = "$(sudo openssl pkey -in "$ACME_KEY" -pubout 2>/dev/null)" ]
}
pt_days_left() {
  local end
  end=$(sudo openssl x509 -in "$1" -noout -enddate | cut -d= -f2)
  echo $(( ($(date -d "$end" +%s) - $(date +%s)) / 86400 ))
}

# Actions below (always called as plain statements, so set -e stops on any failure).
pt_create_ca() {
  local w
  w=$(sudo mktemp -d "$TLS_DIR/.work.XXXXXX")
  printf '%s\n' 'basicConstraints=critical,CA:TRUE,pathlen:0' 'keyUsage=critical,keyCertSign,cRLSign' \
    "nameConstraints=critical,permitted;IP:$PT_SITE_IP/255.255.255.255" 'subjectKeyIdentifier=hash' |
    sudo tee "$w/ext" >/dev/null
  sudo openssl req -new -nodes -newkey rsa:3072 -keyout "$w/ca.key" -out "$w/ca.csr" \
    -subj "/O=remote-cluster-provisioner/CN=ML Platform CA $PT_SITE_IP" 2>/dev/null
  sudo openssl x509 -req -in "$w/ca.csr" -signkey "$w/ca.key" -days "$PT_CA_DAYS" -sha256 \
    -set_serial "0x$(openssl rand -hex 16)" -extfile "$w/ext" -out "$w/ca.crt" 2>/dev/null
  if sudo test -s "$CA_CRT"; then sudo cp -p "$CA_CRT" "$CA_CRT.prev"; fi
  # The marker goes first: if this is interrupted, the next run may finish the job.
  echo "$(pt_fp "$w/ca.crt") $PT_SITE_IP" | sudo tee "$CA_MARKER" >/dev/null
  sudo install -m 600 "$w/ca.key" "$CA_KEY"
  sudo install -m 644 "$w/ca.crt" "$CA_CRT"
  sudo rm -rf "$w"
  echo "created the platform CA $CA_CRT (valid $PT_CA_DAYS days, limited to $PT_SITE_IP)"
}

# pt_issue_leaf own|issuing|self: new key + server certificate, verified, then installed (old pair kept as .prev).
pt_issue_leaf() {
  local w san days left
  w=$(sudo mktemp -d "$TLS_DIR/.work.XXXXXX")
  san="IP:$PT_SITE_IP"
  days=$PT_LEAF_DAYS
  if [ "$1" = issuing ]; then
    # Keep the operator certificate's names: the issuing CA is limited to them.
    san=$(sudo openssl x509 -in "$CERT" -noout -ext subjectAltName 2>/dev/null | tail -n +2 |
      sed 's/IP Address:/IP:/g; s/^[[:space:]]*//; s/,[[:space:]]*/,/g')
    [ -n "$san" ] || san="IP:$PT_SITE_IP"
    left=$(pt_days_left "$ISS_CRT")
    [ "$days" -lt "$left" ] || days=$((left - 1))
  fi
  printf '%s\n' 'basicConstraints=critical,CA:FALSE' 'keyUsage=critical,digitalSignature,keyEncipherment' \
    'extendedKeyUsage=serverAuth' "subjectAltName=$san" 'subjectKeyIdentifier=hash' | sudo tee "$w/ext" >/dev/null
  sudo openssl req -new -nodes -newkey rsa:3072 -keyout "$w/key" -out "$w/csr" -subj "/CN=$PT_SITE_IP" 2>/dev/null
  case "$1" in
    own)
      echo 'authorityKeyIdentifier=keyid' | sudo tee -a "$w/ext" >/dev/null
      sudo openssl x509 -req -in "$w/csr" -CA "$CA_CRT" -CAkey "$CA_KEY" -set_serial "0x$(openssl rand -hex 16)" \
        -days "$days" -sha256 -extfile "$w/ext" -out "$w/crt" 2>/dev/null
      sudo openssl verify -CAfile "$CA_CRT" "$w/crt" >/dev/null
      sudo cp "$w/crt" "$w/chain" ;;
    issuing)
      echo 'authorityKeyIdentifier=keyid' | sudo tee -a "$w/ext" >/dev/null
      sudo openssl x509 -req -in "$w/csr" -CA "$ISS_CRT" -CAkey "$ISS_KEY" -set_serial "0x$(openssl rand -hex 16)" \
        -days "$days" -sha256 -extfile "$w/ext" -out "$w/crt" 2>/dev/null
      sudo openssl verify -CAfile "$CA_CRT" -untrusted "$ISS_CRT" "$w/crt" >/dev/null
      sudo sh -c "cat '$w/crt' '$ISS_CRT' > '$w/chain'" ;;
    self)
      sudo openssl x509 -req -in "$w/csr" -signkey "$w/key" -set_serial "0x$(openssl rand -hex 16)" \
        -days "$days" -sha256 -extfile "$w/ext" -out "$w/crt" 2>/dev/null
      sudo cp "$w/crt" "$w/chain" ;;
  esac
  sudo openssl x509 -in "$w/crt" -noout -checkip "$PT_SITE_IP" | grep -q 'does match'
  if sudo test -s "$CERT" && sudo test -s "$KEY"; then
    sudo cp -p "$CERT" "$CERT.prev"
    sudo cp -p "$KEY" "$KEY.prev"
    sudo rm -f "$CERT_MARKER.prev"
    if sudo test -e "$CERT_MARKER"; then sudo cp -p "$CERT_MARKER" "$CERT_MARKER.prev"; fi
  fi
  sudo install -m 600 "$w/key" "$KEY"
  sudo install -m 644 "$w/chain" "$CERT"
  if [ "$1" = issuing ]; then
    sudo rm -f "$CERT_MARKER"
  else
    pt_fp "$CERT" | sudo tee "$CERT_MARKER" >/dev/null
  fi
  sudo rm -rf "$w"
  RENEWED=1
  echo "issued $CERT for $san (signed by: $1, valid $days days)"
}

# pt_acme_fetch gets a new Let's Encrypt certificate when the current one is missing or due. It never
# fails the script: every error is logged, counted, and retried later (after 6 h, then once a day).
pt_acme_failed() {
  local n
  n=$(sudo cat "$ACME_DIR/failures" 2>/dev/null || echo 0)
  sudo install -d -m 700 "$ACME_DIR"
  echo $((n + 1)) | sudo tee "$ACME_DIR/failures" >/dev/null
  echo "WARNING: no publicly trusted certificate ($1); the platform-CA certificate stays in use" >&2
}
pt_acme_fetch() {
  local fails wait arch sum tmp out
  if sudo test -s "$ACME_CRT" && pt_valid_for "$ACME_CRT" "$PT_ACME_RENEW_SECS"; then
    return 0
  fi
  fails=$(sudo cat "$ACME_DIR/failures" 2>/dev/null || echo 0)
  if [ "$fails" -gt 0 ] 2>/dev/null; then
    wait=21600
    [ "$fails" -lt 3 ] || wait=86400
    if [ $(( $(date +%s) - $(sudo stat -c %Y "$ACME_DIR/failures") )) -lt "$wait" ]; then
      echo "Let's Encrypt: $fails failed attempt(s); next try after ${wait}s"
      return 0
    fi
  fi
  if ! sudo test -x "$LEGO"; then
    case "$(uname -m)" in
      x86_64) arch=amd64; sum=ee5be4bf457de8e3efa86a51651c75c87f0ee0e4e9f3ae14f6034d68365770f3 ;;
      aarch64|arm64) arch=arm64; sum=e1f153179098d27ce044aaaa168c0e323d50ae71b0f1a147aa8ae49ac6b14d89 ;;
      *) pt_acme_failed "no lego build for $(uname -m)"; return 0 ;;
    esac
    tmp=$(mktemp -d)
    if curl -fsSL --retry 3 --max-time 180 -o "$tmp/lego.tgz" \
         "https://github.com/go-acme/lego/releases/download/v4.35.2/lego_v4.35.2_linux_$arch.tar.gz" &&
       echo "$sum  $tmp/lego.tgz" | sha256sum -c --status &&
       tar -xzf "$tmp/lego.tgz" -C "$tmp" lego &&
       sudo install -D -m 755 "$tmp/lego" "$LEGO"; then
      echo "installed lego v4.35.2"
    else
      rm -rf "$tmp"
      pt_acme_failed "could not download or verify lego v4.35.2"
      return 0
    fi
    rm -rf "$tmp"
  fi
  sudo install -d -m 700 "$ACME_DIR"
  sudo install -d -m 755 "$ACME_WEBROOT"
  if out=$(sudo timeout 300 "$LEGO" --accept-tos --server "$PT_ACME_SERVER" --path "$ACME_DIR" --key-type ec256 \
             --domains "$PT_SITE_IP" --disable-cn --http --http.webroot "$ACME_WEBROOT" run --profile shortlived 2>&1); then
    if pt_acme_usable; then
      sudo rm -f "$ACME_DIR/failures"
      echo "Let's Encrypt: obtained a certificate for $PT_SITE_IP"
    else
      pt_acme_failed "lego succeeded but $ACME_CRT is missing or unusable"
    fi
  else
    printf '%s\n' "$out" | tail -n 5 >&2
    pt_acme_failed "Let's Encrypt could not validate http://$PT_SITE_IP/ (the IP must be reachable from the internet on port 80)"
  fi
}

# pt_use_acme serves the Let's Encrypt certificate (old pair kept as .prev).
pt_use_acme() {
  if sudo test -s "$CERT" && sudo test -s "$KEY"; then
    sudo cp -p "$CERT" "$CERT.prev"
    sudo cp -p "$KEY" "$KEY.prev"
    sudo rm -f "$CERT_MARKER.prev"
    if sudo test -e "$CERT_MARKER"; then sudo cp -p "$CERT_MARKER" "$CERT_MARKER.prev"; fi
  fi
  sudo install -m 600 "$ACME_KEY" "$KEY"
  sudo install -m 644 "$ACME_CRT" "$CERT"
  pt_fp "$CERT" | sudo tee "$CERT_MARKER" >/dev/null
  RENEWED=1
  echo "serving the Let's Encrypt certificate for $PT_SITE_IP (expires $(sudo openssl x509 -in "$CERT" -noout -enddate | cut -d= -f2))"
}

# pt_restore_prev puts the previous server certificate back (when Nginx rejects the new one).
pt_restore_prev() {
  if sudo test -s "$CERT.prev" && sudo test -s "$KEY.prev"; then
    sudo cp -p "$CERT.prev" "$CERT"
    sudo cp -p "$KEY.prev" "$KEY"
    sudo rm -f "$CERT_MARKER"
    if sudo test -e "$CERT_MARKER.prev"; then sudo cp -p "$CERT_MARKER.prev" "$CERT_MARKER"; fi
    echo "restored the previous $CERT" >&2
  fi
}

PT_ACTION=none
PT_MANAGED=0   # 1 = the server certificate is the provisioner's to choose and renew
if [ "$PT_ACME" = 1 ] && pt_own_leaf; then
  pt_acme_fetch
fi
if ! sudo test -e "$CERT" && ! sudo test -e "$KEY"; then
  if pt_own_ca || pt_may_create_ca; then
    PT_MANAGED=1
    PT_ACTION=own
    if pt_acme_usable; then PT_ACTION=acme; fi
  elif pt_has_issuing; then
    PT_ACTION=issuing
  else
    echo "ERROR: $CA_CRT was not created by the provisioner and there is no $ISS_CRT to sign with; put platform.crt and platform.key in place, or remove $CA_CRT" >&2
    exit 1
  fi
elif ! sudo test -s "$CERT" || ! sudo test -s "$KEY"; then
  echo "ERROR: both $CERT and $KEY must exist" >&2
  exit 1
elif pt_own_leaf; then
  if pt_own_ca || pt_may_create_ca; then
    PT_MANAGED=1
    if pt_acme_usable; then
      # Publicly trusted certificate available: serve it (once per new certificate).
      [ "$(pt_fp "$CERT")" = "$(pt_fp "$ACME_CRT")" ] || PT_ACTION=acme
    elif ! pt_own_ca || ! pt_own_ca_fits || ! pt_signed_by_own_ca || ! pt_checkip || ! pt_valid_for "$CERT" "$PT_RENEW_SECS"; then
      # Migrates a self-signed certificate, follows a CA rotation, renews before expiry, and falls
      # back from an expiring Let's Encrypt certificate.
      PT_ACTION=own
    fi
  elif ! pt_checkip || ! pt_valid_for "$CERT" "$PT_RENEW_SECS"; then
    # An operator CA sits beside the provisioner's own self-signed certificate.
    PT_ACTION=self
  fi
elif sudo test -e "$CERT_MARKER"; then
  if pt_checkip; then
    sudo rm -f "$CERT_MARKER"
    echo "the Nginx certificate was replaced by the operator; it is no longer managed by the provisioner"
  else
    echo "ERROR: the Nginx certificate was replaced and does not contain the configured IP SAN; refusing to overwrite it" >&2
    exit 1
  fi
elif ! pt_checkip; then
  echo "ERROR: the existing Nginx certificate does not contain the configured IP SAN" >&2
  exit 1
elif ! pt_valid_for "$CERT" "$PT_RENEW_SECS"; then
  if ! pt_has_issuing; then
    echo "WARNING: the operator-supplied $CERT expires in $(pt_days_left "$CERT") days and there is no issuing CA ($ISS_CRT) to renew it with" >&2
  elif [ "$(pt_days_left "$ISS_CRT")" -lt 30 ]; then
    echo "WARNING: $CERT is due for renewal but the issuing CA $ISS_CRT expires in $(pt_days_left "$ISS_CRT") days; create a new issuing CA" >&2
  else
    PT_ACTION=issuing
  fi
fi
if [ "$PT_MANAGED" = 1 ] && ! { pt_own_ca && pt_own_ca_fits; }; then
  pt_create_ca
fi
case "$PT_ACTION" in
  none) ;;
  acme) pt_use_acme ;;
  *) pt_issue_leaf "$PT_ACTION" ;;
esac
# The CA clients may import is published at http(s)://<site>/platform-ca.crt (certificate only).
if sudo test -s "$CA_CRT" && ! sudo grep -q 'PRIVATE KEY' "$CA_CRT"; then
  sudo install -d -m 755 "$PUBLIC_DIR"
  if ! sudo cmp -s "$CA_CRT" "$PUBLIC_DIR/platform-ca.crt"; then sudo install -m 644 "$CA_CRT" "$PUBLIC_DIR/platform-ca.crt"; fi
fi
# --- end platform TLS ---

if [ -e "$CONFIG" ] && ! sudo grep -Fxq '# Managed by remote-cluster-provisioner.' "$CONFIG"; then
  echo "ERROR: refusing to replace unmanaged Nginx config $CONFIG" >&2
  exit 1
fi
TMP_CONFIG=$(mktemp)
cat > "$TMP_CONFIG" <<'REMOTE_CLUSTER_NGINX_EOF'
# Managed by remote-cluster-provisioner.
map $http_upgrade $ml_connection_upgrade {
    default upgrade;
    ''      close;
}

server {
    listen 80;
    server_name 198.51.100.231;
    # Let's Encrypt validates the site IP here (http-01) before it issues the HTTPS certificate.
    location ^~ /.well-known/acme-challenge/ {
        root /var/lib/cnlab-provisioner/acme-webroot;
        default_type text/plain;
    }
    # The platform CA, for clients that cannot use a public certificate (private site IPs).
    location = /platform-ca.crt {
        root /var/lib/cnlab-provisioner/public;
        default_type application/x-x509-ca-cert;
    }
    location / { return 308 https://198.51.100.231$request_uri; }
}

server {
    listen 443 ssl;
    server_name 198.51.100.231;
    ssl_certificate /etc/nginx/tls/platform.crt;
    ssl_certificate_key /etc/nginx/tls/platform.key;
    ssl_protocols TLSv1.2 TLSv1.3;
    proxy_http_version 1.1;
    proxy_set_header Host $http_host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $remote_addr;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_set_header X-Forwarded-Host $http_host;
    proxy_set_header X-Forwarded-Port $server_port;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection $ml_connection_upgrade;
    proxy_connect_timeout 10s;
    proxy_read_timeout 3600s;
    proxy_send_timeout 3600s;
    client_max_body_size 50m;
    large_client_header_buffers 4 16k;

    location = /platform-ca.crt {
        root /var/lib/cnlab-provisioner/public;
        default_type application/x-x509-ca-cert;
    }
    location = /api { return 308 /api/; }
    location ^~ /api/ {
        proxy_pass http://198.51.100.232:30082/;
        proxy_cookie_path / /api/;
        proxy_redirect default;
        proxy_redirect ~^(/(?!/).*)$ /api$1;
        proxy_buffering off;
        proxy_cache off;
    }
    location ^~ /realms/ { proxy_pass http://198.51.100.232:30090; }
    location ^~ /resources/ { proxy_pass http://198.51.100.232:30090; }
    location = /hub { return 302 /hub/; }
    location ^~ /hub/ {
        proxy_pass http://198.51.100.232:30080;
        proxy_buffering off;
    }
    location ^~ /user/ {
        proxy_pass http://198.51.100.232:30080;
        proxy_buffering off;
    }
    location ^~ /services/ {
        proxy_pass http://198.51.100.232:30080;
        proxy_buffering off;
    }
    location / { proxy_pass http://198.51.100.232:30083; }
}

server {
    listen 8443 ssl;
    server_name 198.51.100.231;
    ssl_certificate /etc/nginx/tls/platform.crt;
    ssl_certificate_key /etc/nginx/tls/platform.key;
    ssl_protocols TLSv1.2 TLSv1.3;
    proxy_http_version 1.1;
    proxy_set_header Host $http_host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $remote_addr;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_set_header X-Forwarded-Host $http_host;
    proxy_set_header X-Forwarded-Port $server_port;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection $ml_connection_upgrade;
    proxy_connect_timeout 10s;
    proxy_read_timeout 3600s;
    proxy_send_timeout 3600s;
    auth_basic off;
    location / { proxy_pass http://198.51.100.232:30802; }
}

server {
    listen 8444 ssl;
    server_name 198.51.100.231;
    ssl_certificate /etc/nginx/tls/platform.crt;
    ssl_certificate_key /etc/nginx/tls/platform.key;
    ssl_protocols TLSv1.2 TLSv1.3;
    proxy_http_version 1.1;
    proxy_set_header Host $http_host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $remote_addr;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_set_header X-Forwarded-Host $http_host;
    proxy_set_header X-Forwarded-Port $server_port;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection $ml_connection_upgrade;
    proxy_connect_timeout 10s;
    proxy_read_timeout 3600s;
    proxy_send_timeout 3600s;
    client_max_body_size 0;
    proxy_request_buffering off;
    proxy_buffering off;
    location / { proxy_pass http://198.51.100.232:30728; }
}

server {
    listen 8445 ssl;
    server_name 198.51.100.231;
    ssl_certificate /etc/nginx/tls/platform.crt;
    ssl_certificate_key /etc/nginx/tls/platform.key;
    ssl_protocols TLSv1.2 TLSv1.3;
    proxy_http_version 1.1;
    proxy_set_header Host $http_host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $remote_addr;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_set_header X-Forwarded-Host $http_host;
    proxy_set_header X-Forwarded-Port $server_port;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection $ml_connection_upgrade;
    proxy_connect_timeout 10s;
    proxy_read_timeout 3600s;
    proxy_send_timeout 3600s;
    auth_basic off;
    location / { proxy_pass http://198.51.100.232:32300; }
}

server {
    listen 8446 ssl;
    server_name 198.51.100.231;
    ssl_certificate /etc/nginx/tls/platform.crt;
    ssl_certificate_key /etc/nginx/tls/platform.key;
    ssl_protocols TLSv1.2 TLSv1.3;
    proxy_http_version 1.1;
    proxy_set_header Host $http_host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $remote_addr;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_set_header X-Forwarded-Host $http_host;
    proxy_set_header X-Forwarded-Port $server_port;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection $ml_connection_upgrade;
    proxy_connect_timeout 10s;
    proxy_read_timeout 3600s;
    proxy_send_timeout 3600s;
    auth_basic off;
    location / { proxy_pass http://198.51.100.232:30828; }
}

server {
    listen 8447 ssl;
    server_name 198.51.100.231;
    ssl_certificate /etc/nginx/tls/platform.crt;
    ssl_certificate_key /etc/nginx/tls/platform.key;
    ssl_protocols TLSv1.2 TLSv1.3;
    proxy_http_version 1.1;
    proxy_set_header Host $http_host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $remote_addr;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_set_header X-Forwarded-Host $http_host;
    proxy_set_header X-Forwarded-Port $server_port;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection $ml_connection_upgrade;
    proxy_connect_timeout 10s;
    proxy_read_timeout 3600s;
    proxy_send_timeout 3600s;
    auth_basic off;
    location / { proxy_pass http://198.51.100.232:31901; }
}

server {
    listen 8448 ssl;
    server_name 198.51.100.231;
    ssl_certificate /etc/nginx/tls/platform.crt;
    ssl_certificate_key /etc/nginx/tls/platform.key;
    ssl_protocols TLSv1.2 TLSv1.3;
    proxy_http_version 1.1;
    proxy_set_header Host $http_host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $remote_addr;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_set_header X-Forwarded-Host $http_host;
    proxy_set_header X-Forwarded-Port $server_port;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection $ml_connection_upgrade;
    proxy_connect_timeout 10s;
    proxy_read_timeout 3600s;
    proxy_send_timeout 3600s;
    auth_basic off;
    location / { proxy_pass http://198.51.100.232:31004; }
}

server {
    listen 8450 ssl;
    server_name 198.51.100.231;
    ssl_certificate /etc/nginx/tls/platform.crt;
    ssl_certificate_key /etc/nginx/tls/platform.key;
    ssl_protocols TLSv1.2 TLSv1.3;
    proxy_http_version 1.1;
    proxy_set_header Host $http_host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $remote_addr;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_set_header X-Forwarded-Host $http_host;
    proxy_set_header X-Forwarded-Port $server_port;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection $ml_connection_upgrade;
    proxy_connect_timeout 10s;
    proxy_read_timeout 3600s;
    proxy_send_timeout 3600s;
    auth_basic off;
    location / { proxy_pass http://198.51.100.232:30090; }
}

REMOTE_CLUSTER_NGINX_EOF
sudo install -m 644 "$TMP_CONFIG" "$CONFIG"
rm -f "$TMP_CONFIG"
if [ -L /etc/nginx/sites-enabled/default ] &&
   [ "$(readlink -f /etc/nginx/sites-enabled/default)" = /etc/nginx/sites-available/default ]; then
  sudo rm /etc/nginx/sites-enabled/default
fi
sudo nginx -t
sudo systemctl enable --now nginx
sudo systemctl reload nginx
CNLAB_STEP_EOF
}

step_firewall() {
cat <<'CNLAB_STEP_EOF'
set -eu
if ! command -v ufw >/dev/null 2>&1; then
  echo "UFW is not installed; skipping provisioner firewall rules"
else
  STATUS=$(sudo -n ufw status | awk 'NR == 1 {print $2}')
  if [ "$STATUS" = active ]; then
    sudo ufw allow 80/tcp comment 'cnlab-provisioner' >/dev/null
    sudo ufw allow 443/tcp comment 'cnlab-provisioner' >/dev/null
    sudo ufw allow 8443:8448/tcp comment 'cnlab-provisioner' >/dev/null
    sudo ufw allow 8450/tcp comment 'cnlab-provisioner' >/dev/null
  else
    echo "UFW is not active; skipping provisioner firewall rules"
  fi
fi

CNLAB_STEP_EOF
}

step_tls() {
cat <<'CNLAB_STEP_EOF'
set -eu
if ! sudo test -f '/etc/nginx/conf.d/remote-cluster-provisioner.conf'; then
  exit 0
fi
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
cat > "$TMP/renew.sh" <<'CNLAB_PLATFORM_TLS_EOF'
#!/bin/bash
# Managed by remote-cluster-provisioner: renews the platform HTTPS certificate of this site.
# Run by cnlab-platform-tls.timer (every 6 hours) and by the controller. Safe to run by hand.
set -euo pipefail
exec 9>"${PT_LOCK:-/run/cnlab-platform-tls.lock}"
flock 9
RENEWED=0
if ! sudo test -f '/etc/nginx/conf.d/remote-cluster-provisioner.conf'; then
  echo "the provisioner's Nginx edge proxy is not installed here; nothing to do"
  exit 0
fi
# --- platform TLS, managed by remote-cluster-provisioner ---
TLS_DIR=/etc/nginx/tls
CERT=$TLS_DIR/platform.crt
KEY=$TLS_DIR/platform.key
CERT_MARKER=$TLS_DIR/.remote-cluster-provisioner-selfsigned
CA_CRT=$TLS_DIR/platform-ca.crt
CA_KEY=$TLS_DIR/platform-ca.key
CA_MARKER=$TLS_DIR/.remote-cluster-provisioner-ca
ISS_CRT=$TLS_DIR/platform-issuing-ca.crt
ISS_KEY=$TLS_DIR/platform-issuing-ca.key
PT_SITE_IP=198.51.100.231
PT_RENEW_SECS=2592000
PT_LEAF_DAYS=365
PT_CA_DAYS=3650
PT_CA_ROTATE_SECS=34128000
# Publicly trusted certificate (Let's Encrypt, IP address, ~6 days) when the site IP is public:
# browsers then need no import at all. Any ACME failure only means the platform-CA certificate stays.
PT_ACME=1
PT_ACME_SERVER='https://acme.sentinel.invalid/directory'
PT_ACME_RENEW_SECS=259200
CNLAB_DIR=/var/lib/cnlab-provisioner
ACME_DIR=$CNLAB_DIR/acme
ACME_WEBROOT=$CNLAB_DIR/acme-webroot
PUBLIC_DIR=$CNLAB_DIR/public
ACME_CRT=$ACME_DIR/certificates/$PT_SITE_IP.crt
ACME_KEY=$ACME_DIR/certificates/$PT_SITE_IP.key
LEGO=/usr/local/libexec/cnlab-platform-tls/lego-v4.35.2
RENEWED=${RENEWED:-0}

# Checks only below (they run in if-conditions, where set -e is off).
pt_fp() { local f; f=$(sudo openssl x509 -in "$1" -noout -fingerprint -sha256 2>/dev/null) || return 1; echo "${f#*=}"; }
pt_own_ca() {
  sudo test -s "$CA_CRT" && sudo test -s "$CA_KEY" && sudo test -s "$CA_MARKER" &&
    [ "$(sudo awk 'NR==1{print $1}' "$CA_MARKER")" = "$(pt_fp "$CA_CRT")" ]
}
# The provisioner may write the CA when there is none, or when its own earlier write was interrupted.
pt_may_create_ca() {
  { ! sudo test -e "$CA_CRT" && ! sudo test -e "$CA_KEY"; } ||
    { sudo test -e "$CA_MARKER" && { ! sudo test -e "$CA_CRT" || ! sudo test -e "$CA_KEY"; }; }
}
pt_own_ca_fits() {
  [ "$(sudo awk 'NR==1{print $2}' "$CA_MARKER")" = "$PT_SITE_IP" ] &&
    sudo openssl x509 -in "$CA_CRT" -noout -checkend "$PT_CA_ROTATE_SECS" >/dev/null 2>&1
}
pt_own_leaf() { sudo test -s "$CERT_MARKER" && [ "$(sudo cat "$CERT_MARKER")" = "$(pt_fp "$CERT")" ]; }
pt_has_issuing() { sudo test -s "$ISS_CRT" && sudo test -s "$ISS_KEY"; }
pt_checkip() { sudo openssl x509 -in "$CERT" -noout -checkip "$PT_SITE_IP" 2>/dev/null | grep -q 'does match'; }
pt_valid_for() { sudo openssl x509 -in "$1" -noout -checkend "$2" >/dev/null 2>&1; }
pt_signed_by_own_ca() { sudo openssl verify -CAfile "$CA_CRT" "$CERT" >/dev/null 2>&1; }
# A Let's Encrypt certificate that covers the site IP, matches its key and is valid for another day.
pt_acme_usable() {
  [ "$PT_ACME" = 1 ] && sudo test -s "$ACME_CRT" && sudo test -s "$ACME_KEY" &&
    pt_valid_for "$ACME_CRT" 86400 &&
    sudo openssl x509 -in "$ACME_CRT" -noout -checkip "$PT_SITE_IP" 2>/dev/null | grep -q 'does match' &&
    [ "$(sudo openssl x509 -in "$ACME_CRT" -noout -pubkey 2>/dev/null)" = "$(sudo openssl pkey -in "$ACME_KEY" -pubout 2>/dev/null)" ]
}
pt_days_left() {
  local end
  end=$(sudo openssl x509 -in "$1" -noout -enddate | cut -d= -f2)
  echo $(( ($(date -d "$end" +%s) - $(date +%s)) / 86400 ))
}

# Actions below (always called as plain statements, so set -e stops on any failure).
pt_create_ca() {
  local w
  w=$(sudo mktemp -d "$TLS_DIR/.work.XXXXXX")
  printf '%s\n' 'basicConstraints=critical,CA:TRUE,pathlen:0' 'keyUsage=critical,keyCertSign,cRLSign' \
    "nameConstraints=critical,permitted;IP:$PT_SITE_IP/255.255.255.255" 'subjectKeyIdentifier=hash' |
    sudo tee "$w/ext" >/dev/null
  sudo openssl req -new -nodes -newkey rsa:3072 -keyout "$w/ca.key" -out "$w/ca.csr" \
    -subj "/O=remote-cluster-provisioner/CN=ML Platform CA $PT_SITE_IP" 2>/dev/null
  sudo openssl x509 -req -in "$w/ca.csr" -signkey "$w/ca.key" -days "$PT_CA_DAYS" -sha256 \
    -set_serial "0x$(openssl rand -hex 16)" -extfile "$w/ext" -out "$w/ca.crt" 2>/dev/null
  if sudo test -s "$CA_CRT"; then sudo cp -p "$CA_CRT" "$CA_CRT.prev"; fi
  # The marker goes first: if this is interrupted, the next run may finish the job.
  echo "$(pt_fp "$w/ca.crt") $PT_SITE_IP" | sudo tee "$CA_MARKER" >/dev/null
  sudo install -m 600 "$w/ca.key" "$CA_KEY"
  sudo install -m 644 "$w/ca.crt" "$CA_CRT"
  sudo rm -rf "$w"
  echo "created the platform CA $CA_CRT (valid $PT_CA_DAYS days, limited to $PT_SITE_IP)"
}

# pt_issue_leaf own|issuing|self: new key + server certificate, verified, then installed (old pair kept as .prev).
pt_issue_leaf() {
  local w san days left
  w=$(sudo mktemp -d "$TLS_DIR/.work.XXXXXX")
  san="IP:$PT_SITE_IP"
  days=$PT_LEAF_DAYS
  if [ "$1" = issuing ]; then
    # Keep the operator certificate's names: the issuing CA is limited to them.
    san=$(sudo openssl x509 -in "$CERT" -noout -ext subjectAltName 2>/dev/null | tail -n +2 |
      sed 's/IP Address:/IP:/g; s/^[[:space:]]*//; s/,[[:space:]]*/,/g')
    [ -n "$san" ] || san="IP:$PT_SITE_IP"
    left=$(pt_days_left "$ISS_CRT")
    [ "$days" -lt "$left" ] || days=$((left - 1))
  fi
  printf '%s\n' 'basicConstraints=critical,CA:FALSE' 'keyUsage=critical,digitalSignature,keyEncipherment' \
    'extendedKeyUsage=serverAuth' "subjectAltName=$san" 'subjectKeyIdentifier=hash' | sudo tee "$w/ext" >/dev/null
  sudo openssl req -new -nodes -newkey rsa:3072 -keyout "$w/key" -out "$w/csr" -subj "/CN=$PT_SITE_IP" 2>/dev/null
  case "$1" in
    own)
      echo 'authorityKeyIdentifier=keyid' | sudo tee -a "$w/ext" >/dev/null
      sudo openssl x509 -req -in "$w/csr" -CA "$CA_CRT" -CAkey "$CA_KEY" -set_serial "0x$(openssl rand -hex 16)" \
        -days "$days" -sha256 -extfile "$w/ext" -out "$w/crt" 2>/dev/null
      sudo openssl verify -CAfile "$CA_CRT" "$w/crt" >/dev/null
      sudo cp "$w/crt" "$w/chain" ;;
    issuing)
      echo 'authorityKeyIdentifier=keyid' | sudo tee -a "$w/ext" >/dev/null
      sudo openssl x509 -req -in "$w/csr" -CA "$ISS_CRT" -CAkey "$ISS_KEY" -set_serial "0x$(openssl rand -hex 16)" \
        -days "$days" -sha256 -extfile "$w/ext" -out "$w/crt" 2>/dev/null
      sudo openssl verify -CAfile "$CA_CRT" -untrusted "$ISS_CRT" "$w/crt" >/dev/null
      sudo sh -c "cat '$w/crt' '$ISS_CRT' > '$w/chain'" ;;
    self)
      sudo openssl x509 -req -in "$w/csr" -signkey "$w/key" -set_serial "0x$(openssl rand -hex 16)" \
        -days "$days" -sha256 -extfile "$w/ext" -out "$w/crt" 2>/dev/null
      sudo cp "$w/crt" "$w/chain" ;;
  esac
  sudo openssl x509 -in "$w/crt" -noout -checkip "$PT_SITE_IP" | grep -q 'does match'
  if sudo test -s "$CERT" && sudo test -s "$KEY"; then
    sudo cp -p "$CERT" "$CERT.prev"
    sudo cp -p "$KEY" "$KEY.prev"
    sudo rm -f "$CERT_MARKER.prev"
    if sudo test -e "$CERT_MARKER"; then sudo cp -p "$CERT_MARKER" "$CERT_MARKER.prev"; fi
  fi
  sudo install -m 600 "$w/key" "$KEY"
  sudo install -m 644 "$w/chain" "$CERT"
  if [ "$1" = issuing ]; then
    sudo rm -f "$CERT_MARKER"
  else
    pt_fp "$CERT" | sudo tee "$CERT_MARKER" >/dev/null
  fi
  sudo rm -rf "$w"
  RENEWED=1
  echo "issued $CERT for $san (signed by: $1, valid $days days)"
}

# pt_acme_fetch gets a new Let's Encrypt certificate when the current one is missing or due. It never
# fails the script: every error is logged, counted, and retried later (after 6 h, then once a day).
pt_acme_failed() {
  local n
  n=$(sudo cat "$ACME_DIR/failures" 2>/dev/null || echo 0)
  sudo install -d -m 700 "$ACME_DIR"
  echo $((n + 1)) | sudo tee "$ACME_DIR/failures" >/dev/null
  echo "WARNING: no publicly trusted certificate ($1); the platform-CA certificate stays in use" >&2
}
pt_acme_fetch() {
  local fails wait arch sum tmp out
  if sudo test -s "$ACME_CRT" && pt_valid_for "$ACME_CRT" "$PT_ACME_RENEW_SECS"; then
    return 0
  fi
  fails=$(sudo cat "$ACME_DIR/failures" 2>/dev/null || echo 0)
  if [ "$fails" -gt 0 ] 2>/dev/null; then
    wait=21600
    [ "$fails" -lt 3 ] || wait=86400
    if [ $(( $(date +%s) - $(sudo stat -c %Y "$ACME_DIR/failures") )) -lt "$wait" ]; then
      echo "Let's Encrypt: $fails failed attempt(s); next try after ${wait}s"
      return 0
    fi
  fi
  if ! sudo test -x "$LEGO"; then
    case "$(uname -m)" in
      x86_64) arch=amd64; sum=ee5be4bf457de8e3efa86a51651c75c87f0ee0e4e9f3ae14f6034d68365770f3 ;;
      aarch64|arm64) arch=arm64; sum=e1f153179098d27ce044aaaa168c0e323d50ae71b0f1a147aa8ae49ac6b14d89 ;;
      *) pt_acme_failed "no lego build for $(uname -m)"; return 0 ;;
    esac
    tmp=$(mktemp -d)
    if curl -fsSL --retry 3 --max-time 180 -o "$tmp/lego.tgz" \
         "https://github.com/go-acme/lego/releases/download/v4.35.2/lego_v4.35.2_linux_$arch.tar.gz" &&
       echo "$sum  $tmp/lego.tgz" | sha256sum -c --status &&
       tar -xzf "$tmp/lego.tgz" -C "$tmp" lego &&
       sudo install -D -m 755 "$tmp/lego" "$LEGO"; then
      echo "installed lego v4.35.2"
    else
      rm -rf "$tmp"
      pt_acme_failed "could not download or verify lego v4.35.2"
      return 0
    fi
    rm -rf "$tmp"
  fi
  sudo install -d -m 700 "$ACME_DIR"
  sudo install -d -m 755 "$ACME_WEBROOT"
  if out=$(sudo timeout 300 "$LEGO" --accept-tos --server "$PT_ACME_SERVER" --path "$ACME_DIR" --key-type ec256 \
             --domains "$PT_SITE_IP" --disable-cn --http --http.webroot "$ACME_WEBROOT" run --profile shortlived 2>&1); then
    if pt_acme_usable; then
      sudo rm -f "$ACME_DIR/failures"
      echo "Let's Encrypt: obtained a certificate for $PT_SITE_IP"
    else
      pt_acme_failed "lego succeeded but $ACME_CRT is missing or unusable"
    fi
  else
    printf '%s\n' "$out" | tail -n 5 >&2
    pt_acme_failed "Let's Encrypt could not validate http://$PT_SITE_IP/ (the IP must be reachable from the internet on port 80)"
  fi
}

# pt_use_acme serves the Let's Encrypt certificate (old pair kept as .prev).
pt_use_acme() {
  if sudo test -s "$CERT" && sudo test -s "$KEY"; then
    sudo cp -p "$CERT" "$CERT.prev"
    sudo cp -p "$KEY" "$KEY.prev"
    sudo rm -f "$CERT_MARKER.prev"
    if sudo test -e "$CERT_MARKER"; then sudo cp -p "$CERT_MARKER" "$CERT_MARKER.prev"; fi
  fi
  sudo install -m 600 "$ACME_KEY" "$KEY"
  sudo install -m 644 "$ACME_CRT" "$CERT"
  pt_fp "$CERT" | sudo tee "$CERT_MARKER" >/dev/null
  RENEWED=1
  echo "serving the Let's Encrypt certificate for $PT_SITE_IP (expires $(sudo openssl x509 -in "$CERT" -noout -enddate | cut -d= -f2))"
}

# pt_restore_prev puts the previous server certificate back (when Nginx rejects the new one).
pt_restore_prev() {
  if sudo test -s "$CERT.prev" && sudo test -s "$KEY.prev"; then
    sudo cp -p "$CERT.prev" "$CERT"
    sudo cp -p "$KEY.prev" "$KEY"
    sudo rm -f "$CERT_MARKER"
    if sudo test -e "$CERT_MARKER.prev"; then sudo cp -p "$CERT_MARKER.prev" "$CERT_MARKER"; fi
    echo "restored the previous $CERT" >&2
  fi
}

PT_ACTION=none
PT_MANAGED=0   # 1 = the server certificate is the provisioner's to choose and renew
if [ "$PT_ACME" = 1 ] && pt_own_leaf; then
  pt_acme_fetch
fi
if ! sudo test -e "$CERT" && ! sudo test -e "$KEY"; then
  if pt_own_ca || pt_may_create_ca; then
    PT_MANAGED=1
    PT_ACTION=own
    if pt_acme_usable; then PT_ACTION=acme; fi
  elif pt_has_issuing; then
    PT_ACTION=issuing
  else
    echo "ERROR: $CA_CRT was not created by the provisioner and there is no $ISS_CRT to sign with; put platform.crt and platform.key in place, or remove $CA_CRT" >&2
    exit 1
  fi
elif ! sudo test -s "$CERT" || ! sudo test -s "$KEY"; then
  echo "ERROR: both $CERT and $KEY must exist" >&2
  exit 1
elif pt_own_leaf; then
  if pt_own_ca || pt_may_create_ca; then
    PT_MANAGED=1
    if pt_acme_usable; then
      # Publicly trusted certificate available: serve it (once per new certificate).
      [ "$(pt_fp "$CERT")" = "$(pt_fp "$ACME_CRT")" ] || PT_ACTION=acme
    elif ! pt_own_ca || ! pt_own_ca_fits || ! pt_signed_by_own_ca || ! pt_checkip || ! pt_valid_for "$CERT" "$PT_RENEW_SECS"; then
      # Migrates a self-signed certificate, follows a CA rotation, renews before expiry, and falls
      # back from an expiring Let's Encrypt certificate.
      PT_ACTION=own
    fi
  elif ! pt_checkip || ! pt_valid_for "$CERT" "$PT_RENEW_SECS"; then
    # An operator CA sits beside the provisioner's own self-signed certificate.
    PT_ACTION=self
  fi
elif sudo test -e "$CERT_MARKER"; then
  if pt_checkip; then
    sudo rm -f "$CERT_MARKER"
    echo "the Nginx certificate was replaced by the operator; it is no longer managed by the provisioner"
  else
    echo "ERROR: the Nginx certificate was replaced and does not contain the configured IP SAN; refusing to overwrite it" >&2
    exit 1
  fi
elif ! pt_checkip; then
  echo "ERROR: the existing Nginx certificate does not contain the configured IP SAN" >&2
  exit 1
elif ! pt_valid_for "$CERT" "$PT_RENEW_SECS"; then
  if ! pt_has_issuing; then
    echo "WARNING: the operator-supplied $CERT expires in $(pt_days_left "$CERT") days and there is no issuing CA ($ISS_CRT) to renew it with" >&2
  elif [ "$(pt_days_left "$ISS_CRT")" -lt 30 ]; then
    echo "WARNING: $CERT is due for renewal but the issuing CA $ISS_CRT expires in $(pt_days_left "$ISS_CRT") days; create a new issuing CA" >&2
  else
    PT_ACTION=issuing
  fi
fi
if [ "$PT_MANAGED" = 1 ] && ! { pt_own_ca && pt_own_ca_fits; }; then
  pt_create_ca
fi
case "$PT_ACTION" in
  none) ;;
  acme) pt_use_acme ;;
  *) pt_issue_leaf "$PT_ACTION" ;;
esac
# The CA clients may import is published at http(s)://<site>/platform-ca.crt (certificate only).
if sudo test -s "$CA_CRT" && ! sudo grep -q 'PRIVATE KEY' "$CA_CRT"; then
  sudo install -d -m 755 "$PUBLIC_DIR"
  if ! sudo cmp -s "$CA_CRT" "$PUBLIC_DIR/platform-ca.crt"; then sudo install -m 644 "$CA_CRT" "$PUBLIC_DIR/platform-ca.crt"; fi
fi
# --- end platform TLS ---

if [ "$RENEWED" = 1 ]; then
  if ! sudo nginx -t; then
    pt_restore_prev
    echo "ERROR: Nginx rejected the new certificate; the previous one was restored" >&2
    exit 1
  fi
  sudo systemctl reload nginx
  echo "the Nginx edge proxy now serves the new certificate"
fi
CNLAB_PLATFORM_TLS_EOF
cat > "$TMP/service" <<'CNLAB_PLATFORM_TLS_EOF'
# Managed by remote-cluster-provisioner.
[Unit]
Description=Renew the platform HTTPS certificate (remote-cluster-provisioner)
After=network-online.target nginx.service
Wants=network-online.target

[Service]
Type=oneshot
ExecStart=/usr/local/libexec/cnlab-platform-tls/renew.sh
CNLAB_PLATFORM_TLS_EOF
cat > "$TMP/timer" <<'CNLAB_PLATFORM_TLS_EOF'
# Managed by remote-cluster-provisioner.
[Unit]
Description=Renew the platform HTTPS certificate every 6 hours

[Timer]
OnBootSec=2min
OnCalendar=*-*-* 00/6:00:00
RandomizedDelaySec=20m
Persistent=true

[Install]
WantedBy=timers.target
CNLAB_PLATFORM_TLS_EOF
CHANGED=0
put() {
  if ! sudo cmp -s "$1" "$2"; then
    sudo install -D -m "$3" "$1" "$2"
    CHANGED=1
  fi
}
put "$TMP/renew.sh" /usr/local/libexec/cnlab-platform-tls/renew.sh 755
put "$TMP/service" /etc/systemd/system/cnlab-platform-tls.service 644
put "$TMP/timer" /etc/systemd/system/cnlab-platform-tls.timer 644
if [ "$CHANGED" = 1 ]; then
  sudo systemctl daemon-reload
fi
sudo systemctl enable cnlab-platform-tls.timer >/dev/null 2>&1
if [ "$CHANGED" = 1 ]; then
  sudo systemctl restart cnlab-platform-tls.timer
else
  sudo systemctl start cnlab-platform-tls.timer
fi
if ! sudo systemctl start cnlab-platform-tls.service; then
  sudo journalctl -u cnlab-platform-tls.service -n 40 --no-pager -o cat 2>/dev/null || true
  exit 1
fi
CNLAB_STEP_EOF
}

step_configmap() {
cat <<'CNLAB_STEP_EOF'
set -eu
CA=/etc/nginx/tls/platform-ca.crt
W=$(mktemp -d)
trap 'rm -rf "$W"' EXIT
BUNDLE=""
for f in /etc/ssl/certs/ca-certificates.crt /etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem; do
  if [ -s "$f" ]; then BUNDLE=$f; break; fi
done
if [ -z "$BUNDLE" ]; then
  echo "ERROR: no system CA bundle found on the control-plane host" >&2
  exit 1
fi
if sudo test -f "$CA" && sudo grep -q 'BEGIN CERTIFICATE' "$CA" && ! sudo grep -q 'PRIVATE KEY' "$CA"; then
  SOURCE=nginx
  sudo cat "$CA" > "$W/ca.crt"
  { cat "$BUNDLE"; echo; cat "$W/ca.crt"; } > "$W/ca-bundle.crt"
else
  SOURCE=system
  if sudo test -f "$CA"; then echo "WARNING: $CA is not used (no certificate in it, or it contains a private key)" >&2; fi
  cp "$BUNDLE" "$W/ca.crt"
  cp "$BUNDLE" "$W/ca-bundle.crt"
fi
SUM=$(cat "$W/ca.crt" "$W/ca-bundle.crt" | sha256sum | cut -c1-16)
for NS in ml-backend-system kube-system; do
  if ! kubectl get namespace "$NS" >/dev/null 2>&1; then
    kubectl create namespace "$NS"
  fi
  if OWNER=$(kubectl -n "$NS" get configmap platform-ca -o jsonpath='{.metadata.labels.app\.kubernetes\.io/managed-by}' 2>"$W/err"); then
    case "$OWNER" in
      remote-cluster-provisioner|platform-ca-sync) ;;
      *) echo "$NS: platform-ca was created by hand (managed-by='$OWNER'); leaving it alone"; continue ;;
    esac
  elif ! grep -q NotFound "$W/err"; then
    cat "$W/err" >&2
    exit 1
  fi
  kubectl -n "$NS" create configmap platform-ca \
      --from-file=ca.crt="$W/ca.crt" --from-file=ca-bundle.crt="$W/ca-bundle.crt" --dry-run=client -o yaml |
    kubectl label --local -f - app.kubernetes.io/managed-by=remote-cluster-provisioner -o yaml |
    kubectl annotate --local -f - cnlab.io/platform-ca-source="$SOURCE" cnlab.io/platform-ca-sha256="$SUM" -o yaml |
    kubectl apply --server-side --force-conflicts --field-manager=remote-cluster-provisioner -f - >/dev/null
  echo "$NS: platform-ca in sync (source $SOURCE, sha256 $SUM)"
done

# Node trust: only the platform CA itself (an empty file makes the nodes remove theirs).
: > "$W/node-ca.crt"
if [ "$SOURCE" = nginx ]; then cp "$W/ca.crt" "$W/node-ca.crt"; fi
cat > "$W/sync.sh" <<'CNLAB_NODE_TRUST_EOF'
#!/bin/sh
set -eu
CERTS_D=${HOST_CERTS_D:-/host-certs.d}
CA=${CONFIG_DIR:-/config}/ca.crt
F=cnlab-platform-ca.crt
sync_once() {
  for r in $REGISTRIES; do
    d="$CERTS_D/$r"
    if grep -q 'BEGIN CERTIFICATE' "$CA" 2>/dev/null; then
      if ! cmp -s "$CA" "$d/$F"; then
        mkdir -p "$d"
        cp "$CA" "$d/.$F.tmp"
        chmod 644 "$d/.$F.tmp"
        mv "$d/.$F.tmp" "$d/$F"
        echo "$(date -u +%FT%TZ) $NODE_NAME: installed $d/$F"
      fi
    elif [ -e "$d/$F" ]; then
      rm -f "$d/$F"
      rmdir "$d" 2>/dev/null || true
      echo "$(date -u +%FT%TZ) $NODE_NAME: removed $d/$F (no platform CA)"
    fi
  done
  touch /tmp/ready
}
NODE_NAME=${NODE_NAME:-$(hostname)}
if [ "${RUN_ONCE:-0}" = 1 ]; then sync_once; exit 0; fi
while true; do
  sync_once
  sleep 60
done
CNLAB_NODE_TRUST_EOF
kubectl -n kube-system create configmap platform-ca-node-trust \
    --from-file=ca.crt="$W/node-ca.crt" --from-file=sync.sh="$W/sync.sh" --dry-run=client -o yaml |
  kubectl label --local -f - app.kubernetes.io/managed-by=remote-cluster-provisioner -o yaml |
  kubectl apply --server-side --force-conflicts --field-manager=remote-cluster-provisioner -f - >/dev/null
cat <<'CNLAB_NODE_TRUST_EOF' | kubectl apply --server-side --force-conflicts --field-manager=remote-cluster-provisioner -f - >/dev/null
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: platform-ca-node-trust
  namespace: kube-system
  labels:
    app: platform-ca-node-trust
    app.kubernetes.io/managed-by: remote-cluster-provisioner
spec:
  selector:
    matchLabels:
      app: platform-ca-node-trust
  updateStrategy:
    type: RollingUpdate
    rollingUpdate:
      maxUnavailable: 10%
  template:
    metadata:
      labels:
        app: platform-ca-node-trust
    spec:
      tolerations:
        - operator: Exists
      priorityClassName: system-node-critical
      terminationGracePeriodSeconds: 2
      automountServiceAccountToken: false
      containers:
        - name: sync
          image: busybox:1.36
          command: ["/bin/sh", "/config/sync.sh"]
          env:
            - name: REGISTRIES
              value: "198.51.100.231:8444"
            - name: NODE_NAME
              valueFrom:
                fieldRef:
                  fieldPath: spec.nodeName
          readinessProbe:
            exec:
              command: ["test", "-f", "/tmp/ready"]
            periodSeconds: 30
          resources:
            requests:
              cpu: 1m
              memory: 4Mi
            limits:
              cpu: 50m
              memory: 16Mi
          securityContext:
            runAsUser: 0
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
          volumeMounts:
            - name: config
              mountPath: /config
              readOnly: true
            - name: certs-d
              mountPath: /host-certs.d
            - name: tmp
              mountPath: /tmp
      volumes:
        - name: config
          configMap:
            name: platform-ca-node-trust
        - name: certs-d
          hostPath:
            path: /etc/containers/certs.d
            type: DirectoryOrCreate
        - name: tmp
          emptyDir: {}
CNLAB_NODE_TRUST_EOF
echo "node trust: platform-ca-node-trust DaemonSet applied (registries: 198.51.100.231:8444, source $SOURCE)"
CNLAB_STEP_EOF
}

[ "$DRY_RUN" = 1 ] || sudo -v
run install "Installing Nginx, the edge proxy config and the platform certificate"
if [ "$FIREWALL" = 1 ]; then
  run firewall "Opening the edge proxy ports in UFW"
fi
run tls "Installing the renewal timer and running the first platform TLS pass"
if [ "$SYNC_K8S" = 1 ]; then
  run configmap "Writing the platform-ca ConfigMaps and node-trust DaemonSet"
fi

[ "$DRY_RUN" = 1 ] && exit 0
echo
echo "Done."
echo "  certificate: $(sudo openssl x509 -in /etc/nginx/tls/platform.crt -noout -issuer -enddate | tr '\n' ' ')"
echo "  platform CA for clients: http://$SITE_IP/platform-ca.crt"
echo "  renewal: systemctl list-timers cnlab-platform-tls.timer; journalctl -u cnlab-platform-tls.service"
