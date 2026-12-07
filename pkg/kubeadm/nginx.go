package kubeadm

import (
	"fmt"
	"net"
	"strings"
	"time"

	infrav1 "dcn.ssu.ac.kr/infra/api/v1"
	"dcn.ssu.ac.kr/infra/pkg/safety"
	sshhelper "dcn.ssu.ac.kr/infra/pkg/ssh"
)

const nginxManagedConfigPath = "/etc/nginx/conf.d/remote-cluster-provisioner.conf"

// nginxInstallMarker means the provisioner installed Nginx itself; nginxConfigMarker
// means it only added its config file to an Nginx the host already had
// (PreserveExisting). Either one lets RemoveEdgeProxy remove the provisioner's files.
const (
	nginxInstallMarker = "/var/lib/cnlab-provisioner/nginx-edge-proxy-managed"
	nginxConfigMarker  = "/var/lib/cnlab-provisioner/nginx-edge-proxy-config"
)

const nginxEdgeProxyConfigTemplate = `# Managed by remote-cluster-provisioner.
map $http_upgrade $ml_connection_upgrade {
    default upgrade;
    ''      close;
}

server {
    listen 80;
    server_name __SITE_IP__;
    return 308 https://__SITE_IP__$request_uri;
}

server {
    listen 443 ssl;
    server_name __SITE_IP__;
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

    location = /api { return 308 /api/; }
    location ^~ /api/ {
        proxy_pass http://__NODE_IP__:30082/;
        proxy_cookie_path / /api/;
        proxy_redirect default;
        proxy_redirect ~^(/(?!/).*)$ /api$1;
        proxy_buffering off;
        proxy_cache off;
    }
    location ^~ /realms/ { proxy_pass http://__NODE_IP__:30090; }
    location ^~ /resources/ { proxy_pass http://__NODE_IP__:30090; }
    location = /hub { return 302 /hub/; }
    location ^~ /hub/ {
        proxy_pass http://__NODE_IP__:30080;
        proxy_buffering off;
    }
    location ^~ /user/ {
        proxy_pass http://__NODE_IP__:30080;
        proxy_buffering off;
    }
    location ^~ /services/ {
        proxy_pass http://__NODE_IP__:30080;
        proxy_buffering off;
    }
    location / { proxy_pass http://__NODE_IP__:30083; }
}

server {
    listen 8443 ssl;
    server_name __SITE_IP__;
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
    location / { proxy_pass http://__NODE_IP__:30802; }
}

server {
    listen 8444 ssl;
    server_name __SITE_IP__;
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
    location / { proxy_pass http://__NODE_IP__:30728; }
}

server {
    listen 8445 ssl;
    server_name __SITE_IP__;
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
    location / { proxy_pass http://__NODE_IP__:32300; }
}

server {
    listen 8446 ssl;
    server_name __SITE_IP__;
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
    location / { proxy_pass http://__NODE_IP__:30828; }
}

server {
    listen 8447 ssl;
    server_name __SITE_IP__;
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
    location / { proxy_pass http://__NODE_IP__:31901; }
}

server {
    listen 8448 ssl;
    server_name __SITE_IP__;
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
    location / { proxy_pass http://__NODE_IP__:31004; }
}

server {
    listen 8450 ssl;
    server_name __SITE_IP__;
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
    location / { proxy_pass http://__NODE_IP__:30090; }
}
`

func nginxEdgeProxyConfig(siteIP, nodeIP string) (string, error) {
	siteIP, err := ipv4Address("spec.userFacingIP", siteIP)
	if err != nil {
		return "", err
	}
	nodeIP, err = ipv4Address("control-plane node IP", nodeIP)
	if err != nil {
		return "", err
	}
	config := strings.ReplaceAll(nginxEdgeProxyConfigTemplate, "__SITE_IP__", siteIP)
	return strings.ReplaceAll(config, "__NODE_IP__", nodeIP), nil
}

func nginxEdgeProxyPreflightStep() string {
	return `set -eu
if [ -e /var/lib/cnlab-provisioner/nginx-edge-proxy-managed ]; then
  exit 0
fi
if command -v nginx >/dev/null 2>&1 || [ -d /etc/nginx ]; then
  echo "ERROR: Nginx is already installed; refusing to replace host proxy configuration" >&2
  exit 1
fi
for port in 80 443 8443 8444 8445 8446 8447 8448 8450; do
  if sudo ss -H -ltn "sport = :$port" | grep -q .; then
    echo "ERROR: TCP port $port is already in use; refusing to configure the HTTPS proxy" >&2
    exit 1
  fi
done`
}

func ufwAllowRulesStep(rules ...string) string {
	var script strings.Builder
	script.WriteString(`set -eu
if ! command -v ufw >/dev/null 2>&1; then
  echo "UFW is not installed; skipping provisioner firewall rules"
else
  STATUS=$(sudo -n ufw status | awk 'NR == 1 {print $2}')
  if [ "$STATUS" = active ]; then
`)
	for _, rule := range rules {
		fmt.Fprintf(&script, "    sudo ufw %s comment 'cnlab-provisioner' >/dev/null\n", rule)
	}
	script.WriteString(`  else
    echo "UFW is not active; skipping provisioner firewall rules"
  fi
fi
`)
	return script.String()
}

// WorkspaceSSHNodePortFirewallStep permits native workspace SSH NodePorts when UFW is active.
func WorkspaceSSHNodePortFirewallStep() string {
	return ufwAllowRulesStep("allow 30000:32767/tcp")
}

// nginxCertScript ensures /etc/nginx/tls/platform.{crt,key} carry siteIP as an IP SAN.
// It generates a self-signed pair only when neither file exists (or when the pair is
// the provisioner's own and lacks the SAN); a pair supplied by the operator is never
// overwritten. The provisioner's own pair is also regenerated when it expires
// within nginxCertRenewBefore; generate_cert sets RENEWED=1.
func nginxCertScript(siteIP string) string {
	q := sshhelper.ShellQuote(siteIP)
	return fmt.Sprintf(`CERT=/etc/nginx/tls/platform.crt
KEY=/etc/nginx/tls/platform.key
CERT_MARKER=/etc/nginx/tls/.remote-cluster-provisioner-selfsigned
generate_cert() {
  TMP_CERT_DIR=$(mktemp -d)
  sudo openssl req -x509 -nodes -days 365 -newkey rsa:3072 \
    -keyout "$TMP_CERT_DIR/platform.key" \
    -out "$TMP_CERT_DIR/platform.crt" \
    -subj "/CN=%[1]s" \
    -addext "subjectAltName=IP:%[1]s"
  sudo install -m 600 "$TMP_CERT_DIR/platform.key" "$KEY"
  sudo install -m 644 "$TMP_CERT_DIR/platform.crt" "$CERT"
  FINGERPRINT=$(sudo openssl x509 -in "$CERT" -noout -fingerprint -sha256)
  FINGERPRINT=${FINGERPRINT#*=}
  printf '%%s\n' "$FINGERPRINT" | sudo tee "$CERT_MARKER" >/dev/null
  rm -f "$TMP_CERT_DIR/platform.key" "$TMP_CERT_DIR/platform.crt"
  rmdir "$TMP_CERT_DIR"
  RENEWED=1
}
if [ ! -e "$CERT" ] && [ ! -e "$KEY" ]; then
  generate_cert
elif [ -e "$CERT_MARKER" ]; then
  if [ ! -s "$CERT" ] || [ ! -s "$KEY" ]; then
    echo "ERROR: both /etc/nginx/tls/platform.crt and platform.key must exist" >&2
    exit 1
  fi
  CURRENT_FINGERPRINT=$(sudo openssl x509 -in "$CERT" -noout -fingerprint -sha256)
  CURRENT_FINGERPRINT=${CURRENT_FINGERPRINT#*=}
  GENERATED_FINGERPRINT=$(sudo cat "$CERT_MARKER")
  if [ "$CURRENT_FINGERPRINT" != "$GENERATED_FINGERPRINT" ]; then
    if sudo openssl x509 -in "$CERT" -noout -checkip %[2]s >/dev/null 2>&1; then
      sudo rm -f "$CERT_MARKER"
    else
      echo "ERROR: the Nginx certificate was replaced and does not contain the configured IP SAN; refusing to overwrite it" >&2
      exit 1
    fi
  elif ! sudo openssl x509 -in "$CERT" -noout -checkip %[2]s >/dev/null 2>&1; then
    generate_cert
  elif ! sudo openssl x509 -in "$CERT" -noout -checkend %[3]d >/dev/null 2>&1; then
    generate_cert
  fi
elif [ ! -s "$CERT" ] || [ ! -s "$KEY" ]; then
  echo "ERROR: both /etc/nginx/tls/platform.crt and platform.key must exist" >&2
  exit 1
elif ! sudo openssl x509 -in "$CERT" -noout -checkip %[2]s >/dev/null 2>&1; then
  echo "ERROR: the existing Nginx certificate does not contain the configured IP SAN" >&2
  exit 1
fi
`, siteIP, q, int(nginxCertRenewBefore.Seconds()))
}

// nginxCertRenewBefore is how long before expiry the provisioner's own self-signed
// certificate (valid 365 days) is regenerated.
const nginxCertRenewBefore = 30 * 24 * time.Hour

// nginxCertRenewStep regenerates the provisioner's own self-signed certificate when
// it is about to expire and reloads Nginx. It does nothing when the edge proxy is
// not installed or the certificate was supplied by the operator.
func nginxCertRenewStep(siteIP string) (string, error) {
	siteIP, err := ipv4Address("spec.userFacingIP", siteIP)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(`set -eu
RENEWED=0
if [ ! -e /etc/nginx/tls/.remote-cluster-provisioner-selfsigned ] || ! sudo test -f %s; then
  exit 0
fi
%s
if [ "$RENEWED" = 1 ]; then
  sudo nginx -t
  sudo systemctl reload nginx
  echo "renewed the Nginx edge proxy certificate"
fi`, sshhelper.ShellQuote(nginxManagedConfigPath), nginxCertScript(siteIP)), nil
}

// RenewEdgeProxyCert renews the provisioner's own self-signed edge proxy
// certificate when it expires within 30 days.
func RenewEdgeProxyCert(client *sshhelper.Client, siteIP string) error {
	step, err := nginxCertRenewStep(siteIP)
	if err != nil {
		return err
	}
	if output, err := runStep(client, step); err != nil {
		return sshhelper.StepError("renewing the Nginx edge proxy certificate", err, output)
	}
	return nil
}

func nginxEdgeProxyInstallStep(siteIP, nodeIP string) (string, error) {
	config, err := nginxEdgeProxyConfig(siteIP, nodeIP)
	if err != nil {
		return "", err
	}
	siteIP = net.ParseIP(siteIP).To4().String()

	return fmt.Sprintf(`set -eu
INSTALL_MARKER=/var/lib/cnlab-provisioner/nginx-edge-proxy-managed
CONFIG=%s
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

%s
if [ -e "$CONFIG" ] && ! sudo grep -Fxq '# Managed by remote-cluster-provisioner.' "$CONFIG"; then
  echo "ERROR: refusing to replace unmanaged Nginx config $CONFIG" >&2
  exit 1
fi
TMP_CONFIG=$(mktemp)
cat > "$TMP_CONFIG" <<'REMOTE_CLUSTER_NGINX_EOF'
%s
REMOTE_CLUSTER_NGINX_EOF
sudo install -m 644 "$TMP_CONFIG" "$CONFIG"
rm -f "$TMP_CONFIG"
if [ -L /etc/nginx/sites-enabled/default ] &&
   [ "$(readlink -f /etc/nginx/sites-enabled/default)" = /etc/nginx/sites-available/default ]; then
  sudo rm /etc/nginx/sites-enabled/default
fi
sudo nginx -t
sudo systemctl enable --now nginx
sudo systemctl reload nginx`,
		sshhelper.ShellQuote(nginxManagedConfigPath),
		nginxCertScript(siteIP),
		config), nil
}

// nginxSafeCheckFuncs defines the read-only checks PreserveExisting runs before it
// adds its config file to an Nginx the host already had. Every refusal carries
// safety.RefusedMarker so it surfaces as a SafetyRefused condition, not a retry.
const nginxSafeCheckFuncs = `cnlab_nginx_refuse() { echo "SAFETY-REFUSED: $*" >&2; exit 1; }
# Ports the edge proxy listens on must be free or already owned by Nginx itself.
cnlab_nginx_ports() {
  local port line
  for port in 80 443 8443 8444 8445 8446 8447 8448 8450; do
    line=$(sudo ss -H -ltnp "sport = :$port" 2>/dev/null || true)
    if [ -n "$line" ] && { [ "$1" = free ] || ! grep -q '"nginx"' <<<"$line"; }; then
      cnlab_nginx_refuse "TCP port $port is in use by another process; the HTTPS edge proxy needs it: $line"
    fi
  done
}
# The existing Nginx must be running with a valid config that loads conf.d/*.conf,
# and no existing server block may already answer for the user-facing IP.
cnlab_nginx_existing() {
  local out dump clash
  systemctl is-active --quiet nginx ||
    cnlab_nginx_refuse "Nginx is installed but not running; PreserveExisting does not start it — start nginx, then retry"
  out=$(sudo nginx -t 2>&1) ||
    cnlab_nginx_refuse "the host's Nginx config is already invalid (nginx -t), nothing was added: $out"
  dump=$(sudo nginx -T 2>/dev/null)
  grep -Eq '^[[:space:]]*include[[:space:]]+/etc/nginx/conf\.d/\*(\.conf)?[[:space:]]*;' <<<"$dump" ||
    cnlab_nginx_refuse "the host's Nginx config does not include /etc/nginx/conf.d/*.conf, so the provisioner's server blocks would not load"
  clash=$(awk -v ip="$SITE_IP" -v ours="$CONFIG" '
    /^# configuration file / { f = $4; sub(/:$/, "", f); next }
    f != ours && $1 == "server_name" {
      for (i = 2; i <= NF; i++) { t = $i; sub(/;$/, "", t); if (t == ip) { print f; exit } }
    }' <<<"$dump")
  [ -z "$clash" ] ||
    cnlab_nginx_refuse "$clash already has a server block with server_name $SITE_IP; the provisioner's config would conflict with it"
  cnlab_nginx_ports nginx
}
`

// nginxEdgeProxySafePreflightStep is the read-only PreserveExisting check that runs
// in the Cleanup phase, before anything on the host is changed.
func nginxEdgeProxySafePreflightStep(siteIP string) (string, error) {
	siteIP, err := ipv4Address("spec.userFacingIP", siteIP)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(`set -eu
SITE_IP=%s
CONFIG=%s
%s
if [ -e %s ]; then
  exit 0
fi
if [ -e "$CONFIG" ] && ! sudo grep -Fxq '# Managed by remote-cluster-provisioner.' "$CONFIG"; then
  cnlab_nginx_refuse "$CONFIG exists and was not written by the provisioner"
fi
if command -v nginx >/dev/null 2>&1; then
  cnlab_nginx_existing
  echo "SAFETY: existing Nginx found; the provisioner will only add $CONFIG"
else
  cnlab_nginx_ports free
  echo "SAFETY: Nginx is not installed; it will be installed through the apt guard"
fi`,
		sshhelper.ShellQuote(siteIP),
		sshhelper.ShellQuote(nginxManagedConfigPath),
		nginxSafeCheckFuncs,
		nginxInstallMarker), nil
}

// nginxEdgeProxySafeInstallStep is the PreserveExisting form of the install. On a
// host that already runs Nginx it only adds the provisioner's conf.d file (and the
// TLS pair when none exists), validates the merged config, rolls its file back if
// nginx -t fails or reports a server-name conflict, and reloads (never restarts)
// Nginx. It never runs apt there and never touches the host's own sites. On a host
// without Nginx, Nginx is installed through the apt guard and recorded in the ledger.
func nginxEdgeProxySafeInstallStep(siteIP, nodeIP string) (string, error) {
	config, err := nginxEdgeProxyConfig(siteIP, nodeIP)
	if err != nil {
		return "", err
	}
	siteIP = net.ParseIP(siteIP).To4().String()

	return safety.WithGuards(fmt.Sprintf(`set -euo pipefail
SITE_IP=%[1]s
CONFIG=%[2]s
INSTALL_MARKER=%[3]s
CONFIG_MARKER=%[4]s
%[5]s
if [ -e "$INSTALL_MARKER" ]; then
  OURS=1
elif command -v nginx >/dev/null 2>&1; then
  OURS=0
  cnlab_nginx_existing
else
  cnlab_nginx_ports free
  cnlab_apt_install nginx
  sudo install -d -m 755 "$CNLAB_DIR"
  sudo touch "$INSTALL_MARKER"
  cnlab_enable_unit nginx --now
  if [ -L /etc/nginx/sites-enabled/default ] &&
     [ "$(readlink -f /etc/nginx/sites-enabled/default)" = /etc/nginx/sites-available/default ]; then
    sudo rm /etc/nginx/sites-enabled/default
  fi
  OURS=1
fi
command -v openssl >/dev/null 2>&1 || cnlab_apt_install openssl

if [ -e "$CONFIG" ] && ! sudo grep -Fxq '# Managed by remote-cluster-provisioner.' "$CONFIG"; then
  cnlab_nginx_refuse "$CONFIG exists and was not written by the provisioner"
fi
[ -d /etc/nginx/conf.d ] || sudo install -d -m 755 /etc/nginx/conf.d
if [ ! -d /etc/nginx/tls ]; then
  sudo install -d -m 700 /etc/nginx/tls
  cnlab_ledger "nginx-tls-dir"
fi

%[6]s
PREV=""
if [ -e "$CONFIG" ]; then
  PREV=$(mktemp)
  sudo cat "$CONFIG" > "$PREV"
fi
rollback() {
  if [ -n "$PREV" ]; then sudo install -m 644 "$PREV" "$CONFIG"; rm -f "$PREV"; else sudo rm -f "$CONFIG"; fi
}
TMP_CONFIG=$(mktemp)
cat > "$TMP_CONFIG" <<'REMOTE_CLUSTER_NGINX_EOF'
%[7]s
REMOTE_CLUSTER_NGINX_EOF
sudo install -m 644 "$TMP_CONFIG" "$CONFIG"
rm -f "$TMP_CONFIG"
grep -qxF 'nginx-edge-proxy' "$CNLAB_DIR/ledger" 2>/dev/null || cnlab_ledger "nginx-edge-proxy"

if ! out=$(sudo nginx -t 2>&1); then
  rollback
  cnlab_nginx_refuse "the merged Nginx config is invalid; $CONFIG was removed again and Nginx was not reloaded: $out"
fi
if grep -q 'conflicting server name' <<<"$out"; then
  rollback
  cnlab_nginx_refuse "the provisioner's server blocks conflict with the host's Nginx config; $CONFIG was removed again: $out"
fi
# nginx -T is captured first: under pipefail an early-exiting grep -q could make
# the writer die of SIGPIPE and turn a loaded config into a false rollback.
if [ "$OURS" = 0 ] && ! grep -qxF "# configuration file $CONFIG:" <<<"$(sudo nginx -T 2>/dev/null)"; then
  rollback
  cnlab_nginx_refuse "Nginx does not load $CONFIG; it was removed again"
fi
[ -z "$PREV" ] || rm -f "$PREV"
sudo touch "$CONFIG_MARKER"
sudo systemctl reload nginx
echo "SAFETY: added $CONFIG to the host's Nginx and reloaded it"`,
		sshhelper.ShellQuote(siteIP),
		sshhelper.ShellQuote(nginxManagedConfigPath),
		nginxInstallMarker,
		nginxConfigMarker,
		nginxSafeCheckFuncs,
		nginxCertScript(siteIP),
		config)), nil
}

func ipv4Address(name, value string) (string, error) {
	ip := net.ParseIP(value)
	if ip == nil || ip.To4() == nil {
		return "", fmt.Errorf("%s must be an IPv4 address, got %q", name, value)
	}
	return ip.To4().String(), nil
}

// ConfigureEdgeProxy installs and reloads the optional control-plane Nginx proxy.
func ConfigureEdgeProxy(client *sshhelper.Client, cluster *infrav1.RemoteCluster, nodeIP string) error {
	if cluster.Spec.UserFacingIP == "" {
		return nil
	}
	install := nginxEdgeProxyInstallStep
	if safety.Enabled(cluster) {
		install = nginxEdgeProxySafeInstallStep
	}
	step, err := install(cluster.Spec.UserFacingIP, nodeIP)
	if err != nil {
		return err
	}
	output, err := runStep(client, step)
	if err != nil {
		return sshhelper.StepError("installing the Nginx HTTPS edge proxy", err, output)
	}
	return nil
}

// RemoveEdgeProxy removes only the config and certificate created by the provisioner.
func RemoveEdgeProxy(client *sshhelper.Client) error {
	output, err := runStep(client, `set -eu
INSTALL_MARKER=/var/lib/cnlab-provisioner/nginx-edge-proxy-managed
CONFIG_MARKER=/var/lib/cnlab-provisioner/nginx-edge-proxy-config
CONFIG=/etc/nginx/conf.d/remote-cluster-provisioner.conf
CERT_MARKER=/etc/nginx/tls/.remote-cluster-provisioner-selfsigned
if [ ! -e "$INSTALL_MARKER" ] && [ ! -e "$CONFIG_MARKER" ]; then
  exit 0
fi
if [ -e "$CONFIG" ] && ! sudo grep -Fxq '# Managed by remote-cluster-provisioner.' "$CONFIG"; then
  echo "ERROR: refusing to remove unmanaged Nginx config $CONFIG" >&2
  exit 1
fi
sudo rm -f "$CONFIG"
if [ -e "$CERT_MARKER" ]; then
  if [ -s /etc/nginx/tls/platform.crt ] && [ -s /etc/nginx/tls/platform.key ]; then
    CURRENT_FINGERPRINT=$(sudo openssl x509 -in /etc/nginx/tls/platform.crt -noout -fingerprint -sha256 2>/dev/null || true)
    CURRENT_FINGERPRINT=${CURRENT_FINGERPRINT#*=}
    GENERATED_FINGERPRINT=$(sudo cat "$CERT_MARKER")
    if [ -n "$GENERATED_FINGERPRINT" ] && [ "$CURRENT_FINGERPRINT" = "$GENERATED_FINGERPRINT" ]; then
      sudo rm -f /etc/nginx/tls/platform.crt /etc/nginx/tls/platform.key
    fi
  fi
  sudo rm -f "$CERT_MARKER"
fi
sudo nginx -t
sudo systemctl reload nginx
sudo rm -f "$INSTALL_MARKER" "$CONFIG_MARKER"`)
	if err != nil {
		return sshhelper.StepError("removing the Nginx HTTPS edge proxy", err, output)
	}
	return nil
}
