package kubeadm

import (
	"fmt"
	"net"
	"strings"

	infrav1 "dcn.ssu.ac.kr/infra/api/v1"
	sshhelper "dcn.ssu.ac.kr/infra/pkg/ssh"
)

const nginxManagedConfigPath = "/etc/nginx/conf.d/remote-cluster-provisioner.conf"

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

CERT=/etc/nginx/tls/platform.crt
KEY=/etc/nginx/tls/platform.key
CERT_MARKER=/etc/nginx/tls/.remote-cluster-provisioner-selfsigned
generate_cert() {
  TMP_CERT_DIR=$(mktemp -d)
  sudo openssl req -x509 -nodes -days 365 -newkey rsa:3072 \
    -keyout "$TMP_CERT_DIR/platform.key" \
    -out "$TMP_CERT_DIR/platform.crt" \
    -subj "/CN=%s" \
    -addext "subjectAltName=IP:%s"
  sudo install -m 600 "$TMP_CERT_DIR/platform.key" "$KEY"
  sudo install -m 644 "$TMP_CERT_DIR/platform.crt" "$CERT"
  FINGERPRINT=$(sudo openssl x509 -in "$CERT" -noout -fingerprint -sha256)
  FINGERPRINT=${FINGERPRINT#*=}
  printf '%%s\n' "$FINGERPRINT" | sudo tee "$CERT_MARKER" >/dev/null
  rm -f "$TMP_CERT_DIR/platform.key" "$TMP_CERT_DIR/platform.crt"
  rmdir "$TMP_CERT_DIR"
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
    if sudo openssl x509 -in "$CERT" -noout -checkip %s >/dev/null 2>&1; then
      sudo rm -f "$CERT_MARKER"
    else
      echo "ERROR: the Nginx certificate was replaced and does not contain the configured IP SAN; refusing to overwrite it" >&2
      exit 1
    fi
  elif ! sudo openssl x509 -in "$CERT" -noout -checkip %s >/dev/null 2>&1; then
    generate_cert
  fi
elif [ ! -s "$CERT" ] || [ ! -s "$KEY" ]; then
  echo "ERROR: both /etc/nginx/tls/platform.crt and platform.key must exist" >&2
  exit 1
elif ! sudo openssl x509 -in "$CERT" -noout -checkip %s >/dev/null 2>&1; then
  echo "ERROR: the existing Nginx certificate does not contain the configured IP SAN" >&2
  exit 1
fi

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
		siteIP,
		siteIP,
		sshhelper.ShellQuote(siteIP),
		sshhelper.ShellQuote(siteIP),
		sshhelper.ShellQuote(siteIP),
		config), nil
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
	step, err := nginxEdgeProxyInstallStep(cluster.Spec.UserFacingIP, nodeIP)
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
CONFIG=/etc/nginx/conf.d/remote-cluster-provisioner.conf
CERT_MARKER=/etc/nginx/tls/.remote-cluster-provisioner-selfsigned
if [ ! -e "$INSTALL_MARKER" ]; then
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
sudo rm -f "$INSTALL_MARKER"`)
	if err != nil {
		return sshhelper.StepError("removing the Nginx HTTPS edge proxy", err, output)
	}
	return nil
}
