package kubeadm

import (
	"net"
	"strconv"
	"strings"
	"time"

	infrav1 "dcn.ssu.ac.kr/infra/api/v1"
	sshhelper "dcn.ssu.ac.kr/infra/pkg/ssh"
)

// Platform TLS: the HTTPS certificate of the control-plane Nginx edge proxy and
// the CA that clients trust for it.
//
// On a fresh site the provisioner creates its own platform CA
// (/etc/nginx/tls/platform-ca.{crt,key}, valid platformCADays, X.509 name
// constraints limiting it to spec.userFacingIP) and issues the server
// certificate platform.{crt,key} from it (valid platformLeafDays). The server
// certificate is renewed nginxCertRenewBefore its expiry; the CA stays the same,
// so browsers and in-cluster clients that trust it keep working across renewals.
// The CA itself is replaced when spec.userFacingIP changes or when it no longer
// outlives a new server certificate (about nine years in).
//
// Operator-supplied certificates are never replaced. When the operator also
// provided an issuing CA (platform-issuing-ca.{crt,key}, from the on-prem HTTPS
// guide's create-issuing-ca.sh), their server certificate is renewed with it.
//
// Sites provisioned before the platform CA existed have a self-signed server
// certificate marked as the provisioner's; it is migrated to a CA-signed one on
// the next renewal pass.
const (
	nginxCertRenewBefore = 30 * 24 * time.Hour
	platformLeafDays     = 365
	platformCADays       = 3650
	// The CA is rotated once it would not outlive a fresh server certificate.
	platformCARotateBefore = (platformLeafDays + 30) * 24 * time.Hour
)

// PlatformCAConfigMapName is the ConfigMap that carries the platform CA into the
// workload cluster (ca.crt = the CA, ca-bundle.crt = system bundle + the CA).
const PlatformCAConfigMapName = "platform-ca"

// PlatformCANamespaces are the namespaces that get the platform-ca ConfigMap.
var PlatformCANamespaces = []string{"ml-backend-system", "kube-system"}

// platformCAManagedBy labels the ConfigMaps the provisioner writes. It also
// rewrites ones labelled platform-ca-sync: platform-ca-sync is the standalone DaemonSet the provisioner
// replaces; anything else (or no label) was made by hand and is left alone.
const platformCAManagedBy = "remote-cluster-provisioner"

const platformTLSScriptTemplate = `# --- platform TLS, managed by remote-cluster-provisioner ---
TLS_DIR=/etc/nginx/tls
CERT=$TLS_DIR/platform.crt
KEY=$TLS_DIR/platform.key
CERT_MARKER=$TLS_DIR/.remote-cluster-provisioner-selfsigned
CA_CRT=$TLS_DIR/platform-ca.crt
CA_KEY=$TLS_DIR/platform-ca.key
CA_MARKER=$TLS_DIR/.remote-cluster-provisioner-ca
ISS_CRT=$TLS_DIR/platform-issuing-ca.crt
ISS_KEY=$TLS_DIR/platform-issuing-ca.key
PT_SITE_IP=__SITE_IP__
PT_RENEW_SECS=__RENEW_SECS__
PT_LEAF_DAYS=__LEAF_DAYS__
PT_CA_DAYS=__CA_DAYS__
PT_CA_ROTATE_SECS=__CA_ROTATE_SECS__
# Publicly trusted certificate (Let's Encrypt, IP address, ~6 days) when the site IP is public:
# browsers then need no import at all. Any ACME failure only means the platform-CA certificate stays.
PT_ACME=__ACME__
PT_ACME_SERVER=__ACME_SERVER__
PT_ACME_RENEW_SECS=__ACME_RENEW_SECS__
CNLAB_DIR=/var/lib/cnlab-provisioner
ACME_DIR=$CNLAB_DIR/acme
ACME_WEBROOT=$CNLAB_DIR/acme-webroot
PUBLIC_DIR=$CNLAB_DIR/public
ACME_CRT=$ACME_DIR/certificates/$PT_SITE_IP.crt
ACME_KEY=$ACME_DIR/certificates/$PT_SITE_IP.key
LEGO=/usr/local/libexec/cnlab-platform-tls/lego-__LEGO_VERSION__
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
      x86_64) arch=amd64; sum=__LEGO_SHA256_AMD64__ ;;
      aarch64|arm64) arch=arm64; sum=__LEGO_SHA256_ARM64__ ;;
      *) pt_acme_failed "no lego build for $(uname -m)"; return 0 ;;
    esac
    tmp=$(mktemp -d)
    if curl -fsSL --retry 3 --max-time 180 -o "$tmp/lego.tgz" \
         "https://github.com/go-acme/lego/releases/download/__LEGO_VERSION__/lego___LEGO_VERSION___linux_$arch.tar.gz" &&
       echo "$sum  $tmp/lego.tgz" | sha256sum -c --status &&
       tar -xzf "$tmp/lego.tgz" -C "$tmp" lego &&
       sudo install -D -m 755 "$tmp/lego" "$LEGO"; then
      echo "installed lego __LEGO_VERSION__"
    else
      rm -rf "$tmp"
      pt_acme_failed "could not download or verify lego __LEGO_VERSION__"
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
`

// nginxCertScript ensures /etc/nginx/tls/platform.{crt,key} exist, carry siteIP
// as an IP SAN, and (when the provisioner may renew them) are not about to
// expire. It sets RENEWED=1 whenever it installs a new server certificate.
// siteIP must already be validated as IPv4. The initial install uses it without
// ACME (Nginx must serve the challenge first); the renew pass adds ACME.
func nginxCertScript(siteIP string) string { return platformTLSScript(siteIP, "") }

// platformTLSScript is nginxCertScript with an ACME directory URL ("" = no ACME).
func platformTLSScript(siteIP, acmeServer string) string {
	acme := "0"
	if acmeServer != "" {
		acme = "1"
	}
	return strings.NewReplacer(
		"__ACME__", acme,
		"__ACME_SERVER__", sshhelper.ShellQuote(acmeServer),
		"__ACME_RENEW_SECS__", strconv.Itoa(int(acmeRenewBefore.Seconds())),
		"__LEGO_VERSION__", legoVersion,
		"__LEGO_SHA256_AMD64__", legoSHA256Amd64,
		"__LEGO_SHA256_ARM64__", legoSHA256Arm64,
		"__SITE_IP__", siteIP,
		"__RENEW_SECS__", strconv.Itoa(int(nginxCertRenewBefore.Seconds())),
		"__LEAF_DAYS__", strconv.Itoa(platformLeafDays),
		"__CA_DAYS__", strconv.Itoa(platformCADays),
		"__CA_ROTATE_SECS__", strconv.Itoa(int(platformCARotateBefore.Seconds())),
	).Replace(platformTLSScriptTemplate)
}

// lego (github.com/go-acme/lego) is the ACME client used for Let's Encrypt IP
// address certificates (shortlived profile). It is downloaded once onto the
// control-plane host, pinned to this release and its published SHA-256 digests.
const (
	legoVersion     = "v4.35.2"
	legoSHA256Amd64 = "ee5be4bf457de8e3efa86a51651c75c87f0ee0e4e9f3ae14f6034d68365770f3"
	legoSHA256Arm64 = "e1f153179098d27ce044aaaa168c0e323d50ae71b0f1a147aa8ae49ac6b14d89"
)

// Let's Encrypt IP certificates last about 6.7 days; a new one is requested
// when less than 3 days are left, so a missed run or two never lets one lapse.
const acmeRenewBefore = 3 * 24 * time.Hour

const (
	letsEncryptProduction = "https://acme-v02.api.letsencrypt.org/directory"
	letsEncryptStaging    = "https://acme-staging-v02.api.letsencrypt.org/directory"
	// AnnotationPublicTLS on the control-plane RemoteCluster controls the
	// publicly trusted certificate: unset = automatic (tried when userFacingIP
	// is a public address), "disabled" = platform CA only, "staging" = Let's
	// Encrypt's staging CA (testing; browsers do not trust it).
	AnnotationPublicTLS = "infra.dcn.ssu.ac.kr/public-tls"
)

// ACMEServer is the ACME directory the platform TLS pass uses for cluster, or
// "" when no publicly trusted certificate is attempted: the annotation says
// so, or userFacingIP is not a public address (a public CA cannot reach it).
func ACMEServer(cluster *infrav1.RemoteCluster) string {
	mode := cluster.Annotations[AnnotationPublicTLS]
	if mode == "disabled" || !publicIPv4(cluster.Spec.UserFacingIP) {
		return ""
	}
	if mode == "staging" {
		return letsEncryptStaging
	}
	return letsEncryptProduction
}

// nonPublicNets are IPv4 ranges a public CA can never validate.
var nonPublicNets = func() []*net.IPNet {
	var nets []*net.IPNet
	for _, c := range []string{"0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16",
		"172.16.0.0/12", "192.0.0.0/24", "192.0.2.0/24", "192.168.0.0/16", "198.18.0.0/15",
		"198.51.100.0/24", "203.0.113.0/24", "224.0.0.0/3"} {
		_, n, _ := net.ParseCIDR(c)
		nets = append(nets, n)
	}
	return nets
}()

func publicIPv4(s string) bool {
	ip := net.ParseIP(s).To4()
	if ip == nil {
		return false
	}
	for _, n := range nonPublicNets {
		if n.Contains(ip) {
			return false
		}
	}
	return true
}

// SiteRegistry is the site registry (Harbor) behind the HTTPS proxy, as
// host:port: the SITE_REGISTRY package setter and the certs.d directory nodes
// trust the platform CA for.
func SiteRegistry(siteIP string) string { return siteIP + ":" + strconv.Itoa(platformRegistryPorts[0]) }

// Host files of the unattended renewal.
const (
	platformTLSDir     = "/usr/local/libexec/cnlab-platform-tls"
	platformTLSRenew   = platformTLSDir + "/renew.sh"
	platformTLSUnit    = "cnlab-platform-tls"
	platformTLSLock    = "/run/cnlab-platform-tls.lock"
	platformTLSService = "/etc/systemd/system/" + platformTLSUnit + ".service"
	platformTLSTimer   = "/etc/systemd/system/" + platformTLSUnit + ".timer"
)

// nginxCertRenewBody is one platform TLS pass: certificate work, then (when a
// new server certificate was installed) nginx -t and a reload, restoring the
// previous pair if Nginx rejects it. It does nothing when the provisioner's
// edge proxy config is not on the host.
func nginxCertRenewBody(siteIP, acmeServer string) string {
	return `RENEWED=0
if ! sudo test -f ` + sshhelper.ShellQuote(nginxManagedConfigPath) + `; then
  echo "the provisioner's Nginx edge proxy is not installed here; nothing to do"
  exit 0
fi
` + platformTLSScript(siteIP, acmeServer) + `
if [ "$RENEWED" = 1 ]; then
  if ! sudo nginx -t; then
    pt_restore_prev
    echo "ERROR: Nginx rejected the new certificate; the previous one was restored" >&2
    exit 1
  fi
  sudo systemctl reload nginx
  echo "the Nginx edge proxy now serves the new certificate"
fi
`
}

// nginxCertRenewStep is nginxCertRenewBody as a standalone step (tests).
func nginxCertRenewStep(siteIP string) (string, error) {
	siteIP, err := ipv4Address("spec.userFacingIP", siteIP)
	if err != nil {
		return "", err
	}
	return "set -eu\n" + nginxCertRenewBody(siteIP, ""), nil
}

// platformTLSRenewScript is the host's renew.sh: the renew pass under a lock, so
// the timer and the controller never run it at the same time.
func platformTLSRenewScript(siteIP, acmeServer string) string {
	return `#!/bin/bash
# Managed by remote-cluster-provisioner: renews the platform HTTPS certificate of this site.
# Run by ` + platformTLSUnit + `.timer (every 6 hours) and by the controller. Safe to run by hand.
set -euo pipefail
exec 9>"${PT_LOCK:-` + platformTLSLock + `}"
flock 9
` + nginxCertRenewBody(siteIP, acmeServer)
}

const platformTLSServiceUnit = `# Managed by remote-cluster-provisioner.
[Unit]
Description=Renew the platform HTTPS certificate (remote-cluster-provisioner)
After=network-online.target nginx.service
Wants=network-online.target

[Service]
Type=oneshot
ExecStart=` + platformTLSRenew + `
`

const platformTLSTimerUnit = `# Managed by remote-cluster-provisioner.
[Unit]
Description=Renew the platform HTTPS certificate every 6 hours

[Timer]
OnBootSec=2min
OnCalendar=*-*-* 00/6:00:00
RandomizedDelaySec=20m
Persistent=true

[Install]
WantedBy=timers.target
`

// platformTLSInstallStep installs (or updates) renew.sh and its systemd timer
// on the control-plane host, enables and starts the timer (restarting it when
// the units changed, so a new schedule applies at once), then starts the
// service so the first pass runs right away through systemd (its output is in
// the journal; on failure the last lines are printed for the controller). The
// timer also fires 2 minutes after every boot. Renewal then keeps working
// on the host even while the controller is down — needed for ~6-day
// Let's Encrypt certificates.
func platformTLSInstallStep(siteIP, acmeServer string) (string, error) {
	siteIP, err := ipv4Address("spec.userFacingIP", siteIP)
	if err != nil {
		return "", err
	}
	return `set -eu
if ! sudo test -f ` + sshhelper.ShellQuote(nginxManagedConfigPath) + `; then
  exit 0
fi
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
cat > "$TMP/renew.sh" <<'CNLAB_PLATFORM_TLS_EOF'
` + platformTLSRenewScript(siteIP, acmeServer) + `CNLAB_PLATFORM_TLS_EOF
cat > "$TMP/service" <<'CNLAB_PLATFORM_TLS_EOF'
` + platformTLSServiceUnit + `CNLAB_PLATFORM_TLS_EOF
cat > "$TMP/timer" <<'CNLAB_PLATFORM_TLS_EOF'
` + platformTLSTimerUnit + `CNLAB_PLATFORM_TLS_EOF
CHANGED=0
put() {
  if ! sudo cmp -s "$1" "$2"; then
    sudo install -D -m "$3" "$1" "$2"
    CHANGED=1
  fi
}
put "$TMP/renew.sh" ` + platformTLSRenew + ` 755
put "$TMP/service" ` + platformTLSService + ` 644
put "$TMP/timer" ` + platformTLSTimer + ` 644
if [ "$CHANGED" = 1 ]; then
  sudo systemctl daemon-reload
fi
sudo systemctl enable ` + platformTLSUnit + `.timer >/dev/null 2>&1
if [ "$CHANGED" = 1 ]; then
  sudo systemctl restart ` + platformTLSUnit + `.timer
else
  sudo systemctl start ` + platformTLSUnit + `.timer
fi
if ! sudo systemctl start ` + platformTLSUnit + `.service; then
  sudo journalctl -u ` + platformTLSUnit + `.service -n 40 --no-pager -o cat 2>/dev/null || true
  exit 1
fi`, nil
}

// RenewEdgeProxyCert installs the unattended renewal on the control-plane host
// and runs one platform TLS pass now: creates the platform CA when missing,
// obtains or renews a Let's Encrypt certificate when the site IP is public
// (ACMEServer), otherwise renews the platform-CA certificate 30 days before
// expiry (and migrates a legacy self-signed one), then reloads Nginx.
func RenewEdgeProxyCert(client *sshhelper.Client, cluster *infrav1.RemoteCluster) error {
	step, err := platformTLSInstallStep(cluster.Spec.UserFacingIP, ACMEServer(cluster))
	if err != nil {
		return err
	}
	if output, err := runStep(client, step); err != nil {
		return sshhelper.StepError("renewing the Nginx edge proxy certificate", err, output)
	}
	return nil
}

// platformCAConfigMapStep writes the platform-ca ConfigMap into every
// PlatformCANamespaces namespace (creating the namespace when it does not exist
// yet, so pods that mount the ConfigMap can start as soon as they are deployed).
//
//	ca.crt         /etc/nginx/tls/platform-ca.crt when the host has it (certificate only, no key);
//	               otherwise the host's normal trusted bundle, so it is always valid PEM
//	ca-bundle.crt  the host's normal trusted bundle + the platform CA
//
// A platform-ca ConfigMap made by hand (no managed-by label of the provisioner or
// of the standalone platform-ca-sync DaemonSet) is never touched. Server-side
// apply keeps the large bundle out of a last-applied annotation and makes an
// unchanged ConfigMap a no-op.
//
// It also deploys the node trust DaemonSet (platformNodeTrustManifest), which
// puts the platform CA where CRI-O looks for registry CAs on every node, so
// images can be pulled from the site registry behind the HTTPS proxy.
func platformCAConfigMapStep(siteIP string) (string, error) {
	siteIP, err := ipv4Address("spec.userFacingIP", siteIP)
	if err != nil {
		return "", err
	}
	registries := []string{SiteRegistry(siteIP)}
	return `set -eu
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
for NS in ` + strings.Join(PlatformCANamespaces, " ") + `; do
  if ! kubectl get namespace "$NS" >/dev/null 2>&1; then
    kubectl create namespace "$NS"
  fi
  if OWNER=$(kubectl -n "$NS" get configmap ` + PlatformCAConfigMapName + ` -o jsonpath='{.metadata.labels.app\.kubernetes\.io/managed-by}' 2>"$W/err"); then
    case "$OWNER" in
      ` + platformCAManagedBy + `|platform-ca-sync) ;;
      *) echo "$NS: ` + PlatformCAConfigMapName + ` was created by hand (managed-by='$OWNER'); leaving it alone"; continue ;;
    esac
  elif ! grep -q NotFound "$W/err"; then
    cat "$W/err" >&2
    exit 1
  fi
  kubectl -n "$NS" create configmap ` + PlatformCAConfigMapName + ` \
      --from-file=ca.crt="$W/ca.crt" --from-file=ca-bundle.crt="$W/ca-bundle.crt" --dry-run=client -o yaml |
    kubectl label --local -f - app.kubernetes.io/managed-by=` + platformCAManagedBy + ` -o yaml |
    kubectl annotate --local -f - cnlab.io/platform-ca-source="$SOURCE" cnlab.io/platform-ca-sha256="$SUM" -o yaml |
    kubectl apply --server-side --force-conflicts --field-manager=` + platformCAManagedBy + ` -f - >/dev/null
  echo "$NS: ` + PlatformCAConfigMapName + ` in sync (source $SOURCE, sha256 $SUM)"
done

# Node trust: only the platform CA itself (an empty file makes the nodes remove theirs).
: > "$W/node-ca.crt"
if [ "$SOURCE" = nginx ]; then cp "$W/ca.crt" "$W/node-ca.crt"; fi
cat > "$W/sync.sh" <<'CNLAB_NODE_TRUST_EOF'
` + platformNodeTrustScript + `CNLAB_NODE_TRUST_EOF
kubectl -n kube-system create configmap ` + platformNodeTrustName + ` \
    --from-file=ca.crt="$W/node-ca.crt" --from-file=sync.sh="$W/sync.sh" --dry-run=client -o yaml |
  kubectl label --local -f - app.kubernetes.io/managed-by=` + platformCAManagedBy + ` -o yaml |
  kubectl apply --server-side --force-conflicts --field-manager=` + platformCAManagedBy + ` -f - >/dev/null
cat <<'CNLAB_NODE_TRUST_EOF' | kubectl apply --server-side --force-conflicts --field-manager=` + platformCAManagedBy + ` -f - >/dev/null
` + strings.ReplaceAll(platformNodeTrustManifest, "__REGISTRIES__", strings.Join(registries, " ")) + `CNLAB_NODE_TRUST_EOF
echo "node trust: ` + platformNodeTrustName + ` DaemonSet applied (registries: ` + strings.Join(registries, " ") + `, source $SOURCE)"`, nil
}

// SyncPlatformCAConfigMap writes the platform-ca ConfigMaps and the node trust
// DaemonSet on the workload cluster from the control-plane host (see
// platformCAConfigMapStep).
func SyncPlatformCAConfigMap(client *sshhelper.Client, siteIP string) error {
	step, err := platformCAConfigMapStep(siteIP)
	if err != nil {
		return err
	}
	if output, err := runStep(client, step); err != nil {
		return sshhelper.StepError("syncing the platform-ca ConfigMap and node trust", err, output)
	}
	return nil
}

// platformRegistryPorts are the HTTPS proxy ports that front a container
// registry (Harbor on 8444). Nodes trust the platform CA for <siteIP>:<port>.
var platformRegistryPorts = []int{8444}

const platformNodeTrustName = "platform-ca-node-trust"

// platformNodeTrustFile is the file the DaemonSet owns in each registry's
// certs.d directory. CRI-O (containers/image) adds every *.crt there to the
// trusted CAs for that registry, on every pull, so no restart is needed and an
// operator's own files beside it are left alone.
const platformNodeTrustFile = "cnlab-platform-ca.crt"

// platformNodeTrustScript runs in the DaemonSet (busybox sh). It keeps
// /etc/containers/certs.d/<registry>/cnlab-platform-ca.crt equal to the CA in
// its ConfigMap, and removes it when the ConfigMap holds no certificate.
// HOST_CERTS_D and CONFIG_DIR are parameters for tests.
const platformNodeTrustScript = `#!/bin/sh
set -eu
CERTS_D=${HOST_CERTS_D:-/host-certs.d}
CA=${CONFIG_DIR:-/config}/ca.crt
F=` + platformNodeTrustFile + `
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
`

// platformNodeTrustManifest is the DaemonSet that runs platformNodeTrustScript
// on every node (control-plane included). It only gets the host's
// /etc/containers/certs.d, as root without any capability.
const platformNodeTrustManifest = `apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: ` + platformNodeTrustName + `
  namespace: kube-system
  labels:
    app: ` + platformNodeTrustName + `
    app.kubernetes.io/managed-by: ` + platformCAManagedBy + `
spec:
  selector:
    matchLabels:
      app: ` + platformNodeTrustName + `
  updateStrategy:
    type: RollingUpdate
    rollingUpdate:
      maxUnavailable: 10%
  template:
    metadata:
      labels:
        app: ` + platformNodeTrustName + `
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
              value: "__REGISTRIES__"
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
            name: ` + platformNodeTrustName + `
        - name: certs-d
          hostPath:
            path: /etc/containers/certs.d
            type: DirectoryOrCreate
        - name: tmp
          emptyDir: {}
`
