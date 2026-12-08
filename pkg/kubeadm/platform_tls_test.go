package kubeadm

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	infrav1 "dcn.ssu.ac.kr/infra/api/v1"
	"dcn.ssu.ac.kr/infra/pkg/ssh/sshtest"
)

// tlsHost runs the platform TLS renew step for real (real openssl) with
// /etc/nginx/tls redirected into a temp dir and sudo/nginx/systemctl stubbed.
type tlsHost struct {
	t     *testing.T
	dir   string
	tls   string
	stubs *sshtest.Stubs
}

func newTLSHost(t *testing.T) *tlsHost {
	t.Helper()
	if _, err := exec.LookPath("openssl"); err != nil {
		t.Skip("openssl not installed")
	}
	h := &tlsHost{t: t, dir: t.TempDir(), stubs: sshtest.NewStubs(t)}
	h.tls = filepath.Join(h.dir, "tls")
	if err := os.MkdirAll(h.tls, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(h.dir, "managed.conf"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	h.stubs.Write("systemctl", "#!/bin/bash\necho \"$*\" >> \"$FAKE_LOG/systemctl\"\n")
	h.stubs.Write("nginx", "#!/bin/bash\n[ -e \"$FAKE_LOG/nginx-fail\" ] && { echo 'nginx: bad cert' >&2; exit 1; }\nexit 0\n")
	return h
}

func (h *tlsHost) path(name string) string { return filepath.Join(h.tls, name) }

func (h *tlsHost) exists(name string) bool {
	_, err := os.Stat(h.path(name))
	return err == nil
}

func (h *tlsHost) read(name string) string {
	h.t.Helper()
	b, err := os.ReadFile(h.path(name))
	if err != nil {
		h.t.Fatal(err)
	}
	return string(b)
}

// renew runs the renew step for siteIP and reports whether Nginx was reloaded.
func (h *tlsHost) renew(siteIP string) (out string, reloaded bool, err error) {
	h.t.Helper()
	_ = os.Remove(filepath.Join(h.stubs.LogDir, "systemctl"))
	step, err := nginxCertRenewStep(siteIP)
	if err != nil {
		h.t.Fatal(err)
	}
	step = strings.NewReplacer("/etc/nginx/tls", h.tls, nginxManagedConfigPath, filepath.Join(h.dir, "managed.conf"),
		"/var/lib/cnlab-provisioner", filepath.Join(h.dir, "var")).Replace(step)
	cmd := exec.Command("bash", "-c", pipefailPrefix+step)
	cmd.Env = h.stubs.Env("FAKE_SUDO_QUIET=1")
	b, err := cmd.CombinedOutput()
	return string(b), strings.Contains(h.stubs.Log("systemctl"), "reload nginx"), err
}

func (h *tlsHost) mustRenew(siteIP string, wantReload bool) string {
	h.t.Helper()
	out, reloaded, err := h.renew(siteIP)
	if err != nil {
		h.t.Fatalf("renew step failed: %v\n%s", err, out)
	}
	if reloaded != wantReload {
		h.t.Fatalf("reloaded = %t, want %t\n%s", reloaded, wantReload, out)
	}
	return out
}

// ossl runs a real openssl command in the TLS dir.
func (h *tlsHost) ossl(args ...string) string {
	h.t.Helper()
	cmd := exec.Command("openssl", args...)
	cmd.Dir = h.tls
	b, err := cmd.CombinedOutput()
	if err != nil {
		h.t.Fatalf("openssl %v: %v\n%s", args, err, b)
	}
	return string(b)
}

func (h *tlsHost) osslOK(args ...string) bool {
	cmd := exec.Command("openssl", args...)
	cmd.Dir = h.tls
	return cmd.Run() == nil
}

func (h *tlsHost) fingerprint(name string) string {
	h.t.Helper()
	out := strings.TrimSpace(h.ossl("x509", "-in", name, "-noout", "-fingerprint", "-sha256"))
	return out[strings.Index(out, "=")+1:]
}

func (h *tlsHost) write(name, content string) {
	h.t.Helper()
	if err := os.WriteFile(h.path(name), []byte(content), 0o600); err != nil {
		h.t.Fatal(err)
	}
}

// selfSigned writes a self-signed name.crt/name.key for ip (CA:TRUE when ca).
func (h *tlsHost) selfSigned(name, ip string, days string, ca bool) {
	h.t.Helper()
	args := []string{"req", "-x509", "-nodes", "-newkey", "rsa:2048", "-days", days,
		"-keyout", name + ".key", "-out", name + ".crt", "-subj", "/CN=" + ip}
	if ca {
		args = append(args, "-addext", "keyUsage=critical,keyCertSign,cRLSign")
	} else {
		args = append(args, "-addext", "subjectAltName=IP:"+ip)
	}
	h.ossl(args...)
}

// signed writes name.crt/name.key signed by caName with the given extensions.
func (h *tlsHost) signed(name, caName, subj, days, ext string) {
	h.t.Helper()
	h.write(name+".ext", ext)
	h.ossl("req", "-new", "-nodes", "-newkey", "rsa:2048", "-keyout", name+".key", "-out", name+".csr", "-subj", subj)
	h.ossl("x509", "-req", "-in", name+".csr", "-CA", caName+".crt", "-CAkey", caName+".key", "-set_serial", "7",
		"-days", days, "-extfile", name+".ext", "-out", name+".crt")
}

func (h *tlsHost) verifyLeaf(ip string, untrusted ...string) {
	h.t.Helper()
	args := []string{"verify", "-CAfile", "platform-ca.crt", "-verify_ip", ip}
	for _, u := range untrusted {
		args = append(args, "-untrusted", u)
	}
	out := h.ossl(append(args, "platform.crt")...)
	if !strings.Contains(out, "OK") {
		h.t.Fatalf("platform.crt does not verify: %s", out)
	}
}

func TestNginxCertRenewStepIsValidShell(t *testing.T) {
	step, err := nginxCertRenewStep("203.0.113.10")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("bash", "-n")
	cmd.Stdin = strings.NewReader(step)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("renew step has invalid shell syntax: %v\n%s", err, out)
	}
	if _, err := nginxCertRenewStep("bad"); err == nil {
		t.Error("renew step must reject an invalid user-facing IP")
	}
	cmStep, err := platformCAConfigMapStep("203.0.113.10")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := platformCAConfigMapStep("bad"); err == nil {
		t.Error("ConfigMap step must reject an invalid user-facing IP")
	}
	for _, s := range []string{cmStep, nginxCertScript("203.0.113.10"), platformNodeTrustScript} {
		cmd := exec.Command("bash", "-n")
		cmd.Stdin = strings.NewReader(s)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("invalid shell syntax: %v\n%s", err, out)
		}
	}
}

func TestPlatformTLSFreshSiteCreatesCAAndRenewsOnlyTheServerCert(t *testing.T) {
	h := newTLSHost(t)
	out := h.mustRenew("203.0.113.10", true)
	h.verifyLeaf("203.0.113.10")
	if !strings.Contains(out, "created the platform CA") {
		t.Errorf("want CA creation in output:\n%s", out)
	}
	ca := h.ossl("x509", "-in", "platform-ca.crt", "-noout", "-text")
	for _, want := range []string{"CA:TRUE, pathlen:0", "Permitted:", "IP:203.0.113.10/255.255.255.255"} {
		if !strings.Contains(ca, want) {
			t.Errorf("platform CA missing %q:\n%s", want, ca)
		}
	}
	for name, mode := range map[string]os.FileMode{"platform-ca.key": 0o600, "platform.key": 0o600, "platform.crt": 0o644, "platform-ca.crt": 0o644} {
		st, err := os.Stat(h.path(name))
		if err != nil || st.Mode().Perm() != mode {
			t.Errorf("%s mode = %v (%v), want %v", name, st.Mode().Perm(), err, mode)
		}
	}
	// A CA limited to the site cannot sign for another address.
	h.signed("other", "platform-ca", "/CN=198.51.100.1", "30", "subjectAltName=IP:198.51.100.1\n")
	if h.osslOK("verify", "-CAfile", "platform-ca.crt", "other.crt") {
		t.Error("the platform CA must not be able to sign another address")
	}

	caFP, leafFP := h.fingerprint("platform-ca.crt"), h.fingerprint("platform.crt")
	h.mustRenew("203.0.113.10", false)
	if h.fingerprint("platform.crt") != leafFP || h.fingerprint("platform-ca.crt") != caFP {
		t.Fatal("a second run with a valid certificate must change nothing")
	}

	// Expiring server certificate: renewed by the same CA.
	h.signed("platform", "platform-ca", "/CN=203.0.113.10", "10", "subjectAltName=IP:203.0.113.10\n")
	h.write(".remote-cluster-provisioner-selfsigned", h.fingerprint("platform.crt")+"\n")
	h.mustRenew("203.0.113.10", true)
	h.verifyLeaf("203.0.113.10")
	if h.fingerprint("platform-ca.crt") != caFP {
		t.Error("renewing the server certificate must keep the CA")
	}
	if !h.exists("platform.crt.prev") || !h.exists("platform.key.prev") {
		t.Error("the previous pair must be kept as .prev")
	}
	if strings.Contains(h.ossl("x509", "-in", "platform.crt", "-noout", "-checkend", "86400"), "will expire") {
		t.Error("renewed certificate expires within a day")
	}

	// New user-facing IP: the CA is rotated (its name constraints would refuse the new address).
	h.mustRenew("203.0.113.20", true)
	h.verifyLeaf("203.0.113.20")
	if h.fingerprint("platform-ca.crt") == caFP {
		t.Error("a new site IP must rotate the CA")
	}
}

func TestPlatformTLSMigratesLegacySelfSignedCert(t *testing.T) {
	h := newTLSHost(t)
	h.selfSigned("platform", "203.0.113.10", "300", false)
	h.write(".remote-cluster-provisioner-selfsigned", h.fingerprint("platform.crt")+"\n")
	h.mustRenew("203.0.113.10", true)
	h.verifyLeaf("203.0.113.10")
}

func TestPlatformTLSLeavesOperatorCertAlone(t *testing.T) {
	h := newTLSHost(t)
	h.selfSigned("platform", "203.0.113.10", "10", false) // expiring, but not ours and no issuing CA
	before := h.fingerprint("platform.crt")
	out := h.mustRenew("203.0.113.10", false)
	if h.fingerprint("platform.crt") != before || h.exists("platform-ca.crt") {
		t.Fatal("an operator certificate must not be replaced, and no CA may be created beside it")
	}
	if !strings.Contains(out, "no issuing CA") {
		t.Errorf("want an expiry warning:\n%s", out)
	}
}

func TestPlatformTLSRenewsOperatorCertWithIssuingCA(t *testing.T) {
	h := newTLSHost(t)
	h.selfSigned("platform-ca", "Operator Root", "3650", true)
	rootFP := h.fingerprint("platform-ca.crt")
	h.signed("platform-issuing-ca", "platform-ca", "/CN=Issuing", "700",
		"basicConstraints=critical,CA:TRUE,pathlen:0\nkeyUsage=critical,keyCertSign,cRLSign\nnameConstraints=critical,permitted;IP:203.0.113.10/255.255.255.255\n")
	h.signed("platform", "platform-issuing-ca", "/CN=203.0.113.10", "10", "subjectAltName=IP:203.0.113.10\n")

	h.mustRenew("203.0.113.10", true)
	h.verifyLeaf("203.0.113.10", "platform-issuing-ca.crt")
	if n := strings.Count(h.read("platform.crt"), "BEGIN CERTIFICATE"); n != 2 {
		t.Errorf("platform.crt holds %d certificates, want leaf + issuing CA", n)
	}
	if h.fingerprint("platform-ca.crt") != rootFP || h.exists(".remote-cluster-provisioner-ca") || h.exists(".remote-cluster-provisioner-selfsigned") {
		t.Error("the operator's root must stay untouched and their certificate must not become the provisioner's")
	}
	h.mustRenew("203.0.113.10", false)
}

func TestPlatformTLSRefusesOperatorRootWithoutLeafOrIssuer(t *testing.T) {
	h := newTLSHost(t)
	h.selfSigned("platform-ca", "Operator Root", "3650", true)
	out, _, err := h.renew("203.0.113.10")
	if err == nil || !strings.Contains(out, "was not created by the provisioner") {
		t.Fatalf("want refusal, got err=%v\n%s", err, out)
	}
}

func TestPlatformTLSRestoresPreviousCertWhenNginxRejectsIt(t *testing.T) {
	h := newTLSHost(t)
	h.mustRenew("203.0.113.10", true)
	h.signed("platform", "platform-ca", "/CN=203.0.113.10", "10", "subjectAltName=IP:203.0.113.10\n")
	h.write(".remote-cluster-provisioner-selfsigned", h.fingerprint("platform.crt")+"\n")
	before := h.fingerprint("platform.crt")
	if err := os.WriteFile(filepath.Join(h.stubs.LogDir, "nginx-fail"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	out, reloaded, err := h.renew("203.0.113.10")
	if err == nil || reloaded {
		t.Fatalf("want failure without reload, got err=%v reloaded=%t\n%s", err, reloaded, out)
	}
	if h.fingerprint("platform.crt") != before || strings.TrimSpace(h.read(".remote-cluster-provisioner-selfsigned")) != before {
		t.Fatal("the previous certificate (and its ownership marker) must be restored")
	}
}

func TestPlatformTLSNoopWithoutEdgeProxy(t *testing.T) {
	h := newTLSHost(t)
	_ = os.Remove(filepath.Join(h.dir, "managed.conf"))
	h.mustRenew("203.0.113.10", false)
	if h.exists("platform.crt") || h.exists("platform-ca.crt") {
		t.Fatal("nothing may be created when the provisioner's edge proxy is not installed")
	}
}

// TestPlatformCAConfigMapStep runs the ConfigMap step with a stub kubectl that
// answers reads from FAKE_* variables and records what is applied. The
// create | label | annotate part runs against the real kubectl (offline).
func TestPlatformCAConfigMapStep(t *testing.T) {
	realKubectl, err := exec.LookPath("kubectl")
	if err != nil {
		t.Skip("kubectl not installed (needed for the offline create/label/annotate pipeline)")
	}
	for _, tc := range []struct {
		name        string
		withCA      bool
		owners      string // ns=owner pairs; missing = NotFound
		missingNS   string
		wantApplied []string
		wantCreated string
		wantSource  string
	}{
		{name: "fresh, with platform CA", withCA: true, wantApplied: []string{"ml-backend-system", "kube-system"}, wantSource: "nginx"},
		{name: "no platform CA: system bundle", wantApplied: []string{"ml-backend-system", "kube-system"}, wantSource: "system"},
		{name: "hand-made one is left alone", withCA: true, owners: "ml-backend-system=,kube-system=platform-ca-sync",
			wantApplied: []string{"kube-system"}, wantSource: "nginx"},
		{name: "ours is updated", withCA: true, owners: "ml-backend-system=remote-cluster-provisioner",
			wantApplied: []string{"ml-backend-system", "kube-system"}, wantSource: "nginx"},
		{name: "missing namespace is created", withCA: true, missingNS: "ml-backend-system",
			wantApplied: []string{"ml-backend-system", "kube-system"}, wantCreated: "ml-backend-system", wantSource: "nginx"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTLSHost(t)
			if tc.withCA {
				h.selfSigned("platform-ca", "Root", "30", true)
			}
			h.stubs.Write("kubectl", `#!/bin/bash
args="$*"
case "$args" in
  "get namespace "*)
    case ",$FAKE_MISSING_NS," in *",$3,"*) exit 1 ;; esac; exit 0 ;;
  "create namespace "*) echo "$3" >> "$FAKE_LOG/created-ns"; exit 0 ;;
  "-n "*" get configmap "*)
    ns=$2
    for pair in ${FAKE_OWNERS//,/ }; do
      if [ "${pair%%=*}" = "$ns" ]; then echo -n "${pair#*=}"; exit 0; fi
    done
    echo 'Error from server (NotFound): configmaps "platform-ca" not found' >&2; exit 1 ;;
  "-n "*" create configmap "*|"label --local"*|"annotate --local"*)
    exec `+realKubectl+` "$@" ;;
  "apply "*) cat >> "$FAKE_LOG/applied"; echo "@@APPLIED@@" >> "$FAKE_LOG/applied" ;;
  *) echo "unexpected kubectl $args" >&2; exit 2 ;;
esac
`)
			step, err := platformCAConfigMapStep("203.0.113.10")
			if err != nil {
				t.Fatal(err)
			}
			step = strings.ReplaceAll(step, "/etc/nginx/tls", h.tls)
			cmd := exec.Command("bash", "-c", pipefailPrefix+step)
			cmd.Env = h.stubs.Env("FAKE_SUDO_QUIET=1", "FAKE_OWNERS="+tc.owners, "FAKE_MISSING_NS="+tc.missingNS)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("step failed: %v\n%s", err, out)
			}
			applied := h.stubs.Log("applied")
			docs := strings.Split(strings.TrimSuffix(applied, "@@APPLIED@@\n"), "@@APPLIED@@\n")
			if applied == "" {
				docs = nil
			}
			// The last two applies are the node trust ConfigMap and DaemonSet.
			if len(docs) != len(tc.wantApplied)+2 {
				t.Fatalf("applied %d ConfigMaps, want %v\n%s\n%s", len(docs), tc.wantApplied, applied, out)
			}
			for i, ns := range tc.wantApplied {
				if !strings.Contains(docs[i], "namespace: "+ns) {
					t.Errorf("apply #%d is not for %s:\n%s", i, ns, docs[i])
				}
				for _, want := range []string{"app.kubernetes.io/managed-by: remote-cluster-provisioner",
					"cnlab.io/platform-ca-source: " + tc.wantSource, "ca.crt: |", "ca-bundle.crt: |"} {
					if !strings.Contains(docs[i], want) {
						t.Errorf("apply #%d missing %q", i, want)
					}
				}
				if tc.withCA && strings.Count(docs[i], "BEGIN CERTIFICATE") < 3 {
					t.Errorf("apply #%d: want the CA in ca.crt and appended to the bundle", i)
				}
			}
			nodeCM, ds := docs[len(docs)-2], docs[len(docs)-1]
			if !strings.Contains(nodeCM, "name: platform-ca-node-trust") || !strings.Contains(nodeCM, "sync.sh: |") {
				t.Errorf("node trust ConfigMap not applied:\n%s", nodeCM)
			}
			if got := strings.Count(nodeCM, "-----BEGIN CERTIFICATE-----"); (tc.wantSource == "nginx") != (got == 1) || got > 1 {
				t.Errorf("node trust ConfigMap holds %d certificates (source %s); want only the platform CA, or none", got, tc.wantSource)
			}
			for _, want := range []string{"kind: DaemonSet", `value: "203.0.113.10:8444"`, "path: /etc/containers/certs.d", `drop: ["ALL"]`} {
				if !strings.Contains(ds, want) {
					t.Errorf("DaemonSet missing %q", want)
				}
			}
			if got := strings.TrimSpace(h.stubs.Log("created-ns")); got != tc.wantCreated {
				t.Errorf("created namespaces %q, want %q", got, tc.wantCreated)
			}
		})
	}
}

// TestPlatformNodeTrustScript runs the DaemonSet's script once against a temp certs.d.
func TestPlatformNodeTrustScript(t *testing.T) {
	dir := t.TempDir()
	certsD, config := filepath.Join(dir, "certs.d"), filepath.Join(dir, "config")
	for _, d := range []string{certsD, config} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	operator := filepath.Join(certsD, "203.0.113.10:8444", "operator.crt")
	run := func(ca string) string {
		t.Helper()
		if err := os.WriteFile(filepath.Join(config, "ca.crt"), []byte(ca), 0o644); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("sh", "-c", platformNodeTrustScript)
		cmd.Env = append(os.Environ(), "HOST_CERTS_D="+certsD, "CONFIG_DIR="+config, "RUN_ONCE=1",
			"REGISTRIES=203.0.113.10:8444", "NODE_NAME=n1")
		out, err := cmd.CombinedOutput()
		if err != nil && !strings.Contains(string(out), "/tmp/ready") {
			t.Fatalf("script failed: %v\n%s", err, out)
		}
		return string(out)
	}
	ours := filepath.Join(certsD, "203.0.113.10:8444", platformNodeTrustFile)
	const pem = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"
	if out := run(pem); !strings.Contains(out, "installed") {
		t.Fatalf("want install:\n%s", out)
	}
	if b, _ := os.ReadFile(ours); string(b) != pem {
		t.Fatalf("installed CA = %q", b)
	}
	if out := run(pem); strings.Contains(out, "installed") {
		t.Fatalf("unchanged CA must not be rewritten:\n%s", out)
	}
	if err := os.WriteFile(operator, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if out := run(""); !strings.Contains(out, "removed") {
		t.Fatalf("want removal:\n%s", out)
	}
	if _, err := os.Stat(ours); !os.IsNotExist(err) {
		t.Fatal("our CA must be removed when the ConfigMap holds none")
	}
	if _, err := os.Stat(operator); err != nil {
		t.Fatal("an operator's file beside ours must be kept")
	}
}

// acmeHost is a tlsHost whose renew pass also uses ACME, with lego stubbed: the
// stub issues certificates from a test "public" CA (or fails when asked to).
type acmeHost struct {
	*tlsHost
	pubCA string // dir with the stub public CA
}

const testACMEServer = "https://acme.test/directory"

func newACMEHost(t *testing.T) *acmeHost {
	h := &acmeHost{tlsHost: newTLSHost(t), pubCA: t.TempDir()}
	cmd := exec.Command("openssl", "req", "-x509", "-nodes", "-newkey", "rsa:2048", "-days", "30",
		"-keyout", "ca.key", "-out", "ca.crt", "-subj", "/CN=Test Public CA", "-addext", "keyUsage=critical,keyCertSign")
	cmd.Dir = h.pubCA
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	lego := filepath.Join(h.dir, "libexec", "lego-"+legoVersion)
	if err := os.MkdirAll(filepath.Dir(lego), 0o755); err != nil {
		t.Fatal(err)
	}
	// Records its arguments; writes <path>/certificates/<ip>.{crt,key} valid $(cat lego-days) days.
	if err := os.WriteFile(lego, []byte(`#!/bin/bash
echo "$*" >> "$FAKE_LOG/lego"
[ -e "$FAKE_LOG/lego-fail" ] && { echo "acme: error: 400 :: urn:ietf:params:acme:error:connection" >&2; exit 1; }
while [ $# -gt 0 ]; do case "$1" in --path) p=$2; shift ;; --domains) d=$2; shift ;; esac; shift; done
mkdir -p "$p/certificates"; cd "$p/certificates"
openssl req -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 -keyout "$d.key" -out "$d.csr" -subj "/O=acme" 2>/dev/null
printf 'subjectAltName=IP:%s\n' "$d" > ext
openssl x509 -req -in "$d.csr" -CA "$PUB_CA/ca.crt" -CAkey "$PUB_CA/ca.key" -set_serial 9 -days "$(cat "$FAKE_LOG/lego-days" 2>/dev/null || echo 7)" -extfile ext -out "$d.crt" 2>/dev/null
`), 0o755); err != nil {
		t.Fatal(err)
	}
	return h
}

func (h *acmeHost) set(name, content string) {
	h.t.Helper()
	path := filepath.Join(h.stubs.LogDir, name)
	if content == "" {
		_ = os.Remove(path)
		return
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		h.t.Fatal(err)
	}
}

// run runs one renew pass with ACME (acmeServer "" = disabled).
func (h *acmeHost) run(acmeServer string, wantReload bool) string {
	h.t.Helper()
	_ = os.Remove(filepath.Join(h.stubs.LogDir, "systemctl"))
	_ = os.Remove(filepath.Join(h.stubs.LogDir, "lego"))
	step := "set -eu\n" + nginxCertRenewBody("203.0.113.10", acmeServer)
	step = strings.NewReplacer("/etc/nginx/tls", h.tls, nginxManagedConfigPath, filepath.Join(h.dir, "managed.conf"),
		"/var/lib/cnlab-provisioner", filepath.Join(h.dir, "var"), platformTLSDir, filepath.Join(h.dir, "libexec")).Replace(step)
	cmd := exec.Command("bash", "-c", pipefailPrefix+step)
	cmd.Env = h.stubs.Env("FAKE_SUDO_QUIET=1", "PUB_CA="+h.pubCA)
	b, err := cmd.CombinedOutput()
	if err != nil {
		h.t.Fatalf("renew pass failed: %v\n%s", err, b)
	}
	if reloaded := strings.Contains(h.stubs.Log("systemctl"), "reload nginx"); reloaded != wantReload {
		h.t.Fatalf("reloaded = %t, want %t\n%s", reloaded, wantReload, b)
	}
	return string(b)
}

func (h *acmeHost) legoCalled() bool { return h.stubs.Log("lego") != "" }

func (h *acmeHost) acmeCert() string {
	return filepath.Join(h.dir, "var", "acme", "certificates", "203.0.113.10.crt")
}

func (h *acmeHost) servesACME() bool {
	h.t.Helper()
	cmd := exec.Command("openssl", "verify", "-CAfile", filepath.Join(h.pubCA, "ca.crt"), "-verify_ip", "203.0.113.10", h.path("platform.crt"))
	return cmd.Run() == nil
}

func TestPlatformTLSLetsEncryptLifecycle(t *testing.T) {
	h := newACMEHost(t)
	h.run("", true) // initial install: platform CA + CA-signed certificate
	h.verifyLeaf("203.0.113.10")

	// Public IP: a Let's Encrypt certificate is obtained and served.
	out := h.run(testACMEServer, true)
	if !h.servesACME() {
		t.Fatalf("want the Let's Encrypt certificate served:\n%s", out)
	}
	for _, want := range []string{"--server https://acme.test/directory", "--domains 203.0.113.10", "--http.webroot",
		"--accept-tos", "--disable-cn", "run --profile shortlived"} {
		if !strings.Contains(h.stubs.Log("lego"), want) {
			t.Errorf("lego call missing %q: %s", want, h.stubs.Log("lego"))
		}
	}
	// The platform CA stays (ConfigMap, nodes) and is published for download.
	if b, err := os.ReadFile(filepath.Join(h.dir, "var", "public", "platform-ca.crt")); err != nil || string(b) != h.read("platform-ca.crt") {
		t.Errorf("platform CA not published for download: %v", err)
	}

	// Still valid for more than 3 days: nothing happens.
	h.run(testACMEServer, false)
	if h.legoCalled() {
		t.Error("lego must not run while the certificate is valid for more than 3 days")
	}

	// Due (2 days left) and Let's Encrypt fails: keep serving it, count the failure, back off.
	h.set("lego-days", "2")
	h.set("lego-fail", "")
	_ = os.Remove(h.acmeCert())
	h.run(testACMEServer, true) // obtains and serves a 2-day certificate
	h.set("lego-fail", "1")
	h.run(testACMEServer, false) // due: lego fails once, the 2-day certificate stays
	out = h.run(testACMEServer, false)
	if !strings.Contains(out, "next try after") || h.legoCalled() {
		t.Fatalf("a failed attempt must back off:\n%s", out)
	}
	if !h.servesACME() {
		t.Fatal("a certificate with more than a day left must stay in use while renewal fails")
	}

	// The Let's Encrypt certificate is no longer usable (under a day left): fall back to the
	// platform-CA certificate, so in-cluster clients and imported browsers keep working.
	h.set("lego-days", "1")
	h.set("lego-fail", "")
	_ = os.Remove(filepath.Join(h.dir, "var", "acme", "failures"))
	_ = os.Remove(h.acmeCert())
	out = h.run(testACMEServer, true)
	if h.servesACME() {
		t.Fatalf("an expiring Let's Encrypt certificate must be replaced by the platform-CA one:\n%s", out)
	}
	h.verifyLeaf("203.0.113.10")
}

func TestPlatformTLSFallsBackWhenACMEIsDisabled(t *testing.T) {
	h := newACMEHost(t)
	h.run("", true)
	h.run(testACMEServer, true)
	if !h.servesACME() {
		t.Fatal("setup: want the Let's Encrypt certificate")
	}
	h.run("", true) // public-tls disabled (or the IP became private)
	h.verifyLeaf("203.0.113.10")
	if h.legoCalled() {
		t.Error("lego must not run when ACME is disabled")
	}
}

func TestPlatformTLSNeverUsesACMEForOperatorCert(t *testing.T) {
	h := newACMEHost(t)
	h.selfSigned("platform", "203.0.113.10", "10", false)
	before := h.fingerprint("platform.crt")
	h.run(testACMEServer, false)
	if h.legoCalled() || h.fingerprint("platform.crt") != before {
		t.Fatal("an operator certificate must not be replaced by Let's Encrypt")
	}
}

func TestACMEServer(t *testing.T) {
	for _, tc := range []struct {
		ip, annotation, want string
	}{
		{"210.115.224.150", "", letsEncryptProduction},
		{"210.115.224.150", "staging", letsEncryptStaging},
		{"210.115.224.150", "disabled", ""},
		{"172.168.0.212", "", letsEncryptProduction}, // not RFC1918: tried, falls back if unreachable
		{"192.168.1.10", "", ""},
		{"10.0.0.5", "", ""},
		{"100.64.1.1", "", ""},
		{"203.0.113.10", "", ""}, // documentation range
		{"", "", ""},
	} {
		c := &infrav1.RemoteCluster{}
		c.Spec.UserFacingIP = tc.ip
		if tc.annotation != "" {
			c.Annotations = map[string]string{AnnotationPublicTLS: tc.annotation}
		}
		if got := ACMEServer(c); got != tc.want {
			t.Errorf("ACMEServer(%q, %q) = %q, want %q", tc.ip, tc.annotation, got, tc.want)
		}
	}
}

func TestPlatformTLSInstallStep(t *testing.T) {
	step, err := platformTLSInstallStep("210.115.224.150", letsEncryptProduction)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("bash", "-n")
	cmd.Stdin = strings.NewReader(step)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("install step: invalid shell: %v\n%s", err, out)
	}
	for _, want := range []string{"OnCalendar=*-*-* 00/6:00:00", "Persistent=true", "OnBootSec=2min",
		"systemctl enable cnlab-platform-tls.timer", "systemctl restart cnlab-platform-tls.timer",
		"systemctl start cnlab-platform-tls.timer", "systemctl start cnlab-platform-tls.service",
		"journalctl -u cnlab-platform-tls.service",
		"flock 9", "PT_SITE_IP=210.115.224.150", "PT_ACME=1", legoSHA256Amd64, "lego_" + legoVersion + "_linux_$arch.tar.gz"} {
		if !strings.Contains(step, want) {
			t.Errorf("install step missing %q", want)
		}
	}
	if _, err := platformTLSInstallStep("nope", ""); err == nil {
		t.Error("install step must reject an invalid user-facing IP")
	}
	if renew := platformTLSRenewScript("10.0.0.9", ""); !strings.Contains(renew, "PT_ACME=0") {
		t.Error("no ACME server must disable ACME")
	}
}
