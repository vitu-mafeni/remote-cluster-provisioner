package controller

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	cryptossh "golang.org/x/crypto/ssh"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	infrav1 "dcn.ssu.ac.kr/infra/api/v1"
	sshhelper "dcn.ssu.ac.kr/infra/pkg/ssh"
	"dcn.ssu.ac.kr/infra/pkg/ssh/sshtest"
)

func rcJumpKey(t *testing.T) (string, cryptossh.PublicKey) {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalECPrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := cryptossh.NewPublicKey(&k.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der})), pub
}

// rcJump mirrors the H100 topology for a RemoteCluster: spec.host
// "h100.internal" only resolves at the jump host (Tofino65x), which has its
// own user and password.
type rcJump struct {
	jump, node *sshtest.Server
	nodeKey    string
	rc         *infrav1.RemoteCluster
}

func newRCJump(t *testing.T, mut func(*infrav1.RemoteCluster)) *rcJump {
	t.Helper()
	t.Setenv(sshhelper.KnownHostsEnv, "")
	nodeKey, nodePub := rcJumpKey(t)
	nodeSrv := sshtest.Start(t, sshtest.Options{User: "aibox-kou-a", AuthorizedKeys: []cryptossh.PublicKey{nodePub}})
	jump := sshtest.Start(t, sshtest.Options{
		User: "admin", Password: "tofino-pw", AllowTCPForward: true,
		Forward: map[string]string{"h100.internal:22": net.JoinHostPort(nodeSrv.Host, strconv.Itoa(nodeSrv.Port))},
	})
	rc := node("h100", "h100-cluster", "control-plane")
	rc.Spec.DisableVPN = true
	rc.Spec.Host = "h100.internal"
	rc.Spec.Port = "22"
	rc.Spec.User = "aibox-kou-a"
	rc.Spec.Auth = infrav1.RemoteClusterAuth{SSHPrivateKeySecretRef: &infrav1.SecretKeyReference{Name: "h100-ssh", Key: "id_rsa"}}
	rc.Spec.SSHJumpHost = &infrav1.SSHJumpHost{
		Host: jump.Host, Port: strconv.Itoa(jump.Port), User: "admin",
		Auth: &infrav1.RemoteClusterAuth{PasswordSecretRef: &infrav1.SecretKeyReference{Name: "tofino-ssh", Key: "password"}},
	}
	if mut != nil {
		mut(rc)
	}
	return &rcJump{jump: jump, node: nodeSrv, nodeKey: nodeKey, rc: rc}
}

func (h *rcJump) nodeSecret() *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "h100-ssh", Namespace: "default"},
		Data:       map[string][]byte{"id_rsa": []byte(h.nodeKey)},
	}
}

func jumpSecret(name string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Data:       map[string][]byte{"password": []byte("tofino-pw")},
	}
}

func runRC(t *testing.T, c *sshhelper.Client, cmd string) string {
	t.Helper()
	defer func() { _ = c.Conn.Close() }()
	out, err := sshhelper.RunCtx(context.Background(), c, cmd)
	if err != nil {
		t.Fatalf("run %q: %v (out=%q)", cmd, err, out)
	}
	return strings.TrimSpace(out)
}

func TestRCJump_DisableVPNTunnelsThroughJumpHost(t *testing.T) {
	h := newRCJump(t, nil)
	r := newTestReconciler(t, h.rc, h.nodeSecret(), jumpSecret("tofino-ssh"))
	c, err := r.getSSHClient(context.Background(), h.rc)
	if err != nil {
		t.Fatalf("getSSHClient via jump: %v", err)
	}
	if out := runRC(t, c, "echo on-h100"); out != "on-h100" {
		t.Errorf("out=%q", out)
	}
	if got := h.jump.Forwarded(); len(got) != 1 || got[0] != "h100.internal:22" {
		t.Errorf("jump host must be asked for spec.host:spec.port, got %v", got)
	}
	deadline := time.Now().Add(5 * time.Second)
	for h.jump.ActiveConns() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("jump connection not released after the node connection closed")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRCJump_WithoutJumpHostNodeIsUnreachable(t *testing.T) {
	h := newRCJump(t, func(rc *infrav1.RemoteCluster) { rc.Spec.SSHJumpHost = nil })
	r := newTestReconciler(t, h.rc, h.nodeSecret())
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := r.getSSHClient(ctx, h.rc); err == nil {
		t.Fatal("spec.host must be unreachable without the jump host")
	}
}

// With the VPN and a VPN IP the node is dialled over WireGuard directly; with
// the VPN but no VPN IP yet, spec.host is dialled, through the jump host.
func TestRCJump_VPNIPIsDialledDirectlyElseJump(t *testing.T) {
	h := newRCJump(t, nil)
	rc := h.rc.DeepCopy()
	rc.Spec.DisableVPN = false
	rc.Annotations = map[string]string{annotationProvisionedVPNMode: vpnModeVPN}
	rc.Spec.VPNConfig.IP = h.node.Host // the fake node's loopback stands in for the wg0 IP
	rc.Spec.Port = strconv.Itoa(h.node.Port)
	r := newTestReconciler(t, rc, h.nodeSecret(), jumpSecret("tofino-ssh"))
	c, err := r.getSSHClient(context.Background(), rc)
	if err != nil {
		t.Fatalf("over the VPN: %v", err)
	}
	_ = runRC(t, c, "true")
	if len(h.jump.Forwarded()) != 0 {
		t.Errorf("the VPN path must not use the jump host, forwarded %v", h.jump.Forwarded())
	}

	rc = h.rc.DeepCopy()
	rc.Spec.DisableVPN = false
	rc.Annotations = map[string]string{annotationProvisionedVPNMode: vpnModeVPN}
	r = newTestReconciler(t, rc, h.nodeSecret(), jumpSecret("tofino-ssh"))
	c, err = r.getSSHClient(context.Background(), rc)
	if err != nil {
		t.Fatalf("VPN mode without a VPN IP: %v", err)
	}
	if out := runRC(t, c, "echo via-jump"); out != "via-jump" {
		t.Errorf("out=%q", out)
	}
	if got := h.jump.Forwarded(); len(got) != 1 || got[0] != "h100.internal:22" {
		t.Errorf("forwarded %v", got)
	}
}

// Jump user and credential default to spec.user and spec.auth; the port to 22
// (checked on the endpoint, the fake jump listens on a random port).
func TestRCJump_Defaults(t *testing.T) {
	t.Setenv(sshhelper.KnownHostsEnv, "")
	nodeKey, nodePub := rcJumpKey(t)
	nodeSrv := sshtest.Start(t, sshtest.Options{User: "ubuntu", AuthorizedKeys: []cryptossh.PublicKey{nodePub}})
	jump := sshtest.Start(t, sshtest.Options{
		User: "ubuntu", AuthorizedKeys: []cryptossh.PublicKey{nodePub}, AllowTCPForward: true,
		Forward: map[string]string{"n.internal:22": net.JoinHostPort(nodeSrv.Host, strconv.Itoa(nodeSrv.Port))},
	})
	rc := novpnNode("n", "worker")
	rc.Spec.Host, rc.Spec.User = "n.internal", "ubuntu"
	rc.Spec.Auth = infrav1.RemoteClusterAuth{SSHPrivateKeySecretRef: &infrav1.SecretKeyReference{Name: "k"}}
	rc.Spec.SSHJumpHost = &infrav1.SSHJumpHost{Host: jump.Host, Port: strconv.Itoa(jump.Port)}
	r := newTestReconciler(t, rc, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "k", Namespace: "default"},
		Data:       map[string][]byte{"only": []byte(nodeKey)}, // single entry, no key given
	})
	c, err := r.getSSHClient(context.Background(), rc)
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if out := runRC(t, c, "echo ok"); out != "ok" {
		t.Errorf("out=%q", out)
	}

	rc.Spec.SSHJumpHost = &infrav1.SSHJumpHost{Host: " 163.152.182.101 "}
	eps, err := r.sshJumpEndpoints(context.Background(), rc, "cred")
	if err != nil || len(eps) != 1 {
		t.Fatalf("eps=%v err=%v", eps, err)
	}
	if e := eps[0]; e.Host != "163.152.182.101" || e.Port != 22 || e.User != "ubuntu" || e.Credential != "cred" {
		t.Errorf("endpoint = %+v", e)
	}
}

// The jump credential is copied to a controller-owned Secret (owned by the
// RemoteCluster) and used when the user's Secret has been deleted, so the
// node can still be reset on delete.
func TestRCJump_ControllerCopyOfJumpSecret(t *testing.T) {
	h := newRCJump(t, nil)
	user := jumpSecret("tofino-ssh")
	r := newTestReconciler(t, h.rc, h.nodeSecret(), user)
	ctx := context.Background()

	got, err := r.getJumpAuthSecret(ctx, h.rc)
	if err != nil || got == nil || got.Name != "tofino-ssh" {
		t.Fatalf("getJumpAuthSecret = %v, %v", got, err)
	}
	if err := r.ensureControllerSecretCopy(ctx, h.rc, got, h.rc.Name+controllerJumpAuthSuffix); err != nil {
		t.Fatal(err)
	}
	cp := &corev1.Secret{}
	if err := r.Get(ctx, types.NamespacedName{Name: "h100-controller-jump-auth", Namespace: "default"}, cp); err != nil {
		t.Fatalf("copy missing: %v", err)
	}
	if string(cp.Data["password"]) != "tofino-pw" || len(cp.OwnerReferences) != 1 || cp.OwnerReferences[0].Name != "h100" {
		t.Errorf("copy = data %v owners %v", cp.Data, cp.OwnerReferences)
	}
	// It must not clash with the spec.auth copy.
	if h.rc.Name+controllerJumpAuthSuffix == h.rc.Name+controllerAuthSuffix {
		t.Fatal("copy names collide")
	}

	if err := r.Delete(ctx, user); err != nil {
		t.Fatal(err)
	}
	c, err := r.getSSHClient(ctx, h.rc)
	if err != nil {
		t.Fatalf("must fall back to the controller copy: %v", err)
	}
	_ = runRC(t, c, "true")

	// Nothing to copy when the jump host uses spec.auth or there is no jump.
	rc := h.rc.DeepCopy()
	rc.Spec.SSHJumpHost.Auth = nil
	if s, err := r.getJumpAuthSecret(ctx, rc); s != nil || err != nil {
		t.Errorf("defaulted auth: %v %v", s, err)
	}
	rc.Spec.SSHJumpHost = nil
	if s, err := r.getJumpAuthSecret(ctx, rc); s != nil || err != nil {
		t.Errorf("no jump: %v %v", s, err)
	}
}

func TestRCJump_Errors(t *testing.T) {
	h := newRCJump(t, nil)
	ctx := context.Background()

	r := newTestReconciler(t, h.rc, h.nodeSecret())
	if _, err := r.getSSHClient(ctx, h.rc); err == nil ||
		!strings.Contains(err.Error(), "SSH jump host credential") || !strings.Contains(err.Error(), `"tofino-ssh"`) {
		t.Errorf("missing jump secret: %v", err)
	}

	rc := h.rc.DeepCopy()
	rc.Spec.SSHJumpHost.Auth = &infrav1.RemoteClusterAuth{}
	r = newTestReconciler(t, rc, h.nodeSecret())
	if _, err := r.getSSHClient(ctx, rc); err == nil || !strings.Contains(err.Error(), "no SSH auth credentials configured in spec.sshJumpHost.auth") {
		t.Errorf("empty jump auth: %v", err)
	}

	rc = h.rc.DeepCopy()
	rc.Spec.SSHJumpHost.Host = " "
	r = newTestReconciler(t, rc, h.nodeSecret(), jumpSecret("tofino-ssh"))
	if _, err := r.getSSHClient(ctx, rc); err == nil || !strings.Contains(err.Error(), "sshJumpHost.host is empty") {
		t.Errorf("empty host: %v", err)
	}

	bad := jumpSecret("tofino-ssh")
	bad.Data["password"] = []byte("wrong")
	r = newTestReconciler(t, h.rc, h.nodeSecret(), bad)
	if _, err := r.getSSHClient(ctx, h.rc); err == nil || !strings.Contains(err.Error(), "ssh jump host admin@") {
		t.Errorf("wrong jump password: %v", err)
	}

	// spec.auth errors keep their old wording.
	rc = h.rc.DeepCopy()
	rc.Spec.Auth = infrav1.RemoteClusterAuth{}
	r = newTestReconciler(t, rc)
	if _, err := r.getSSHClient(ctx, rc); err == nil || err.Error() != "no SSH auth credentials configured in spec.auth" {
		t.Errorf("spec.auth error changed: %v", err)
	}
}

// A real reconcile keeps the controller-owned copy of the jump credential
// next to the spec.auth copy, whatever happens to the provisioning afterwards
// (here the jump host is down).
func TestRCJump_ReconcileCreatesJumpCredentialCopy(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadPort := strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	_ = ln.Close()
	rc := novpnNode("h100", "control-plane")
	rc.Spec.Host, rc.Spec.Port, rc.Spec.User = "10.10.0.201", "22", "aibox-kou-a"
	rc.Spec.Auth = infrav1.RemoteClusterAuth{PasswordSecretRef: &infrav1.SecretKeyReference{Name: testSSHSecret, Key: "password"}}
	rc.Spec.SSHJumpHost = &infrav1.SSHJumpHost{
		Host: "127.0.0.1", Port: deadPort, User: "admin",
		Auth: &infrav1.RemoteClusterAuth{PasswordSecretRef: &infrav1.SecretKeyReference{Name: "tofino-ssh", Key: "password"}},
	}
	r := newTestReconciler(t, rc, sshSecretObj(), jumpSecret("tofino-ssh"))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, _ = r.Reconcile(ctx, reqFor(rc))

	for _, name := range []string{"h100-controller-auth", "h100-controller-jump-auth"} {
		s := &corev1.Secret{}
		if err := r.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, s); err != nil {
			t.Errorf("%s not created by Reconcile: %v", name, err)
		}
	}
	// The SSH failure must name the jump host, so the user sees which hop broke.
	got := getRC(t, r, "h100")
	t.Logf("phase=%q message=%q", got.Status.Phase, got.Status.Message)
	if !strings.Contains(got.Status.Message, "ssh jump host admin@127.0.0.1:"+deadPort) {
		t.Errorf("status message must name the unreachable jump host: %q", got.Status.Message)
	}
}
