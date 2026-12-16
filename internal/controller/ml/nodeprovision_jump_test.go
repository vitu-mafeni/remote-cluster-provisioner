package ml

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

	mlv1alpha1 "dcn.ssu.ac.kr/infra/api/ml/v1alpha1"
	"dcn.ssu.ac.kr/infra/pkg/ssh"
	"dcn.ssu.ac.kr/infra/pkg/ssh/sshtest"
)

func jumpTestKey(t *testing.T) (string, cryptossh.PublicKey) {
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

// h100Setup mirrors the real topology: the node "h100.internal" (10.10.0.201)
// is only reachable through the jump host (Tofino65x on a custom port), which
// has its own user and password; the node has its own user and key.
type h100Setup struct {
	jump, node *sshtest.Server
	nodeKey    string
	np         *mlv1alpha1.NodeProvision
}

const h100Name = "h100.internal"

func newH100Setup(t *testing.T) *h100Setup {
	t.Helper()
	t.Setenv(ssh.KnownHostsEnv, "")
	nodeKey, nodePub := jumpTestKey(t)
	node := sshtest.Start(t, sshtest.Options{User: "aibox-kou-a", AuthorizedKeys: []cryptossh.PublicKey{nodePub}})
	jump := sshtest.Start(t, sshtest.Options{
		User: "admin", Password: "tofino-pw", AllowTCPForward: true,
		Forward: map[string]string{
			net.JoinHostPort(h100Name, "22"): net.JoinHostPort(node.Host, strconv.Itoa(node.Port)),
		},
	})
	np := newNP("h100", func(np *mlv1alpha1.NodeProvision) {
		np.Spec.IPAddress = h100Name
		np.Spec.SSHUsernameOverride = "aibox-kou-a"
		np.Spec.CredentialsRef = mlv1alpha1.CredentialsRef{Name: "h100-ssh", Key: "ssh-privatekey"}
		np.Spec.SSHJumpHost = &mlv1alpha1.SSHJumpHost{
			Host:           jump.Host,
			Port:           jump.Port,
			User:           "admin",
			CredentialsRef: &mlv1alpha1.CredentialsRef{Name: "tofino-ssh", Key: "password"},
		}
	})
	return &h100Setup{jump: jump, node: node, nodeKey: nodeKey, np: np}
}

func (h *h100Setup) secrets() (*corev1.Secret, *corev1.Secret) {
	return &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "h100-ssh", Namespace: "default"},
			Data:       map[string][]byte{"ssh-privatekey": []byte(h.nodeKey)},
		}, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "tofino-ssh", Namespace: "default"},
			Data:       map[string][]byte{"password": []byte("tofino-pw")},
		}
}

func runOn(t *testing.T, c *ssh.Client, cmd string) string {
	t.Helper()
	defer func() { _ = c.Conn.Close() }()
	out, err := ssh.RunCtx(context.Background(), c, cmd)
	if err != nil {
		t.Fatalf("run %q: %v (out=%q)", cmd, err, out)
	}
	return strings.TrimSpace(out)
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Validation / provisioning / reset use getSSHClient: it must go through the
// jump host with the jump's own user and secret, and log in to the node with
// the node's user and key.
func TestJump_GetSSHClientTunnelsThroughJumpHost(t *testing.T) {
	h := newH100Setup(t)
	nodeSec, jumpSec := h.secrets()
	r := fixReconciler(t, h.np, nodeSec, jumpSec)
	c, err := r.getSSHClient(context.Background(), h.np)
	if err != nil {
		t.Fatalf("getSSHClient via jump: %v", err)
	}
	if out := runOn(t, c, "echo on-h100"); out != "on-h100" {
		t.Errorf("out=%q", out)
	}
	if got := h.jump.Forwarded(); len(got) != 1 || got[0] != "h100.internal:22" {
		t.Errorf("jump host must be asked for the node's spec address, got %v", got)
	}
	waitUntil(t, "jump connection released", func() bool { return h.jump.ActiveConns() == 0 })
}

// Without a jump host the node's unresolvable address cannot be reached:
// proves the success above really depends on the tunnel.
func TestJump_WithoutJumpHostNodeIsUnreachable(t *testing.T) {
	h := newH100Setup(t)
	h.np.Spec.SSHJumpHost = nil
	nodeSec, _ := h.secrets()
	r := fixReconciler(t, h.np, nodeSec)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := r.getSSHClient(ctx, h.np); err == nil {
		t.Fatal("node must be unreachable without the jump host")
	}
	if len(h.jump.Forwarded()) != 0 {
		t.Error("jump host must not be used when not configured")
	}
}

// spec.sshPort is the node's port behind the jump host, not the jump's.
func TestJump_NodeSSHPortIsUsedBehindJump(t *testing.T) {
	h := newH100Setup(t)
	h.np.Spec.SSHPort = 2222
	nodeSec, jumpSec := h.secrets()
	r := fixReconciler(t, h.np, nodeSec, jumpSec)
	_, _ = r.getSSHClient(context.Background(), h.np) // no forward entry for :2222, so this fails
	if got := h.jump.Forwarded(); len(got) != 1 || got[0] != "h100.internal:2222" {
		t.Errorf("forward request = %v, want h100.internal:2222", got)
	}
}

// The jump host's user and credential default to the node's.
func TestJump_DefaultsToNodeUserAndCredential(t *testing.T) {
	t.Setenv(ssh.KnownHostsEnv, "")
	nodeKey, nodePub := jumpTestKey(t)
	node := sshtest.Start(t, sshtest.Options{User: "ubuntu", AuthorizedKeys: []cryptossh.PublicKey{nodePub}})
	jump := sshtest.Start(t, sshtest.Options{
		User: "ubuntu", AuthorizedKeys: []cryptossh.PublicKey{nodePub}, AllowTCPForward: true,
		Forward: map[string]string{"n.internal:22": net.JoinHostPort(node.Host, strconv.Itoa(node.Port))},
	})
	np := newNP("n", func(np *mlv1alpha1.NodeProvision) {
		np.Spec.IPAddress = "n.internal"
		np.Spec.CredentialsRef.Name = "node-ssh"
		np.Spec.SSHJumpHost = &mlv1alpha1.SSHJumpHost{Host: jump.Host, Port: jump.Port}
	})
	r := fixReconciler(t, np, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "node-ssh", Namespace: "default"},
		Data:       map[string][]byte{"privateKey": []byte(nodeKey)},
	})
	c, err := r.getSSHClient(context.Background(), np)
	if err != nil {
		t.Fatalf("jump with defaulted user/credential: %v", err)
	}
	if out := runOn(t, c, "echo ok"); out != "ok" {
		t.Errorf("out=%q", out)
	}
}

func TestJump_DefaultPortIs22(t *testing.T) {
	np := newNP("n", func(np *mlv1alpha1.NodeProvision) {
		np.Spec.SSHJumpHost = &mlv1alpha1.SSHJumpHost{Host: " 163.152.182.101 "}
	})
	r := fixReconciler(t, np)
	eps, err := r.sshJumpEndpoints(context.Background(), np, "aibox-kou-a", "cred")
	if err != nil || len(eps) != 1 {
		t.Fatalf("eps=%v err=%v", eps, err)
	}
	if e := eps[0]; e.Host != "163.152.182.101" || e.Port != 22 || e.User != "aibox-kou-a" || e.Credential != "cred" {
		t.Errorf("endpoint = %+v", e)
	}
}

// After the join the controller reaches the node over its VPN IP directly;
// without a VPN IP (VPN-less cluster) it dials the node's own address, which
// needs the jump host again.
func TestJump_PostJoinUsesVPNDirectlyElseJump(t *testing.T) {
	h := newH100Setup(t)
	nodeSec, jumpSec := h.secrets()

	// VPN IP known: direct (the fake node listens on loopback = "VPN IP").
	np := h.np.DeepCopy()
	np.Status.VpnIP = h.node.Host
	np.Spec.SSHPort = h.node.Port
	r := fixReconciler(t, np, nodeSec, jumpSec)
	c, err := r.getSSHClientByProvider(context.Background(), np)
	if err != nil {
		t.Fatalf("post-join over VPN: %v", err)
	}
	_ = runOn(t, c, "true")
	if len(h.jump.Forwarded()) != 0 {
		t.Errorf("post-join over the VPN must not use the jump host, forwarded %v", h.jump.Forwarded())
	}

	// No VPN IP: node's own address through the jump host.
	np = h.np.DeepCopy()
	np.Status.IPAddress = h100Name
	r = fixReconciler(t, np, nodeSec, jumpSec)
	c, err = r.getSSHClientByProvider(context.Background(), np)
	if err != nil {
		t.Fatalf("post-join without VPN: %v", err)
	}
	if out := runOn(t, c, "echo via-jump"); out != "via-jump" {
		t.Errorf("out=%q", out)
	}
	if got := h.jump.Forwarded(); len(got) != 1 || got[0] != "h100.internal:22" {
		t.Errorf("forwarded %v", got)
	}
}

func TestJump_CredentialErrors(t *testing.T) {
	h := newH100Setup(t)
	nodeSec, jumpSec := h.secrets()

	// Jump Secret missing.
	r := fixReconciler(t, h.np, nodeSec)
	if _, err := r.getSSHClient(context.Background(), h.np); err == nil || !strings.Contains(err.Error(), `SSH jump host credential secret "tofino-ssh"`) {
		t.Errorf("missing jump secret: %v", err)
	}
	// Key missing in the jump Secret.
	np := h.np.DeepCopy()
	np.Spec.SSHJumpHost.CredentialsRef.Key = "nope"
	r = fixReconciler(t, np, nodeSec, jumpSec)
	if _, err := r.getSSHClient(context.Background(), np); err == nil || !strings.Contains(err.Error(), `key "nope" not found`) {
		t.Errorf("missing key: %v", err)
	}
	// Another namespace is refused (same rule as spec.credentialsRef).
	np = h.np.DeepCopy()
	np.Spec.SSHJumpHost.CredentialsRef.Namespace = "kube-system"
	r = fixReconciler(t, np, nodeSec, jumpSec)
	if _, err := r.getSSHClient(context.Background(), np); err == nil || !strings.Contains(err.Error(), "spec.sshJumpHost.credentialsRef.namespace") {
		t.Errorf("foreign namespace: %v", err)
	}
	// Explicit own namespace is fine.
	np.Spec.SSHJumpHost.CredentialsRef.Namespace = "default"
	r = fixReconciler(t, np, nodeSec, jumpSec)
	c, err := r.getSSHClient(context.Background(), np)
	if err != nil {
		t.Fatalf("own namespace: %v", err)
	}
	_ = c.Conn.Close()
	// Wrong jump password: auth error that names the jump host, node untouched.
	bad := jumpSec.DeepCopy()
	bad.Data["password"] = []byte("wrong")
	r = fixReconciler(t, h.np, nodeSec, bad)
	if _, err := r.getSSHClient(context.Background(), h.np); err == nil || !strings.Contains(err.Error(), "ssh jump host admin@") {
		t.Errorf("wrong jump password: %v", err)
	}
	// Empty host.
	np = h.np.DeepCopy()
	np.Spec.SSHJumpHost.Host = "  "
	r = fixReconciler(t, np, nodeSec, jumpSec)
	if _, err := r.getSSHClient(context.Background(), np); err == nil || !strings.Contains(err.Error(), "sshJumpHost.host is empty") {
		t.Errorf("empty host: %v", err)
	}
}

// Cloud providers are not reached through a jump host; asking for one fails
// the provision before anything is launched.
func TestJump_RejectedForCloudProviders(t *testing.T) {
	np := gcpNP("n", func(np *mlv1alpha1.NodeProvision) {
		np.Spec.SSHJumpHost = &mlv1alpha1.SSHJumpHost{Host: "bastion"}
	})
	stub := &gcpStub{}
	r := gcpProvisioningReconciler(t, np, stub)
	_, _ = r.Reconcile(context.Background(), reqFor("n"))
	got := getNP(t, r, "n")
	if got.Status.Phase != mlv1alpha1.NodeProvisionPhaseFailed || !strings.Contains(got.Status.Message, "sshJumpHost is only supported for provider OnPrem") {
		t.Errorf("phase=%q msg=%q", got.Status.Phase, got.Status.Message)
	}
	if stub.provCall != 0 {
		t.Error("nothing may be launched")
	}
	// And the cloud SSH path ignores it.
	eps, err := r.sshJumpEndpoints(context.Background(), np, "u", "c")
	if err != nil || eps != nil {
		t.Errorf("cloud node: eps=%v err=%v", eps, err)
	}
}
