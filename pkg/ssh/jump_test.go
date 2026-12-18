package ssh

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	cryptossh "golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"

	"dcn.ssu.ac.kr/infra/pkg/ssh/sshtest"
)

// newKey returns a PEM private key and its public key.
func newKey(t *testing.T) (string, cryptossh.PublicKey) {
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

func addrOf(s *sshtest.Server) string { return net.JoinHostPort(s.Host, strconv.Itoa(s.Port)) }

// node is a target that is only reachable through the jump host, under the
// unresolvable name "node.internal" (as 10.10.0.201 behind Tofino65x).
type jumpFixture struct {
	jump, node         *sshtest.Server
	jumpEP, nodeEP     Endpoint
	nodeKey, jumpPass  string
	nodeName, nodeAddr string
}

func newJumpFixture(t *testing.T) *jumpFixture {
	t.Helper()
	nodeKey, nodePub := newKey(t)
	node := sshtest.Start(t, sshtest.Options{User: "aibox", AuthorizedKeys: []cryptossh.PublicKey{nodePub}})
	nodeName := "node.internal:22"
	jump := sshtest.Start(t, sshtest.Options{
		User:            "admin",
		Password:        "jump-pw",
		AllowTCPForward: true,
		Forward:         map[string]string{nodeName: addrOf(node)},
	})
	return &jumpFixture{
		jump: jump, node: node,
		jumpEP:  Endpoint{Host: jump.Host, Port: jump.Port, User: "admin", Credential: "jump-pw"},
		nodeEP:  Endpoint{Host: "node.internal", Port: 22, User: "aibox", Credential: nodeKey},
		nodeKey: nodeKey, jumpPass: "jump-pw",
		nodeName: nodeName, nodeAddr: addrOf(node),
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDialCtxThroughJumpHostRunsCommandsOnTarget(t *testing.T) {
	t.Setenv(KnownHostsEnv, "")
	f := newJumpFixture(t)
	c, err := DialCtx(context.Background(), f.nodeEP, f.jumpEP)
	if err != nil {
		t.Fatalf("dial via jump: %v", err)
	}
	out, err := RunCtx(context.Background(), c, "echo hello-from-node")
	if err != nil || strings.TrimSpace(out) != "hello-from-node" {
		t.Fatalf("run: out=%q err=%v", out, err)
	}
	if got := f.jump.Forwarded(); len(got) != 1 || got[0] != f.nodeName {
		t.Errorf("jump host must be asked for the target as written, got %v", got)
	}
	if f.jump.ActiveConns() != 1 || f.node.ActiveConns() != 1 {
		t.Errorf("active conns jump=%d node=%d, want 1/1", f.jump.ActiveConns(), f.node.ActiveConns())
	}
	// Closing the target the way every caller does also closes the jump.
	_ = c.Conn.Close()
	waitFor(t, "jump connection to close", func() bool { return f.jump.ActiveConns() == 0 })
	waitFor(t, "node connection to close", func() bool { return f.node.ActiveConns() == 0 })
}

func TestDialCtxWithoutJumpIsADirectConnection(t *testing.T) {
	t.Setenv(KnownHostsEnv, "")
	f := newJumpFixture(t)
	ep := f.nodeEP
	ep.Host, ep.Port = f.node.Host, f.node.Port
	c, err := DialCtx(context.Background(), ep)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Conn.Close() }()
	if out, err := RunCtx(context.Background(), c, "echo ok"); err != nil || strings.TrimSpace(out) != "ok" {
		t.Fatalf("out=%q err=%v", out, err)
	}
	if f.jump.ActiveConns() != 0 || len(f.jump.Forwarded()) != 0 {
		t.Error("jump host must not be touched")
	}
}

// The target name only resolves at the jump host: dialling it directly fails.
func TestDialCtxTargetUnreachableWithoutJump(t *testing.T) {
	t.Setenv(KnownHostsEnv, "")
	f := newJumpFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := DialCtx(ctx, f.nodeEP); err == nil {
		t.Fatal("node.internal must not be reachable directly")
	}
}

func TestDialCtxJumpAuthFailure(t *testing.T) {
	t.Setenv(KnownHostsEnv, "")
	f := newJumpFixture(t)
	bad := f.jumpEP
	bad.Credential = "wrong"
	_, err := DialCtx(context.Background(), f.nodeEP, bad)
	if err == nil || !strings.Contains(err.Error(), "ssh jump host admin@") || !strings.Contains(err.Error(), "unable to authenticate") {
		t.Fatalf("want a jump-host auth error, got %v", err)
	}
	if f.node.ActiveConns() != 0 || len(f.jump.Forwarded()) != 0 {
		t.Error("nothing may be forwarded when the jump host rejects us")
	}
}

func TestDialCtxTargetAuthFailureClosesJump(t *testing.T) {
	t.Setenv(KnownHostsEnv, "")
	f := newJumpFixture(t)
	otherKey, _ := newKey(t)
	bad := f.nodeEP
	bad.Credential = otherKey
	_, err := DialCtx(context.Background(), bad, f.jumpEP)
	if err == nil || !strings.Contains(err.Error(), "via jump host admin@") || !strings.Contains(err.Error(), "unable to authenticate") {
		t.Fatalf("want a target auth error naming the jump host, got %v", err)
	}
	waitFor(t, "jump connection to close", func() bool { return f.jump.ActiveConns() == 0 })
}

// Each hop uses its own credential: the jump's password is not tried on the
// node and the node's key is not tried on the jump.
func TestDialCtxCredentialsArePerHop(t *testing.T) {
	t.Setenv(KnownHostsEnv, "")
	f := newJumpFixture(t)
	swapped := f.nodeEP
	swapped.Credential = f.jumpPass
	if _, err := DialCtx(context.Background(), swapped, f.jumpEP); err == nil {
		t.Error("the node must not accept the jump host's password")
	}
	jumpWithKey := f.jumpEP
	jumpWithKey.Credential = f.nodeKey
	if _, err := DialCtx(context.Background(), f.nodeEP, jumpWithKey); err == nil {
		t.Error("the jump host must not accept the node's key")
	}
}

func TestDialCtxJumpRefusesForwarding(t *testing.T) {
	t.Setenv(KnownHostsEnv, "")
	f := newJumpFixture(t)
	noFwd := sshtest.Start(t, sshtest.Options{User: "admin", Password: "jump-pw"})
	ep := f.jumpEP
	ep.Host, ep.Port = noFwd.Host, noFwd.Port
	_, err := DialCtx(context.Background(), f.nodeEP, ep)
	if err == nil || !strings.Contains(err.Error(), "via jump host") {
		t.Fatalf("want a forwarding error, got %v", err)
	}
	waitFor(t, "jump connection to close", func() bool { return noFwd.ActiveConns() == 0 })
}

func TestDialCtxTargetPortClosedAtJump(t *testing.T) {
	t.Setenv(KnownHostsEnv, "")
	f := newJumpFixture(t)
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	closed := ln.Addr().String()
	_ = ln.Close()
	jump := sshtest.Start(t, sshtest.Options{AllowTCPForward: true, Forward: map[string]string{"gone.internal:22": closed}})
	ep := Endpoint{Host: jump.Host, Port: jump.Port, User: "x", Credential: "pw"}
	target := f.nodeEP
	target.Host = "gone.internal"
	if _, err := DialCtx(context.Background(), target, ep); err == nil {
		t.Fatal("want an error for a closed target port")
	}
}

// A target that accepts the forwarded TCP connection but never speaks SSH must
// not hold the caller past its context, and the jump must be released.
func TestDialCtxStalledTargetBehindJumpHonoursContext(t *testing.T) {
	t.Setenv(KnownHostsEnv, "")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer func() { _ = c.Close() }()
		}
	}()
	jump := sshtest.Start(t, sshtest.Options{AllowTCPForward: true, Forward: map[string]string{"stall.internal:22": ln.Addr().String()}})
	ep := Endpoint{Host: jump.Host, Port: jump.Port, User: "x", Credential: "pw"}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = DialCtx(ctx, Endpoint{Host: "stall.internal", User: "u", Credential: "pw"}, ep)
	if err == nil {
		t.Fatal("expected an error from the stalled handshake")
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("DialCtx took %v; must return when ctx ends", d)
	}
	waitFor(t, "jump connection to close", func() bool { return jump.ActiveConns() == 0 })
}

// Two jumps in a row, as "ssh -J a,b target".
func TestDialCtxChainOfTwoJumps(t *testing.T) {
	t.Setenv(KnownHostsEnv, "")
	f := newJumpFixture(t)
	outer := sshtest.Start(t, sshtest.Options{
		User: "outer", Password: "outer-pw", AllowTCPForward: true,
		Forward: map[string]string{"inner.internal:2200": addrOf(f.jump)},
	})
	outerEP := Endpoint{Host: outer.Host, Port: outer.Port, User: "outer", Credential: "outer-pw"}
	innerEP := f.jumpEP
	innerEP.Host, innerEP.Port = "inner.internal", 2200
	c, err := DialCtx(context.Background(), f.nodeEP, outerEP, innerEP)
	if err != nil {
		t.Fatalf("two-hop dial: %v", err)
	}
	if out, err := RunCtx(context.Background(), c, "echo deep"); err != nil || strings.TrimSpace(out) != "deep" {
		t.Fatalf("out=%q err=%v", out, err)
	}
	_ = c.Conn.Close()
	waitFor(t, "both jumps to close", func() bool { return outer.ActiveConns() == 0 && f.jump.ActiveConns() == 0 })
}

// Losing the jump host kills the target connection (callers see an error, not
// a hang).
func TestDialCtxJumpLossEndsTargetConnection(t *testing.T) {
	t.Setenv(KnownHostsEnv, "")
	f := newJumpFixture(t)
	jc, err := dialHop(context.Background(), nil, f.jump.Host, f.jump.Port, mustConfig(t, f.jumpEP))
	if err != nil {
		t.Fatal(err)
	}
	tc, err := dialHop(context.Background(), jc, "node.internal", 22, mustConfig(t, f.nodeEP))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = tc.Wait(); close(done) }()
	_ = jc.Close()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("target connection must end when its jump connection is gone")
	}
}

func mustConfig(t *testing.T, e Endpoint) *cryptossh.ClientConfig {
	t.Helper()
	cfg, err := e.clientConfig()
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// With known_hosts verification on, each hop's key is checked under its own
// address: the jump under host:port, the target under the name the jump is
// asked to connect to.
func TestDialCtxVerifiesHostKeysPerHop(t *testing.T) {
	f := newJumpFixture(t)
	jumpKH := knownhosts.Line([]string{addrOf(f.jump)}, f.jump.HostKeys[0].PublicKey())
	nodeKH := knownhosts.Line([]string{"node.internal"}, f.node.HostKeys[0].PublicKey())

	t.Setenv(KnownHostsEnv, writeKnownHostsLines(t, jumpKH, nodeKH))
	c, err := DialCtx(context.Background(), f.nodeEP, f.jumpEP)
	if err != nil {
		t.Fatalf("both hops listed: %v", err)
	}
	_ = c.Conn.Close()

	// Target listed under its real (loopback) address only: must fail, the
	// name the controller dials is what is checked.
	t.Setenv(KnownHostsEnv, writeKnownHostsLines(t, jumpKH, knownhosts.Line([]string{f.nodeAddr}, f.node.HostKeys[0].PublicKey())))
	if _, err := DialCtx(context.Background(), f.nodeEP, f.jumpEP); err == nil || !strings.Contains(err.Error(), "via jump host") {
		t.Errorf("target key checked under the wrong name: %v", err)
	}

	// Jump host missing: must fail at the jump.
	t.Setenv(KnownHostsEnv, writeKnownHostsLines(t, nodeKH))
	if _, err := DialCtx(context.Background(), f.nodeEP, f.jumpEP); err == nil || !strings.Contains(err.Error(), "ssh jump host") || strings.Contains(err.Error(), "via jump host") {
		t.Errorf("unknown jump host must fail at the jump: %v", err)
	}

	// Target presents a different key: mismatch.
	other, _ := sshtest.NewSigners(t)
	t.Setenv(KnownHostsEnv, writeKnownHostsLines(t, jumpKH, knownhosts.Line([]string{"node.internal"}, other.PublicKey())))
	if _, err := DialCtx(context.Background(), f.nodeEP, f.jumpEP); err == nil {
		t.Error("a changed target key must be rejected")
	}
	waitFor(t, "jump connections to close", func() bool { return f.jump.ActiveConns() == 0 })
}

func writeKnownHostsLines(t *testing.T, lines ...string) string {
	t.Helper()
	p := t.TempDir() + "/known_hosts"
	if err := writeFile(p, strings.Join(lines, "\n")+"\n"); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestAuthMethodDetectsKeyOrPassword(t *testing.T) {
	key, _ := newKey(t)
	if _, err := AuthMethod("\r\n" + strings.ReplaceAll(key, "\n", "\r\n") + "  "); err != nil {
		t.Errorf("CRLF/whitespace-wrapped PEM key must parse: %v", err)
	}
	if _, err := AuthMethod("-----BEGIN OPENSSH PRIVATE KEY-----\njunk\n-----END OPENSSH PRIVATE KEY-----"); err == nil {
		t.Error("a broken PEM key must be an error, not a password")
	}
	if m, err := AuthMethod("hunter2"); err != nil || m == nil {
		t.Errorf("non-PEM credential is a password: %v", err)
	}
}

func TestConnectWithPrivateKeyRejectsNonPEM(t *testing.T) {
	if _, err := ConnectWithPrivateKeyCtx(context.Background(), "127.0.0.1", 1, "u", "not-a-key"); err == nil || !strings.Contains(err.Error(), "ssh:") {
		t.Errorf("non-PEM must fail as a key parse error, got %v", err)
	}
}

func TestEndpointDefaultsPort22(t *testing.T) {
	if got := (Endpoint{Host: "10.10.0.201", User: "u"}).String(); got != "u@10.10.0.201:22" {
		t.Errorf("got %q", got)
	}
	if got := (Endpoint{Host: "163.152.182.101", Port: 3401, User: "admin"}).String(); got != "admin@163.152.182.101:3401" {
		t.Errorf("got %q", got)
	}
}

func writeFile(p, s string) error { return os.WriteFile(p, []byte(s), 0o600) }
