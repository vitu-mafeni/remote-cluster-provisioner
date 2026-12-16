// Package sshtest provides an in-process SSH server for tests. Every "exec"
// request is run locally under `bash -c`, in its own session (like sshd does
// for non-pty commands), so code that drives remote hosts through pkg/ssh can
// be exercised end to end with stubbed binaries on PATH and no real host.
package sshtest

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"syscall"
	"testing"

	cryptossh "golang.org/x/crypto/ssh"
)

// Options configures a Server.
type Options struct {
	// Env entries (KEY=VALUE) appended to the environment of executed commands.
	// Later entries win, so PATH may be prefixed with a stub directory.
	Env []string
	// HostKeys are the host key signers; defaults to one ed25519 and one ecdsa key.
	HostKeys []cryptossh.Signer

	// User, when set, is the only login name accepted.
	User string
	// Password, when set, is accepted for password auth.
	Password string
	// AuthorizedKeys, when set, are accepted for public-key auth.
	// With neither Password nor AuthorizedKeys set, no authentication is
	// required.
	AuthorizedKeys []cryptossh.PublicKey

	// AllowTCPForward makes the server act as a jump host: "direct-tcpip"
	// channels (ssh -J / ProxyJump) are connected to the requested address,
	// after rewriting it through Forward when it has an entry for it.
	AllowTCPForward bool
	// Forward maps a requested "host:port" to the address actually dialled,
	// so tests can use unresolvable names (e.g. "node.internal:22") that only
	// this jump host can reach.
	Forward map[string]string
}

// Server is a running fake SSH server.
type Server struct {
	Host     string
	Port     int
	HostKeys []cryptossh.Signer

	opts Options
	ln   net.Listener
	wg   sync.WaitGroup

	mu        sync.Mutex
	active    int
	forwarded []string
}

// ActiveConns is the number of SSH connections currently open on the server.
func (s *Server) ActiveConns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active
}

// Forwarded lists the addresses "direct-tcpip" channels asked for, in order.
func (s *Server) Forwarded() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.forwarded...)
}

// NewSigners returns an ed25519 and an ecdsa (P-256) signer.
func NewSigners(t testing.TB) (ed, ec cryptossh.Signer) {
	t.Helper()
	_, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ed, err = cryptossh.NewSignerFromKey(edPriv)
	if err != nil {
		t.Fatal(err)
	}
	ecPriv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ec, err = cryptossh.NewSignerFromKey(ecPriv)
	if err != nil {
		t.Fatal(err)
	}
	return ed, ec
}

// Start launches a server on 127.0.0.1 and stops it when the test ends.
func Start(t testing.TB, opts Options) *Server {
	t.Helper()
	if len(opts.HostKeys) == 0 {
		ed, ec := NewSigners(t)
		opts.HostKeys = []cryptossh.Signer{ed, ec}
	}
	cfg := serverConfig(opts)
	for _, k := range opts.HostKeys {
		cfg.AddHostKey(k)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().(*net.TCPAddr)
	s := &Server{Host: "127.0.0.1", Port: addr.Port, HostKeys: opts.HostKeys, opts: opts, ln: ln}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				s.serve(nc, cfg)
			}()
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return s
}

func serverConfig(opts Options) *cryptossh.ServerConfig {
	if opts.Password == "" && len(opts.AuthorizedKeys) == 0 {
		return &cryptossh.ServerConfig{
			NoClientAuth: true,
			NoClientAuthCallback: func(c cryptossh.ConnMetadata) (*cryptossh.Permissions, error) {
				if opts.User != "" && c.User() != opts.User {
					return nil, fmt.Errorf("unknown user %q", c.User())
				}
				return nil, nil
			},
		}
	}
	userOK := func(c cryptossh.ConnMetadata) bool { return opts.User == "" || c.User() == opts.User }
	cfg := &cryptossh.ServerConfig{}
	if opts.Password != "" {
		cfg.PasswordCallback = func(c cryptossh.ConnMetadata, pw []byte) (*cryptossh.Permissions, error) {
			if userOK(c) && string(pw) == opts.Password {
				return nil, nil
			}
			return nil, fmt.Errorf("password rejected for %q", c.User())
		}
	}
	if len(opts.AuthorizedKeys) > 0 {
		cfg.PublicKeyCallback = func(c cryptossh.ConnMetadata, key cryptossh.PublicKey) (*cryptossh.Permissions, error) {
			if userOK(c) {
				for _, k := range opts.AuthorizedKeys {
					if bytes.Equal(k.Marshal(), key.Marshal()) {
						return nil, nil
					}
				}
			}
			return nil, fmt.Errorf("key rejected for %q", c.User())
		}
	}
	return cfg
}

// Dial connects a client that trusts any host key.
func (s *Server) Dial(t testing.TB) *cryptossh.Client {
	t.Helper()
	c, err := cryptossh.Dial("tcp", net.JoinHostPort(s.Host, fmt.Sprint(s.Port)), &cryptossh.ClientConfig{
		User:            "test",
		HostKeyCallback: cryptossh.InsecureIgnoreHostKey(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func (s *Server) serve(nc net.Conn, cfg *cryptossh.ServerConfig) {
	defer func() { _ = nc.Close() }()
	conn, chans, reqs, err := cryptossh.NewServerConn(nc, cfg)
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()
	s.mu.Lock()
	s.active++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.active--
		s.mu.Unlock()
	}()
	go func() {
		for r := range reqs {
			if r.WantReply {
				_ = r.Reply(r.Type == "keepalive@openssh.com", nil)
			}
		}
	}()
	for nch := range chans {
		if nch.ChannelType() == "direct-tcpip" && s.opts.AllowTCPForward {
			go s.forward(nch)
			continue
		}
		if nch.ChannelType() != "session" {
			_ = nch.Reject(cryptossh.UnknownChannelType, "only sessions")
			continue
		}
		ch, chReqs, err := nch.Accept()
		if err != nil {
			continue
		}
		go s.session(ch, chReqs)
	}
}

// forward serves a "direct-tcpip" channel: it connects to the requested
// address (rewritten through Options.Forward) and copies both ways.
func (s *Server) forward(nch cryptossh.NewChannel) {
	var p struct {
		Host       string
		Port       uint32
		OriginHost string
		OriginPort uint32
	}
	if err := cryptossh.Unmarshal(nch.ExtraData(), &p); err != nil {
		_ = nch.Reject(cryptossh.ConnectionFailed, "bad direct-tcpip payload")
		return
	}
	want := net.JoinHostPort(p.Host, strconv.Itoa(int(p.Port)))
	s.mu.Lock()
	s.forwarded = append(s.forwarded, want)
	s.mu.Unlock()
	addr := want
	if a, ok := s.opts.Forward[want]; ok {
		addr = a
	}
	tc, err := net.Dial("tcp", addr)
	if err != nil {
		_ = nch.Reject(cryptossh.ConnectionFailed, err.Error())
		return
	}
	ch, reqs, err := nch.Accept()
	if err != nil {
		_ = tc.Close()
		return
	}
	go cryptossh.DiscardRequests(reqs)
	var once sync.Once
	closeBoth := func() { once.Do(func() { _ = ch.Close(); _ = tc.Close() }) }
	go func() { _, _ = io.Copy(tc, ch); closeBoth() }()
	go func() { _, _ = io.Copy(ch, tc); closeBoth() }()
}

func (s *Server) session(ch cryptossh.Channel, reqs <-chan *cryptossh.Request) {
	var cmd *exec.Cmd
	for r := range reqs {
		switch r.Type {
		case "exec":
			if cmd != nil {
				_ = r.Reply(false, nil)
				continue
			}
			var p struct{ Command string }
			if err := cryptossh.Unmarshal(r.Payload, &p); err != nil {
				_ = r.Reply(false, nil)
				continue
			}
			c := exec.Command("bash", "-c", p.Command)
			c.Env = append(os.Environ(), s.opts.Env...)
			// sshd runs non-pty commands in their own session.
			c.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
			cmd = c
			_ = r.Reply(true, nil)
			go run(ch, c)
		case "signal":
			var p struct{ Signal string }
			if err := cryptossh.Unmarshal(r.Payload, &p); err == nil && cmd != nil && cmd.Process != nil {
				signals := map[string]syscall.Signal{
					"KILL": syscall.SIGKILL,
					"TERM": syscall.SIGTERM,
					"INT":  syscall.SIGINT,
				}
				if sig, ok := signals[p.Signal]; ok {
					_ = cmd.Process.Signal(sig) // only the direct child, like sshd
				}
			}
		default:
			if r.WantReply {
				_ = r.Reply(r.Type == "env", nil)
			}
		}
	}
}

func run(ch cryptossh.Channel, c *exec.Cmd) {
	stdin, err := c.StdinPipe()
	if err != nil {
		_ = ch.Close()
		return
	}
	stdout, _ := c.StdoutPipe()
	stderr, _ := c.StderrPipe()
	if err := c.Start(); err != nil {
		_, _ = fmt.Fprintf(ch.Stderr(), "start: %v\n", err)
		sendExit(ch, 127)
		_ = ch.Close()
		return
	}
	go func() {
		_, _ = io.Copy(stdin, ch)
		_ = stdin.Close()
	}()
	var copies sync.WaitGroup
	copies.Add(2)
	go func() { defer copies.Done(); _, _ = io.Copy(ch, stdout) }()
	go func() { defer copies.Done(); _, _ = io.Copy(ch.Stderr(), stderr) }()
	// Like sshd: report the exit status as soon as the child exits, but keep
	// the channel open until every holder of the output pipes is gone.
	code := 0
	if werr := waitNoPipes(c); werr != nil {
		var ee *exec.ExitError
		if errors.As(werr, &ee) {
			code = ee.ExitCode()
			if code < 0 {
				code = 255
			}
		} else {
			code = 255
		}
	}
	sendExit(ch, code)
	copies.Wait()
	_ = ch.Close()
}

// waitNoPipes waits for the process only (os/exec's Wait would also close the
// stdout/stderr readers, truncating output still held by grandchildren).
func waitNoPipes(c *exec.Cmd) error {
	st, err := c.Process.Wait()
	if err != nil {
		return err
	}
	if st.Success() {
		return nil
	}
	return &exec.ExitError{ProcessState: st}
}

func sendExit(ch cryptossh.Channel, code int) {
	_, _ = ch.SendRequest("exit-status", false, cryptossh.Marshal(struct{ Status uint32 }{uint32(code)}))
}
