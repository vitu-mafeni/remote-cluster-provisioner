package runtime

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestInstallStepsPreserveHost(t *testing.T) {
	std := strings.Join(InstallSteps(Config{}), "\n")
	if !strings.Contains(std, "--force-overwrite") {
		t.Fatal("the standard install must be unchanged")
	}

	steps := InstallSteps(Config{PreserveHost: true})
	if len(steps) != len(InstallSteps(Config{})) {
		t.Fatalf("PreserveHost must keep the same number of steps (resume indices): %d", len(steps))
	}
	joined := strings.Join(steps, "\n")
	for _, bad := range []string{"--force-overwrite", "apt-get install"} {
		if strings.Contains(joined, bad) {
			t.Errorf("PreserveHost install contains %q", bad)
		}
	}
	for _, want := range []string{
		`cnlab_apt_install "$DEB"`, "cnlab_apt_install() {", "SAFETY-COLLISION", "dpkg-deb --fsys-tarfile",
		"ORAS is already present", "--skip-old-files", "dpkg-divert --package cnlab-runtime --rename --add",
		"are the runtime's own",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("PreserveHost install lacks %q", want)
		}
	}
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	for i, s := range steps {
		cmd := exec.Command("bash", "-n")
		cmd.Stdin = strings.NewReader(s)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("step %d: bash -n failed: %v\n%s", i, err, out)
		}
	}
}

// TestPreserveCollisionCheck runs the collision check of the install block for
// real: a deb that contains a file the host already has (owned by another
// package) must be refused before anything is installed.
func TestPreserveCollisionCheck(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	if _, err := exec.LookPath("tar"); err != nil {
		t.Skip("tar not available")
	}
	run := func(t *testing.T, excl string, files ...string) (string, int) {
		t.Helper()
		root := t.TempDir()
		for _, f := range files {
			p := filepath.Join(root, "payload", f)
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		tarball := filepath.Join(root, "payload.tar")
		if out, err := exec.Command("tar", "-cf", tarball, "-C", filepath.Join(root, "payload"), ".").CombinedOutput(); err != nil {
			t.Fatalf("tar: %v\n%s", err, out)
		}
		bin := filepath.Join(root, "bin")
		if err := os.MkdirAll(bin, 0o755); err != nil {
			t.Fatal(err)
		}
		stub := func(name, body string) {
			if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/bash\n"+body), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		stub("dpkg-deb", dpkgDebStub(tarball))
		stub("sudo", "exec \"$@\"\n")
		stub("dpkg", `[ "$1" = "-S" ] && echo "coreutils: $2" && exit 0; exit 1`+"\n")
		script := "set -euo pipefail\nWORK=$(mktemp -d)\nDEB=/tmp/x.deb\n" +
			"cnlab_apt_install() { echo INSTALLED \"$@\"; [ -f \"${1:-}\" ] && cat \"$1\" || true; }\nCNLAB_EXCLUDES='" + excl + "'\n" + installBlockPreserve + "\n"
		cmd := exec.Command("bash", "-c", script)
		cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"),
			"CNLAB_DIR="+filepath.Join(root, "state"), "CNLAB_BACKUP_PATHS=")
		out, err := cmd.CombinedOutput()
		code := 0
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else if err != nil {
			t.Fatal(err)
		}
		return string(out), code
	}

	// /usr/bin/env exists on every Linux host and is owned by another package.
	out, code := run(t, "", "usr/bin/env")
	if code == 0 || !strings.Contains(out, "SAFETY-COLLISION: /usr/bin/env") || strings.Contains(out, "INSTALLED") {
		t.Fatalf("an existing file owned by another package must be refused (exit %d):\n%s", code, out)
	}

	// ...unless that file is excluded (dpkg --path-exclude): it is then not installed at all.
	out, code = run(t, " /usr/bin/env ", "usr/bin/env")
	if code != 0 || !strings.Contains(out, "repacked.deb") || strings.Contains(out, "./usr/bin/env") {
		t.Fatalf("an excluded colliding file must not block and must be taken out of the installed package (exit %d):\n%s", code, out)
	}

	out, code = run(t, "", "opt/cnlab-test-never-exists/crio")
	if code != 0 || !strings.Contains(out, "INSTALLED /tmp/x.deb") {
		t.Fatalf("a deb with only new files must install (exit %d):\n%s", code, out)
	}
}

func TestInstallStepsExcludePaths(t *testing.T) {
	steps := strings.Join(InstallSteps(Config{PreserveHost: true, PathExclude: []string{"/usr/bin/runc"}}), "\n")
	for _, want := range []string{
		"CNLAB_EXCLUDES=' /usr/bin/runc '", "dpkg-deb --root-owner-group -b",
		// the runtime always brings its own runc, and what exists is backed up first
		"the runtime always installs its own runc", "/opt/cnlab/bin/runc", "existing-runtime.tgz", "RELOCATE_RUNC",
		"9991-cnlab-runc.conf",
	} {
		if !strings.Contains(steps, want) {
			t.Errorf("install lacks %q", want)
		}
	}
	if strings.Contains(strings.Join(InstallSteps(Config{PreserveHost: true}), "\n"), "\nCNLAB_EXCLUDES=") {
		t.Error("without exclusions no exclusion list may be set")
	}
	if strings.Contains(strings.Join(InstallSteps(Config{PathExclude: []string{"/usr/bin/runc"}}), "\n"), "CNLAB_EXCLUDES=") {
		t.Error("the standard install must ignore PathExclude")
	}
}

// TestPreserveCollisionWithOwnPackageIsExcluded: the standard flow installs skopeo (and with it
// golang-github-containers-common, which ships /etc/containers/policy.json) before the runtime package ships the
// same file. A file owned by a package in the provisioner's own ledger is kept and excluded from the runtime
// package; the same file owned by anything else still blocks.
func TestPreserveCollisionWithOwnPackageIsExcluded(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	run := func(t *testing.T, ledger string) (string, int) {
		t.Helper()
		root := t.TempDir()
		payload := filepath.Join(root, "payload", "usr", "bin")
		if err := os.MkdirAll(payload, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(payload, "env"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		tarball := filepath.Join(root, "payload.tar")
		if out, err := exec.Command("tar", "-cf", tarball, "-C", filepath.Join(root, "payload"), ".").CombinedOutput(); err != nil {
			t.Fatalf("tar: %v\n%s", err, out)
		}
		bin := filepath.Join(root, "bin")
		if err := os.MkdirAll(bin, 0o755); err != nil {
			t.Fatal(err)
		}
		stub := func(name, body string) {
			if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/bash\n"+body), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		stub("dpkg-deb", dpkgDebStub(tarball))
		stub("sudo", "exec \"$@\"\n")
		stub("dpkg", `[ "$1" = "-S" ] && echo "coreutils: $2" && exit 0; exit 1`+"\n")
		ledgerDir := filepath.Join(root, "ledger")
		if err := os.MkdirAll(ledgerDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ledgerDir, "ledger"), []byte(ledger), 0o644); err != nil {
			t.Fatal(err)
		}
		script := "set -euo pipefail\nWORK=$(mktemp -d)\nDEB=/tmp/x.deb\nCNLAB_DIR='" + ledgerDir + "'\n" +
			"cnlab_apt_install() { echo INSTALLED \"$@\"; [ -f \"${1:-}\" ] && cat \"$1\" || true; }\n" + installBlockPreserve + "\n"
		cmd := exec.Command("bash", "-c", script)
		cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "CNLAB_BACKUP_PATHS=")
		out, err := cmd.CombinedOutput()
		code := 0
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else if err != nil {
			t.Fatal(err)
		}
		return string(out), code
	}

	out, code := run(t, "pkg coreutils\n")
	if code != 0 || !strings.Contains(out, "excluded from the runtime package") || !strings.Contains(out, "repacked.deb") || strings.Contains(out, "./usr/bin/env") {
		t.Fatalf("a file of a package from the ledger must be kept and excluded (exit %d):\n%s", code, out)
	}
	out, code = run(t, "pkg something-else\n")
	if code == 0 || !strings.Contains(out, "SAFETY-COLLISION: /usr/bin/env") || strings.Contains(out, "INSTALLED") {
		t.Fatalf("a file owned by a package that is not in the ledger must still block (exit %d):\n%s", code, out)
	}
}

// dpkgDebStub fakes the three dpkg-deb calls of the install block: --fsys-tarfile (the file list),
// -R (extract into a directory) and -b (build; the "package" is the list of files that went into it).
func dpkgDebStub(tarball string) string {
	return `case "$1" in
  --fsys-tarfile) cat '` + tarball + `';;
  -R) mkdir -p "$3/DEBIAN"; tar -xf '` + tarball + `' -C "$3"; : > "$3/DEBIAN/md5sums";;
  --root-owner-group) (cd "$3" && find . -type f ! -path './DEBIAN/*' | sort) > "$4";;
esac
`
}

// TestPreserveBacksUpExistingRuntimeAndAlwaysInstallsRunc runs the install block for real against a deb that
// ships usr/bin/runc: existing runtime files are backed up once before anything changes, an exclusion of
// /usr/bin/runc is ignored (the runtime always brings its own runc), and where the host's /usr/bin/runc belongs
// to another package the runtime's runc is relocated to /opt/cnlab/bin/runc instead of overwriting it.
func TestPreserveBacksUpExistingRuntimeAndAlwaysInstallsRunc(t *testing.T) {
	for _, tool := range []string{"bash", "tar"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(tool + " not available")
		}
	}
	root := t.TempDir()
	payload := filepath.Join(root, "payload")
	if err := os.MkdirAll(filepath.Join(payload, "usr/bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(payload, "usr/bin/runc"), []byte("x"), 0o755); err != nil {
		t.Fatal(err)
	}
	tarball := filepath.Join(root, "payload.tar")
	if out, err := exec.Command("tar", "-cf", tarball, "-C", payload, ".").CombinedOutput(); err != nil {
		t.Fatalf("tar: %v\n%s", err, out)
	}
	// Something the host already has: it must end up in the backup.
	existing := filepath.Join(root, "host", "etc", "crio")
	if err := os.MkdirAll(existing, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(existing, "crio.conf"), []byte("host-config"), 0o644); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{
		"dpkg-deb": dpkgDebStub(tarball),
		"sudo":     "exec \"$@\"\n",
		"dpkg":     `[ "$1" = "-S" ] && echo "containerd.io: $2" && exit 0; exit 1` + "\n",
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/bash\n"+body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	state := filepath.Join(root, "state")
	script := "set -euo pipefail\nWORK=$(mktemp -d)\nDEB=/tmp/x.deb\n" +
		"cnlab_apt_install() { echo INSTALLED \"$@\"; }\nCNLAB_EXCLUDES=' /usr/bin/runc '\n" + installBlockPreserve + "\n"
	cmd := exec.Command("bash", "-c", script)
	cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "CNLAB_DIR="+state, "CNLAB_BACKUP_PATHS="+existing)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("the install block failed: %v\n%s", err, out)
	}
	o := string(out)
	if !strings.Contains(o, "the runtime always installs its own runc") || !strings.Contains(o, "INSTALLED") {
		t.Fatalf("an exclusion of /usr/bin/runc must be ignored and the runtime installed:\n%s", o)
	}
	matches, _ := filepath.Glob(filepath.Join(state, "backup", "*", "existing-runtime.tgz"))
	if len(matches) != 1 {
		t.Fatalf("the existing CRI-O config must be backed up exactly once, got %v\n%s", matches, o)
	}
	if list, err := exec.Command("tar", "-tzf", matches[0]).CombinedOutput(); err != nil || !strings.Contains(string(list), "crio.conf") {
		t.Fatalf("the backup lacks the host's crio.conf: %v\n%s", err, list)
	}
	if _, err := os.Stat(filepath.Join(existing, "crio.conf")); err != nil {
		t.Errorf("the host's own file must still be there: %v", err)
	}
	// runc is always private: whatever the host has at /usr/bin/runc, the runtime's goes to /opt/cnlab/bin/runc.
	if !strings.Contains(o, "/opt/cnlab/bin/runc") || !strings.Contains(o, "repacked.deb") {
		t.Errorf("the runtime's runc must always be relocated:\n%s", o)
	}
	if b, err := os.ReadFile(filepath.Join(state, "runc-path")); err != nil || strings.TrimSpace(string(b)) != "/opt/cnlab/bin/runc" {
		t.Errorf("the private runc path must be recorded for CRI-O: %v %q", err, b)
	}
	// A second run does not back up again.
	cmd = exec.Command("bash", "-c", script)
	cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "CNLAB_DIR="+state, "CNLAB_BACKUP_PATHS="+existing)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("second run failed: %v\n%s", err, out)
	}
	if again, _ := filepath.Glob(filepath.Join(state, "backup", "*", "existing-runtime.tgz")); len(again) != 1 {
		t.Errorf("a re-run must not back up again, got %v", again)
	}
}

// TestPreserveWarnsWhenPrivateRuncIsOlderThanHosts runs the version check of the install block: the private runc
// must be at least as new as the host's; when it is older the install warns and still succeeds.
func TestPreserveWarnsWhenPrivateRuncIsOlderThanHosts(t *testing.T) {
	for _, tool := range []string{"bash", "tar"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(tool + " not available")
		}
	}
	root := t.TempDir()
	payload := filepath.Join(root, "payload")
	if err := os.MkdirAll(filepath.Join(payload, "usr/bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(payload, "usr/bin/runc"), []byte("x"), 0o755); err != nil {
		t.Fatal(err)
	}
	tarball := filepath.Join(root, "payload.tar")
	if out, err := exec.Command("tar", "-cf", tarball, "-C", payload, ".").CombinedOutput(); err != nil {
		t.Fatalf("tar: %v\n%s", err, out)
	}
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{
		"dpkg-deb": dpkgDebStub(tarball),
		"sudo":     "exec \"$@\"\n",
		"dpkg":     "exit 1\n",
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/bash\n"+body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	fakeRunc := func(name, version string) string {
		p := filepath.Join(root, name)
		body := "#!/bin/bash\necho 'runc version " + version + "'\necho 'commit: x'\n"
		if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
		return p
	}
	for _, tc := range []struct {
		name, ours, host string
		warn             bool
	}{
		{"older than the host", "1.1.12", "1.4.3", true},
		{"older by a minor version", "1.3.0", "1.10.0", true},
		{"equal", "1.4.3", "1.4.3", false},
		{"newer", "1.4.3", "1.1.12", false},
		{"release candidate suffix", "1.4.0-rc.1", "1.4.0", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			priv := fakeRunc("ours-"+strings.ReplaceAll(tc.name, " ", "_"), tc.ours)
			host := fakeRunc("host-"+strings.ReplaceAll(tc.name, " ", "_"), tc.host)
			script := "set -euo pipefail\nWORK=$(mktemp -d)\nDEB=/tmp/x.deb\n" +
				"cnlab_apt_install() { echo INSTALLED \"$@\"; }\n" + installBlockPreserve + "\n"
			cmd := exec.Command("bash", "-c", script)
			cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "CNLAB_DIR="+filepath.Join(root, "state-"+tc.name),
				"CNLAB_BACKUP_PATHS=", "CNLAB_PRIVATE_RUNC="+priv, "CNLAB_HOST_RUNC="+host)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("the install must succeed whatever the versions: %v\n%s", err, out)
			}
			if got := strings.Contains(string(out), "WARNING: the runtime's runc"); got != tc.warn {
				t.Fatalf("warning = %v, want %v:\n%s", got, tc.warn, out)
			}
		})
	}
}
