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
	for _, bad := range []string{"--force-overwrite", "apt-get install", "tee -a /etc/criu", "cp -f /etc/criu"} {
		if strings.Contains(joined, bad) {
			t.Errorf("PreserveHost install contains %q", bad)
		}
	}
	for _, want := range []string{
		`cnlab_apt_install "$DEB"`, "cnlab_apt_install() {", "SAFETY-COLLISION", "dpkg-deb --fsys-tarfile",
		"ORAS is already present", "--skip-old-files", "an existing /etc/criu configuration is left as it is",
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
		cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"))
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
		cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"))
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
