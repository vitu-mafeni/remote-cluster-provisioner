package safety

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The Addons phase clones two repositories into /tmp. The teardown removes a directory of that name only when it is the
// provisioner's own clone, never one that belongs to the host's owners.
func TestAddonClonesCleanupRemovesOnlyTheProvisionersClones(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available")
	}
	dir, env := stubEnv(t)
	mk := func(name, origin string) string {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
		for _, args := range [][]string{{"init", "-q"}, {"remote", "add", "origin", origin}} {
			c := exec.Command("git", append([]string{"-C", p}, args...)...)
			if out, err := c.CombinedOutput(); err != nil {
				t.Fatalf("git %v: %v %s", args, err, out)
			}
		}
		return p
	}
	ours := mk("catalog", "https://github.com/vitu-mafeni/catalog.git")
	theirs := mk("remote-cluster-provisioner", "https://git.example.org/owners/tools.git")
	plain := filepath.Join(dir, "not-a-clone")
	if err := os.MkdirAll(plain, 0o755); err != nil {
		t.Fatal(err)
	}
	script := AddonClonesCleanupStep()
	script = strings.ReplaceAll(script, "/tmp/catalog", ours)
	script = strings.ReplaceAll(script, "/tmp/remote-cluster-provisioner", theirs)
	if out, code := runScript(t, env, script); code != 0 {
		t.Fatalf("(%d) %s", code, out)
	}
	if _, err := os.Stat(ours); err == nil {
		t.Error("the provisioner's own clone should have been removed")
	}
	if _, err := os.Stat(theirs); err != nil {
		t.Error("a clone of someone else's repository was removed")
	}
	if _, err := os.Stat(plain); err != nil {
		t.Error("an unrelated directory was removed")
	}
	if !strings.Contains(ResetScript(), "github.com/vitu-mafeni/") {
		t.Error("the reset script must carry the clean-up")
	}
}
