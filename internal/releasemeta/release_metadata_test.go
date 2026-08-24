package releasemeta

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestModuleReleaseIsSourceAddressed(t *testing.T) {
	goMod := readRepositoryFile(t, "go.mod")
	if !strings.HasPrefix(goMod, "module github.com/fightmaster/rfid-core\n") {
		t.Fatalf("go.mod does not use the published GitHub module path: %q", strings.SplitN(goMod, "\n", 2)[0])
	}

	version := strings.TrimSpace(readRepositoryFile(t, "VERSION"))
	if version != "0.1.1" {
		t.Fatalf("VERSION = %q, want 0.1.1", version)
	}

	workflow := readRepositoryFile(t, ".github/workflows/quality.yml")
	for _, required := range []string{
		"go test ./...",
		"go test -race ./...",
		"vulnerability:",
		"go-version: 1.26.7",
		"govulncheck ./...",
		"needs: [quality, vulnerability]",
		"test \"${GITHUB_REF_NAME}\" = \"v$(tr -d '[:space:]' < VERSION)\"",
		"git archive",
		"sha256sum -c SHA256SUMS",
		"gh release create",
	} {
		if !strings.Contains(workflow, required) {
			t.Fatalf("release workflow missing %q", required)
		}
	}
}

func readRepositoryFile(t *testing.T, name string) string {
	t.Helper()
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve test source path")
	}
	contents, err := os.ReadFile(filepath.Join(filepath.Dir(filename), "..", "..", name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return string(contents)
}
