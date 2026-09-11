package releasemeta

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"gitlab.com/fightmaster1/rfid-core"
)

func TestModuleReleaseIsSourceAddressed(t *testing.T) {
	goMod := readRepositoryFile(t, "go.mod")
	if !strings.HasPrefix(goMod, "module gitlab.com/fightmaster1/rfid-core\n") {
		t.Fatalf("go.mod does not use the canonical GitLab module path: %q", strings.SplitN(goMod, "\n", 2)[0])
	}

	version := strings.TrimSpace(readRepositoryFile(t, "VERSION"))
	if version != "0.4.1" {
		t.Fatalf("VERSION = %q, want 0.4.1", version)
	}
	if version != rfidcore.Version || rfidcore.ReaderTransportVersion != 1 {
		t.Fatalf("VERSION = %q, embedded reader version=%q contract=%d", version, rfidcore.Version, rfidcore.ReaderTransportVersion)
	}

	workflow := readRepositoryFile(t, ".gitlab-ci.yml")
	if !strings.Contains(readRepositoryFile(t, ".gitignore"), "/.cache/") {
		t.Fatal("CI caches must not change source identity")
	}
	if !strings.Contains(workflow, "git ls-files -z '*.go' | xargs -0 gofmt -l") {
		t.Fatal("CI must format tracked sources, not downloaded module-cache fixtures")
	}
	for _, required := range []string{
		"go test ./...",
		"go test -race ./...",
		"image: golang:1.26.7",
		"govulncheck ./...",
		"needs: [quality, vulnerability]",
		"test \"$CI_COMMIT_TAG\" = \"v$VERSION\"",
		"git archive",
		"sha256sum -c SHA256SUMS",
		"Security/SAST.gitlab-ci.yml",
		"Security/Secret-Detection.gitlab-ci.yml",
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
